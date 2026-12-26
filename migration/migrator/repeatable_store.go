package migrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlident"
)

// repeatableRow is one row of the repeatable migration record.
type repeatableRow struct {
	identity        string
	checksum        string
	state           string
	attemptChecksum string
	attemptOrder    int
	transactional   bool
	// runID names the run that last attempted the identity. A claim matches
	// it, and writes its own, so a row another run claimed no longer matches.
	runID       string
	attemptedAt time.Time
	appliedAt   time.Time
	errorText   string
	// hasBody reports that the record keeps the content that last applied. The
	// bytes are read only where a replay needs them, by
	// [Migrator.readRepeatableBody].
	hasBody bool
}

// repeatableTableName is the bare name of the record, derived from the
// revision table's as the operation log's is, so an operator who renamed or
// moved one finds the other beside it.
func (m *Migrator) repeatableTableName() string {
	return m.migrationsTableName() + revisiontable.RepeatableSuffix
}

// repeatableTable is the record's quoted, schema-qualified name.
func (m *Migrator) repeatableTable() string {
	return m.qualifiedMetadataTable(m.repeatableTableName())
}

// repeatableUpdate is the statement that sets assignments on the record's row
// of one identity, which it binds first among the condition's values. guard
// adds conditions to the key's, each starting with AND.
func (m *Migrator) repeatableUpdate(assignments, guard string) string {
	template := m.revisionTable().RepeatableUpdate
	if template == "" {
		template = "UPDATE {table} SET {assignments} WHERE {where}"
	}
	return strings.NewReplacer("{table}", m.repeatableTable(), "{assignments}", assignments,
		"{where}", m.repeatableIdentity()+" = ?"+guard).Replace(template)
}

// repeatableIdentity is the record's key column as every statement names it.
// IDENTITY is a reserved word in T-SQL, where the bare name is a syntax error,
// so the name is spelled the way [sqlident.Ident] spells a column the record's
// DDL creates: quoted where the engine needs it, and bare on Oracle, where a
// quoted lower-case name is another column.
func (m *Migrator) repeatableIdentity() string {
	return sqlident.Ident(m.connectionDialect(), "identity")
}

// readRepeatableRows reads the record, keyed by identity. A database that has
// no record yet has no rows: the table is created by the first run that has
// repeatable work, so a status or a dry run never creates it. A table of the
// record's name that lacks a column of the record answers a
// [notRepeatableRecordError], which each caller decides about. A record table
// another role owns is refused before it is read, as the revision table is,
// because a SELECT on it can run what its owner attached to it; when it also
// lacks a column, the [notRepeatableRecordError] carries that refusal.
func (m *Migrator) readRepeatableRows(ctx context.Context) (map[string]repeatableRow, error) {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return nil, err
		}
		return m.readProviderRepeatables(ctx, store)
	}
	rows := make(map[string]repeatableRow)
	name := m.repeatableTableName()
	exists, err := m.metadataTableExists(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("failed to read the repeatable migration record: %w", err)
	}
	if !exists {
		return rows, nil
	}
	shape := m.refuseIncompleteRepeatableRecord(ctx, name)
	notRecord, incomplete := errors.AsType[*notRepeatableRecordError](shape)
	if shape != nil && !incomplete {
		return nil, shape
	}
	if err := m.refuseForeignMetadataTable(ctx, name); err != nil {
		if incomplete {
			notRecord.foreign = err
			return nil, notRecord
		}
		return nil, err
	}
	if shape != nil {
		return nil, shape
	}
	// A status reads every row and needs no body, so the query asks only
	// whether one is kept. An empty body is kept too: it is not NULL.
	query := "SELECT " + m.repeatableIdentity() + ", checksum, state, attempt_checksum, attempt_order, transactional, " +
		"run_id, attempted_at, applied_at, error, CASE WHEN body IS NULL THEN 0 ELSE 1 END FROM " + m.repeatableTable()
	read, err := queryMigrationRowsFrom(ctx, m.conn, query, m.scanRepeatableRow,
		"failed to read the repeatable migration record",
		"failed to scan the repeatable migration record",
		"failed to iterate the repeatable migration record")
	if err != nil {
		return nil, err
	}
	for _, row := range read {
		rows[row.identity] = row
	}
	return rows, nil
}

// repeatableRecordColumns are the columns of the record of repeatable
// migrations: the ones [Migrator.readRepeatableRows] selects, which every
// engine's DDL for the record creates.
var repeatableRecordColumns = []string{
	"identity", "checksum", "state", "attempt_checksum", "attempt_order", "transactional",
	"run_id", "attempted_at", "applied_at", "error", "body",
}

// notRepeatableRecordError reports a table of the record's name that lacks a
// column of the record. No run wrote it, so it is somebody else's table.
type notRepeatableRecordError struct {
	table  string
	column string
	// foreign is the refusal of a table another role owns. A run that keeps
	// the record reports it in place of the missing column, since adding the
	// column would not make the table one the run may use.
	foreign error
}

// Unwrap returns the refusal of the table's owner, nil when the run's role
// owns the table.
func (e *notRepeatableRecordError) Unwrap() error {
	return e.foreign
}

func (e *notRepeatableRecordError) Error() string {
	if e.foreign != nil {
		return e.foreign.Error()
	}
	return fmt.Sprintf("%s is not a record of repeatable migrations: it has no column %s. Repeatable migrations "+
		"keep their record in a table of that name, so rename the table or move it to another schema", e.table, e.column)
}

// isNotRepeatableRecord reports whether err is a [notRepeatableRecordError].
// A reader that only asks what the record holds reads such a table as no
// record; a run that keeps the record refuses it.
func isNotRepeatableRecord(err error) bool {
	_, ok := errors.AsType[*notRepeatableRecordError](err)
	return ok
}

// refuseIncompleteRepeatableRecord refuses the table name, which exists, when
// it lacks a column of [repeatableRecordColumns]. A table is the record only
// with all of them: one column alone, the key among them, is a shape a user
// table can have, and reading it as the record fails on the first column it
// lacks, where the table is any other table to a run that keeps no record.
func (m *Migrator) refuseIncompleteRepeatableRecord(ctx context.Context, name string) error {
	for _, column := range repeatableRecordColumns {
		has, err := m.metadataColumnExists(ctx, name, column)
		if err != nil {
			return fmt.Errorf("failed to read the columns of %s: %w", m.repeatableTable(), err)
		}
		if !has {
			return &notRepeatableRecordError{table: m.repeatableTable(), column: column}
		}
	}
	return nil
}

// HoldsRepeatableRecord reports whether the database holds the record of
// repeatable migrations this migrator keeps: a table of the record's name with
// every column of the record. A table of that name that lacks one of them is
// somebody else's and reads false, as an absent table does.
//
// It reads false without asking the database where the migrator keeps no
// record in a table of its connection: under
// [Migrator.WithoutRepeatableRecord], on an engine Ptah keeps no record on,
// and on a connection that keeps it in a provider's store.
func (m *Migrator) HoldsRepeatableRecord(ctx context.Context) (bool, error) {
	if m.refuseRepeatablesHere() != nil {
		return false, nil
	}
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		return false, err
	}
	name := m.repeatableTableName()
	exists, err := m.metadataTableExists(ctx, name)
	if err != nil {
		return false, fmt.Errorf("failed to read the repeatable migration record: %w", err)
	}
	if !exists {
		return false, nil
	}
	err = m.refuseIncompleteRepeatableRecord(ctx, name)
	if isNotRepeatableRecord(err) {
		return false, nil
	}
	return err == nil, err
}

// scanRepeatableRow reads one row of the record.
func (m *Migrator) scanRepeatableRow(scanner rowScanner) (repeatableRow, error) {
	var row repeatableRow
	var transactional int64
	var attemptedAt, appliedAt any
	// checksum is empty until a content applies, which an engine that stores
	// an empty string as NULL reads back as NULL.
	var checksum, runID, errorText sql.NullString
	var hasBody int64
	if err := scanner.Scan(
		&row.identity, &checksum, &row.state, &row.attemptChecksum, &row.attemptOrder, &transactional,
		&runID, &attemptedAt, &appliedAt, &errorText, &hasBody,
	); err != nil {
		return repeatableRow{}, err
	}
	row.checksum = checksum.String
	row.runID = runID.String
	row.transactional = transactional != 0
	row.hasBody = hasBody != 0
	row.errorText = errorText.String
	var err error
	if row.attemptedAt, err = m.parseStoredTime("attempted_at", attemptedAt); err != nil {
		return repeatableRow{}, err
	}
	if row.appliedAt, err = m.parseStoredTime("applied_at", appliedAt); err != nil {
		return repeatableRow{}, err
	}
	return row, nil
}

// ensureRepeatableTable creates the record when it is absent. The checks that
// need no write ran when the run was planned: the name the target would
// truncate ([Migrator.refuseUnaddressableRepeatableRecord]) and an existing
// table somebody else owns ([Migrator.readRepeatableRows]). The ownership
// check runs again after the create, which is what catches a table created
// under the name in between.
//
// The template takes {table}, {engine} and {object}, the literal SQL Server's
// existence guard reads.
func (m *Migrator) ensureRepeatableTable(ctx context.Context) error {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return err
		}
		if err := store.Prepare(ctx, m.providerRepeatableTable()); err != nil {
			return fmt.Errorf("failed to create the repeatable migration record: %w", err)
		}
		return nil
	}
	create, err := m.createsMetadataTable(ctx, m.repeatableTableName())
	if err != nil {
		return fmt.Errorf("failed to create the repeatable migration record: %w", err)
	}
	if create {
		ddl, err := m.metadataTableStatement(expandTableStatement(
			m.revisionTable().CreateRepeatables,
			m.repeatableTable(),
			sqlStringLiteral(m.metadataObjectName(m.repeatableTableName())),
			revisionEngineClauseFor(m.connectionDialect(), m.migrationsEngine),
		))
		if err != nil {
			return fmt.Errorf("failed to create the repeatable migration record: %w", err)
		}
		if _, err := m.conn.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("failed to create the repeatable migration record: %w", err)
		}
	}
	return m.refuseForeignMetadataTable(ctx, m.repeatableTableName())
}

// readRepeatableBody reads the content the record keeps for identity, which
// only a replay of a record whose file no longer hashes to it needs. Whether
// a body is kept is the row's hasBody, never these bytes, so an empty body
// reads as kept whatever slice the driver returns for it.
func (m *Migrator) readRepeatableBody(ctx context.Context, identity string) ([]byte, error) {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return nil, err
		}
		return m.readProviderRepeatableBody(ctx, store, identity)
	}
	query := sqlutil.Rebind(m.connectionDialect(), "SELECT body FROM "+m.repeatableTable()+" WHERE "+m.repeatableIdentity()+" = ?")
	var body []byte
	if err := m.conn.QueryRowContext(ctx, query, identity).Scan(&body); err != nil {
		return nil, fmt.Errorf("failed to read the body of repeatable migration %s: %w", identity, err)
	}
	return body, nil
}

// ErrRepeatableClaimLost is returned when another run claimed a repeatable
// migration's row after this run read the record. A run that finds out when it
// claims the row stops before any statement of the body. A run that finds out
// when it records the outcome does not record it. A body that ran in a
// transaction is rolled back, and the row stays as the other run wrote it. A
// body that ran without a transaction stays in the database, so the row loses
// its applied digest and the next up run applies the file again.
var ErrRepeatableClaimLost = errors.New("another run changed the repeatable migration's record after this run read it")

// errRepeatableRowUnmatched is a claim's UPDATE that matched no row: another
// run's claim replaced the run this run read, or the row is gone.
var errRepeatableRowUnmatched = fmt.Errorf("%w: no row names the run this run read", ErrRepeatableClaimLost)

// errRepeatableRowNotOurs is an outcome that found no row naming this run:
// another run claimed the row while the body ran, or the row is gone.
var errRepeatableRowNotOurs = fmt.Errorf("%w: no row names this run", ErrRepeatableClaimLost)

// markRepeatableAttempt claims the identity for this run and records that an
// attempt is about to run, before any statement of its body does. It commits
// on its own, so a run that stops anywhere after it leaves a row that says an
// attempt started and has no outcome. The digest recorded as applied is left
// as it was.
//
// The claim is the write itself, and the run ID decides it: every run has its
// own, and a claim writes it. An UPDATE matches the row only while it still
// names the run this run read, and an INSERT is refused by the key when
// another run inserted first. A write that does not succeed cleanly is
// settled by [Migrator.settleRepeatableClaim]. Either way exactly one of two
// runs that read the same record goes on to run the body; the other refuses
// with [ErrRepeatableClaimLost].
func (m *Migrator) markRepeatableAttempt(ctx context.Context, attempt repeatableAttempt) error {
	err := m.writeRepeatableAttempt(ctx, attempt)
	if err == nil {
		return nil
	}
	return m.settleRepeatableClaim(ctx, attempt.repeatable.identity, err)
}

// writeRepeatableAttempt writes the attempt's row: an UPDATE of the row the
// run read, or an INSERT where it read none. An UPDATE that matched no row
// returns errRepeatableRowUnmatched.
//
// An engine whose UPDATE counts no rows cannot tell a claim it won from one
// it lost, so there the row is updated by its key alone and nothing decides
// between two runs that read the same record.
func (m *Migrator) writeRepeatableAttempt(ctx context.Context, attempt repeatableAttempt) error {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return err
		}
		return m.claimProviderRepeatable(ctx, store, attempt)
	}
	repeatable := attempt.repeatable
	dialect := m.connectionDialect()
	now := nativeRevisionTimestamp(time.Now())
	if !attempt.recorded {
		query := "INSERT INTO " + m.repeatableTable() + " (" + m.repeatableIdentity() + ", checksum, state, attempt_checksum, attempt_order, " +
			"transactional, run_id, attempted_at, applied_at, error) VALUES (?, '', ?, ?, ?, ?, ?, ?, NULL, NULL)"
		return executeSQLOn(ctx, m.conn, sqlutil.Rebind(dialect, query),
			repeatable.identity, RepeatableStateRunning, repeatable.checksum, attempt.order, attempt.transactionalColumn(),
			m.migrationLogRunID, now)
	}
	assignments := "state = ?, attempt_checksum = ?, attempt_order = ?, transactional = ?, run_id = ?, " +
		"attempted_at = ?, error = NULL"
	args := []any{
		RepeatableStateRunning, repeatable.checksum, attempt.order, attempt.transactionalColumn(),
		m.migrationLogRunID, now, repeatable.identity,
	}
	if m.revisionTable().UncountedUpdates {
		return executeSQLOn(ctx, m.conn, sqlutil.Rebind(dialect, m.repeatableUpdate(assignments, "")), args...)
	}
	query := m.repeatableUpdate(assignments, repeatableOwned)
	result, err := m.conn.ExecContext(ctx, sqlutil.Rebind(dialect, query), append(args, attempt.read.runID)...)
	if err != nil {
		return err
	}
	claimed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count the claimed row: %w", err)
	}
	if claimed == 0 {
		return errRepeatableRowUnmatched
	}
	return nil
}

// settleRepeatableClaim decides a claim whose write did not succeed cleanly:
// an UPDATE that matched no row, an INSERT the server refused, or any error
// from either, such as a serialization failure under contention. The row's run
// ID, read back on the run's connection, says who holds the identity. This
// run's ID means its write took effect, a response lost after the INSERT
// committed or a migrator run again over the row its own attempt left, and
// the claim holds. Another run's ID means the claim is lost. When the read
// fails or finds no row, the write's own error stands.
func (m *Migrator) settleRepeatableClaim(ctx context.Context, identity string, claimErr error) error {
	holder, found, err := m.repeatableRowRunID(ctx, m.conn, identity)
	if err != nil || !found {
		return claimErr
	}
	if holder == m.migrationLogRunID {
		return nil
	}
	if errors.Is(claimErr, errRepeatableRowUnmatched) {
		return fmt.Errorf("%w: run %q holds the row", ErrRepeatableClaimLost, holder)
	}
	return fmt.Errorf("%w: run %q holds the row: %w", ErrRepeatableClaimLost, holder, claimErr)
}

// scanRepeatableRowOn reads one row of the record on conn into dest: in the
// body's transaction when conn is bound to one, and on the run's connection
// otherwise. A transaction that cannot read a row returns an error. The
// connection must not answer for it: it reads outside the transaction, where
// the row the transaction wrote cannot be seen, or where SQL Server and SQLite
// make the read wait for the transaction that waits for it.
func (m *Migrator) scanRepeatableRowOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dest []any,
	query string,
	args ...any,
) error {
	query = sqlutil.Rebind(m.connectionDialect(), query)
	if conn == m.conn {
		return conn.QueryRowContext(ctx, query, args...).Scan(dest...)
	}
	transaction, ok := conn.Writer().(interface {
		ScanRow(ctx context.Context, dest []any, query string, args ...any) error
	})
	if !ok {
		return errors.New("the transaction reads no row back")
	}
	return transaction.ScanRow(ctx, dest, query, args...)
}

// repeatableRowRunID reads the run ID of the record's row for identity on
// conn, and whether there is one.
func (m *Migrator) repeatableRowRunID(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	identity string,
) (string, bool, error) {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return "", false, err
		}
		return m.providerRepeatableRunID(ctx, store, identity)
	}
	var runID sql.NullString
	err := m.scanRepeatableRowOn(ctx, conn, []any{&runID},
		"SELECT run_id FROM "+m.repeatableTable()+" WHERE "+m.repeatableIdentity()+" = ?", identity)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return runID.String, true, nil
}

// completeRepeatableOn records the attempt's content as applied, its digest
// and its bytes, on conn: the body's own transaction when it ran in one, so the
// record and the work commit together or not at all. A record whose last
// transactional attempt is unfinished therefore describes the content that
// applied before it.
//
// The row is written only while it still names this run. When another run
// claimed it while the body ran, the error wraps [ErrRepeatableClaimLost].
func (m *Migrator) completeRepeatableOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	repeatable *repeatableMigration,
) error {
	if store, err := conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return err
		}
		return m.completeProviderRepeatable(ctx, store, repeatable)
	}
	query, args := m.repeatableCompletion(repeatable)
	return m.writeRepeatableOutcome(ctx, conn, repeatable.identity, query, args)
}

// writeRepeatableOutcome runs query, the outcome of the attempt this run
// claimed, on conn. query matches the row only while it names this run, so an
// outcome that comes after another run's claim changes nothing, and the error
// then wraps [ErrRepeatableClaimLost].
//
// A count of rows only ever confirms the write. A write that is not known to
// have matched is settled by the run ID, read back on conn: SQL Server reports
// zero rows for every write under SET NOCOUNT ON, which the body can set and a
// server default can switch on, MySQL counts the rows an UPDATE changed rather
// than the rows it matched, and ClickHouse counts none.
func (m *Migrator) writeRepeatableOutcome(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	identity, query string,
	args []any,
) error {
	result, err := conn.ExecContext(ctx, sqlutil.Rebind(m.connectionDialect(), query), args...)
	if err != nil {
		return err
	}
	if written, err := result.RowsAffected(); err == nil && written > 0 && !m.revisionTable().UncountedUpdates {
		return nil
	}
	return m.settleRepeatableOutcome(ctx, conn, identity)
}

// settleRepeatableOutcome decides an outcome written on conn that is not known
// to have matched a row. It matched one when a row of the identity names this
// run. The read asks for that row rather than for the identity's holder:
// ClickHouse has no unique key, so two runs that claimed one new file left a
// row each.
func (m *Migrator) settleRepeatableOutcome(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	identity string,
) error {
	var own int64
	if err := m.scanRepeatableRowOn(ctx, conn, []any{&own},
		"SELECT COUNT(*) FROM "+m.repeatableTable()+" WHERE "+m.repeatableIdentity()+" = ?"+repeatableOwned,
		identity, m.migrationLogRunID); err != nil {
		return fmt.Errorf("read back the row of repeatable migration %s: %w", identity, err)
	}
	if own > 0 {
		return nil
	}
	holder, found, err := m.repeatableRowRunID(ctx, conn, identity)
	if err != nil || !found {
		return errRepeatableRowNotOurs
	}
	return fmt.Errorf("%w: run %q holds the row", ErrRepeatableClaimLost, holder)
}

// repeatableOwned is the condition that keeps an outcome to the row this run
// claimed. Its argument is the run's ID.
const repeatableOwned = " AND run_id = ?"

// repeatableCompletion is the statement that records the attempt's content
// as applied, and the values it binds.
func (m *Migrator) repeatableCompletion(repeatable *repeatableMigration) (string, []any) {
	assignments := "state = ?, checksum = ?, body = ?, applied_at = ?, error = NULL"
	args := []any{
		RepeatableStateApplied, repeatable.checksum, repeatable.body, nativeRevisionTimestamp(time.Now()),
		repeatable.identity, m.migrationLogRunID,
	}
	// An empty file is a kept body. Where a bound empty value is stored as
	// NULL, which reads as no body, the engine's own expression stores it.
	if empty := m.revisionTable().EmptyBinary; empty != "" && len(repeatable.body) == 0 {
		assignments = "state = ?, checksum = ?, body = " + empty + ", applied_at = ?, error = NULL"
		args = slices.Delete(args, 2, 3)
	}
	return m.repeatableUpdate(assignments, repeatableOwned), args
}

// refuseRepeatablesOverQuerySize refuses, before anything runs, a repeatable
// migration whose body the record cannot store on an engine whose driver
// writes bound values into the statement text. Without the refusal the body
// runs, the server refuses the statement that records it, and the row stays
// running; a retry runs the body again and fails the same way.
//
// The limit is the session's, read from the server, so a limit raised for the
// migration user is the one compared.
func (m *Migrator) refuseRepeatablesOverQuerySize(
	ctx context.Context,
	state *repeatableState,
	work []RepeatableWork,
) error {
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return err
		}
		return refuseRepeatablesOverBodyLimit(store, state, work)
	}
	table := m.revisionTable()
	if table.QuerySizeLimit == "" || len(work) == 0 {
		return nil
	}
	var limit int64
	if err := m.conn.QueryRowContext(ctx, table.QuerySizeLimit).Scan(&limit); err != nil {
		return fmt.Errorf("failed to read the server's %s: %w", table.QuerySizeSetting, err)
	}
	for _, item := range work {
		repeatable := state.repeatable(item.Identity)
		query, args := m.repeatableCompletion(repeatable)
		if err := refuseStatementOverLimit(repeatable.path, query, args, limit, table.QuerySizeSetting); err != nil {
			return err
		}
	}
	return nil
}

// refuseStatementOverLimit returns a [RepeatableStatementTooLongError] when
// query, with args written into its text, is longer than limit, the value of
// setting. A statement exactly limit bytes long is accepted.
func refuseStatementOverLimit(path, query string, args []any, limit int64, setting string) error {
	length := inlinedStatementLength(query, args)
	if int64(length) <= limit {
		return nil
	}
	return &RepeatableStatementTooLongError{Path: path, Length: length, Limit: limit, Setting: setting}
}

// inlinedStatementLength is the length in bytes, at least, of query once a
// driver has written each bound value into its text the way clickhouse-go
// does: a string or byte slice as a quoted literal whose backslashes, quotes
// and NUL bytes are escaped with a backslash, NULL for a nil byte slice, and a
// timestamp as a call no longer than 64 bytes.
func inlinedStatementLength(query string, args []any) int {
	length := len(query)
	for _, arg := range args {
		switch value := arg.(type) {
		case []byte:
			length += inlinedLiteralLength(string(value))
		case string:
			length += inlinedLiteralLength(value)
		case time.Time:
			length += 64
		default:
			length += len(fmt.Sprint(value))
		}
	}
	return length
}

// inlinedLiteralLength is the length of value as a quoted, escaped literal.
func inlinedLiteralLength(value string) int {
	return len(value) + 2 + strings.Count(value, `\`) + strings.Count(value, "'") + strings.Count(value, "\x00")
}

// errRepeatableOverlapped is what a provider's record says of an identity
// that two runs attempted at the same time.
var errRepeatableOverlapped = errors.New("two runs attempted this repeatable migration at the same time, at least one of " +
	"them without a transaction, so nothing says which content the database holds")

// disownRepeatable ends an attempt that ran without a transaction and lost its
// claim, and returns failure with what happens next. What the body did stays,
// and the other run's statements ran before, between or after its own. So the
// digest that run recorded, or is about to record, does not say what the
// database holds, and a record that kept it would answer the next up run with
// nothing to do.
//
// The row loses the applied digest, and keeps the rest of what the other run
// wrote. A file whose record names no applied content reads as changed, so the
// next up run applies it. A repeatable migration is written to run again.
//
// A row that is still running belongs to a run that can be at work. This run
// takes that row over, so the other run finds the claim lost in its turn. Its
// completion would otherwise put a digest back.
func (m *Migrator) disownRepeatable(ctx context.Context, attempt repeatableAttempt, failure error) error {
	durable, cancel := durableRevisionWriteContext(ctx)
	defer cancel()
	identity := attempt.repeatable.identity
	next, err := m.dropRepeatableDigest(durable, attempt)
	if err != nil {
		return fmt.Errorf("%w; the body ran without a transaction, so what it did stays, and the record of %s can name "+
			"content the database no longer holds (%w): run %s, then run up again", failure, identity, err,
			repaircommand.RepeatableRestart(identity, m.repeatableRecoverySelection()))
	}
	return fmt.Errorf("%w; the body ran without a transaction, so what it did stays, and %s", failure, next)
}

// dropRepeatableDigest makes the record of the attempt's identity name no
// applied content, and returns what the next up run does with it.
//
// run_id is assigned before state: MySQL evaluates the assignments of an
// UPDATE in order, and the first one asks for the state as it was.
//
// A provider's store has no write that removes a digest. There this run claims
// the row again and records the overlap as its failure, which the next run
// retries under --allow-dirty.
func (m *Migrator) dropRepeatableDigest(ctx context.Context, attempt repeatableAttempt) (string, error) {
	const applies = "the next up run applies the file again"
	identity := attempt.repeatable.identity
	store, err := m.conn.RepeatableStore()
	if err != nil {
		return "", err
	}
	if store != nil {
		holder, found, err := m.providerRepeatableRunID(ctx, store, identity)
		if err != nil || !found {
			return applies, err
		}
		attempt.recorded, attempt.read = true, repeatableRow{runID: holder}
		if err := m.claimProviderRepeatable(ctx, store, attempt); err != nil {
			return "", err
		}
		return "the next up run with --allow-dirty applies the file again",
			m.failProviderRepeatable(ctx, store, attempt.repeatable, errRepeatableOverlapped)
	}
	query := sqlutil.Rebind(m.connectionDialect(), m.repeatableUpdate("checksum = '', "+
		"run_id = CASE WHEN state = ? THEN ? ELSE run_id END, state = CASE WHEN state = ? THEN ? ELSE state END", ""))
	_, err = m.conn.ExecContext(ctx, query,
		RepeatableStateRunning, m.migrationLogRunID, RepeatableStateRunning, RepeatableStateApplied, identity)
	return applies, err
}

// failRepeatable records that the attempt's body failed. It runs on a context
// of its own, detached from the one the body ran under, because a body stopped
// by a deadline or an interrupt arrives here with that context already done.
//
// The error text quotes the body, which holds whatever bytes its author wrote,
// so it is stored the way the revision table stores one: a column with a
// character set refuses bytes outside it, and the row would stay running over
// a failure whose cause is known.
//
// The row is written only while it still names this run. When another run
// claimed it while the body ran, the error wraps [ErrRepeatableClaimLost].
func (m *Migrator) failRepeatable(ctx context.Context, repeatable *repeatableMigration, failure error) error {
	durable, cancel := durableRevisionWriteContext(ctx)
	defer cancel()
	if store, err := m.conn.RepeatableStore(); err != nil || store != nil {
		if err != nil {
			return err
		}
		return m.failProviderRepeatable(durable, store, repeatable, failure)
	}
	query := m.repeatableUpdate("state = ?, error = ?", repeatableOwned)
	return m.writeRepeatableOutcome(durable, m.conn, repeatable.identity, query, []any{
		RepeatableStateFailed, recordedText(failureText(failure)), repeatable.identity,
		m.migrationLogRunID,
	})
}
