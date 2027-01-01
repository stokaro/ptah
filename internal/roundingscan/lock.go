package roundingscan

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/dbschema"
	"ptah.run/internal/lexer"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlsafety"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/tableref"
)

// releaseTimeout bounds the statement that releases a session's scan lock,
// which runs after the caller's context may have ended: a lock left on a
// session that serves the next statement keeps it from every other table.
const releaseTimeout = 5 * time.Second

// Lock is the lock a dialect's descriptor states for the last read of a
// change's rows; see [descriptor.ScanLock].
type Lock struct {
	dialect string
	lock    descriptor.ScanLock
}

// LockOf returns the lock of dialect. An unregistered dialect takes none.
func LockOf(dialect string) Lock {
	described, _ := platform.Lookup(dialect)
	return Lock{dialect: dialect, lock: described.ScanLock}
}

// Takes reports whether the engine takes a lock that keeps writers out.
func (l Lock) Takes() bool {
	return l.lock.Table != ""
}

// Session reports a lock that belongs to the session and that a statement
// releases, rather than one that lasts until its transaction ends. A session
// that holds one reaches no other table, so it brackets one statement.
func (l Lock) Session() bool {
	return l.lock.Release != ""
}

// Absent says why the engine takes no lock, in a clause that completes "the
// read holds no lock because ...".
func (l Lock) Absent() string {
	if l.lock.Absent != "" {
		return l.lock.Absent
	}
	return fmt.Sprintf("dialect %q states no table lock", l.dialect)
}

// Take locks each of tables through exec, in order: with one statement where
// the engine states one for every table ([descriptor.ScanLock.Tables]), since
// there a second lock statement releases the first, and with a statement for
// each table otherwise. A name that does not parse is refused before any
// statement is sent. It sends nothing where the engine takes no lock, or for
// no table.
func (l Lock) Take(ctx context.Context, exec catalog.SchemaExecutor, tables []string) error {
	if !l.Takes() || len(tables) == 0 {
		return nil
	}
	entries := make([]string, 0, len(tables))
	for _, table := range tables {
		ref, parsed := tableref.Parse(table)
		if !parsed {
			return fmt.Errorf("lock %s against writers: the table name does not parse", tableref.Phrase(table))
		}
		name := sqlident.QualifiedIdent(l.dialect, ref.Schema, ref.Name)
		entries = append(entries, strings.ReplaceAll(l.lock.Table, descriptor.ScanLockTable, name))
	}
	if l.lock.Tables != "" {
		statement := strings.ReplaceAll(l.lock.Tables, descriptor.ScanLockTables, strings.Join(entries, ", "))
		if err := exec.ExecuteSQL(ctx, statement); err != nil {
			phrases := make([]string, len(tables))
			for i, table := range tables {
				phrases[i] = tableref.Phrase(table)
			}
			return fmt.Errorf("lock %s against writers: %w", strings.Join(phrases, ", "), err)
		}
		return nil
	}
	for i, statement := range entries {
		if err := exec.ExecuteSQL(ctx, statement); err != nil {
			return fmt.Errorf("lock %s against writers: %w", tableref.Phrase(tables[i]), err)
		}
	}
	return nil
}

// Release releases every lock [Lock.Take] took on the session of exec, where
// the lock belongs to the session. It runs on a context that outlives ctx, for
// a bounded time, so a canceled run still gives the session back unlocked.
func (l Lock) Release(ctx context.Context, exec catalog.SchemaExecutor) error {
	if !l.Session() {
		return nil
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := exec.ExecuteSQL(releaseCtx, l.lock.Release); err != nil {
		return fmt.Errorf("release the scan lock: %w", err)
	}
	return nil
}

// Converts reports whether statement, written for dialect, changes the type of
// the column of change ([conversions]) in any statement the server runs from
// it ([statementsOf]). Names compare without regard to case, as [HeldColumn]
// matches them. A statement that names the table and the column and whose
// statements or conversions cannot be read is taken to convert it, so the lock
// is taken around it rather than left out. An executable comment is read as
// the SQL it holds, as [FromStatements] reads it.
func Converts(dialect, statement string, change Change) bool {
	statement = sqlsafety.SQLForAssessment(statement, dialect)
	if !Names(dialect, statement, change) {
		return false
	}
	parts, err := statementsOf(dialect, statement)
	if err != nil {
		return true
	}
	for _, part := range parts {
		converted, err := conversions(dialect, part)
		if err != nil {
			return true
		}
		for _, typeChange := range converted {
			name, ok := storedtype.TokenName(dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: typeChange.Column})
			if ok && strings.EqualFold(name, change.Column) && sameTableFolded(dialect, typeChange.Table, change.Table) {
				return true
			}
		}
	}
	return false
}

// ReferencedTables lists the tables the foreign keys of statement reference, in
// the order written. A lock that limits the session to the tables it lists has
// to list them: an ALTER that adds a foreign key while it converts a column
// reads the parent on the same session.
func ReferencedTables(dialect, statement string) []string {
	tokens := words(dialect, statement)
	var parents []string
	for i := range tokens {
		if keyword(tokens, i) != "references" || i+1 >= len(tokens) {
			continue
		}
		name, ok := storedtype.TokenName(dialect, tokens[i+1])
		if !ok {
			continue
		}
		var schema string
		if operator(tokens, i+2, ".") && i+3 < len(tokens) {
			schema = name
			if name, ok = storedtype.TokenName(dialect, tokens[i+3]); !ok {
				continue
			}
		}
		parents = append(parents, tableref.Canonical(schema, name))
	}
	return parents
}

// Tables lists the tables of changes, in the order each first appears.
func Tables(changes []Change) []string {
	grouped := byTable(changes)
	tables := make([]string, len(grouped))
	for i, group := range grouped {
		tables[i] = group[0].Table
	}
	return tables
}

// WarnUnlocked raises, for each table, the run warning that the last read of
// its rows holds no lock, because of reason, so a value written between that
// read and the column type change is converted without being read. Without a
// run it logs the warning.
func WarnUnlocked(ctx context.Context, tables []string, reason string) {
	if len(tables) == 0 {
		return
	}
	for _, table := range tables {
		line := fmt.Sprintf("the values of %s are read before its column type change without a lock that keeps "+
			"writers out, because %s: a value written between the read and the change is converted without being read",
			tableref.Phrase(table), reason)
		out := rundiag.Stream(ctx)
		if out == nil {
			slog.WarnContext(ctx, line)
			continue
		}
		_ = rundiag.Warn(ctx, out, rundiag.UnlockedRoundingScans, rundiag.Record{
			Key:   table,
			Line:  line,
			Attrs: []slog.Attr{slog.String("table", table)},
		})
	}
	rundiag.Settle(ctx, rundiag.UnlockedRoundingScans)
}

// Rescan is the last read of the rows of a batch's changes, which runs where
// the batch's statements run.
type Rescan struct {
	// Changes are the conversions whose rows the read counts, as [Refuse]
	// counts them.
	Changes []Change
	// Request is how the caller asks for the changes without the read,
	// which a refusal names.
	Request string
	// Since is the sentence a refusal ends with: why a row the earlier read
	// did not see can hold such a value now. Empty adds none.
	Since string
}

// Run runs a batch of count units through run, which runs units [from, to) on
// exec, and reads the rows of each change of r again before the statement that
// converts it, under the lock the dialect states ([LockOf]). It refuses as
// [Refuse] does, before the statement runs. session is the pinned session the
// batch runs on; tx is the transaction the batch runs in, begun on session
// before any unit ran, or nil; statements is the SQL of each unit, or nil for a
// batch of operations a provider runs.
//
// A lock that lasts until its transaction ends is taken at the start of tx, on
// every table, before any statement, so the read sees every row a writer
// committed whatever the isolation level; without tx, each converting statement
// runs in a transaction of its own that takes the lock and reads the rows
// first. A session's lock brackets each converting statement: taken, the rows
// read, the statement, released. Where the engine takes no lock, the batch
// holds provider operations, or no statement reads as the one that converts a
// change, the rows are read before the batch without a lock, and
// [WarnUnlocked] names each table and why.
func (r Rescan) Run(
	ctx context.Context,
	session *dbschema.DatabaseConnection,
	tx catalog.SchemaTransaction,
	statements []string,
	count int,
	run func(ctx context.Context, exec catalog.SchemaExecutor, from, to int) error,
) error {
	exec := catalog.SchemaExecutor(session.Writer())
	if tx != nil {
		exec = tx
	}
	if len(r.Changes) == 0 {
		return runUnits(ctx, run, exec, 0, count)
	}
	if exec.IsDryRun() {
		// Nothing converts a value, so there is no window to close, and a
		// lock statement would read as part of the batch.
		if err := r.refuse(ctx, session, r.Changes); err != nil {
			return err
		}
		return runUnits(ctx, run, exec, 0, count)
	}
	dialect := session.Info().Dialect
	lock := LockOf(dialect)
	switch {
	case !lock.Takes():
		return r.unlocked(ctx, session, tx, r.Changes, lock.Absent(), func() error { return runUnits(ctx, run, exec, 0, count) })
	case statements == nil:
		return r.unlocked(ctx, session, tx, r.Changes, "the batch holds operations a provider runs, which no lock statement can precede",
			func() error { return runUnits(ctx, run, exec, 0, count) })
	case tx != nil && !lock.Session():
		if err := lock.Take(ctx, tx, Tables(r.Changes)); err != nil {
			return err
		}
		if err := r.refuse(ctx, session.WithExecutor(tx), r.Changes); err != nil {
			return err
		}
		return runUnits(ctx, run, tx, 0, count)
	}
	placed, unplaced := place(dialect, statements, r.Changes)
	return r.unlocked(ctx, session, tx, unplaced, "no statement of the batch reads as the one that converts the column", func() error {
		from := 0
		for i := range statements {
			if len(placed[i]) == 0 {
				continue
			}
			if err := runUnits(ctx, run, exec, from, i); err != nil {
				return err
			}
			at := i
			if err := r.bracket(ctx, lock, session, tx, placed[i], func(exec catalog.SchemaExecutor) error {
				return run(ctx, exec, at, at+1)
			}); err != nil {
				return err
			}
			from = i + 1
		}
		return runUnits(ctx, run, exec, from, count)
	})
}

// unlocked reads the rows of changes before then runs, without a lock, after
// warning of each of their tables. It reads nothing for no change.
func (r Rescan) unlocked(
	ctx context.Context,
	session *dbschema.DatabaseConnection,
	tx catalog.SchemaTransaction,
	changes []Change,
	reason string,
	then func() error,
) error {
	if len(changes) == 0 {
		return then()
	}
	WarnUnlocked(ctx, Tables(changes), reason)
	conn := session
	if tx != nil {
		conn = session.WithExecutor(tx)
	}
	if err := r.refuse(ctx, conn, changes); err != nil {
		return err
	}
	return then()
}

// bracket runs statement, which converts the columns of changes, after taking
// lock on their tables and reading their rows. A session's lock is taken on
// the batch's own executor and released after the statement whatever its
// outcome. A lock that lasts until its transaction ends, with no transaction
// around the batch, is taken in a transaction of the statement's own.
func (r Rescan) bracket(
	ctx context.Context,
	lock Lock,
	session *dbschema.DatabaseConnection,
	tx catalog.SchemaTransaction,
	changes []Change,
	statement func(catalog.SchemaExecutor) error,
) (resultErr error) {
	if lock.Session() {
		exec := catalog.SchemaExecutor(session.Writer())
		scan := session
		if tx != nil {
			exec, scan = tx, session.WithExecutor(tx)
		}
		if err := lock.Take(ctx, exec, Tables(changes)); err != nil {
			return errors.Join(err, lock.Release(ctx, exec))
		}
		defer func() { resultErr = errors.Join(resultErr, lock.Release(ctx, exec)) }()
		if err := r.refuse(ctx, scan, changes); err != nil {
			return err
		}
		return statement(exec)
	}
	own, err := session.SchemaWriter().BeginTransaction(ctx)
	if err != nil {
		return fmt.Errorf("begin the transaction that locks %s against writers: %w", tableref.Phrase(changes[0].Table), err)
	}
	if err := r.lockedStatement(ctx, lock, session.WithExecutor(own), own, changes, statement); err != nil {
		return errors.Join(err, own.Rollback())
	}
	if err := own.Commit(); err != nil {
		return fmt.Errorf("commit the transaction that converts %s: %w", tableref.Phrase(changes[0].Table), err)
	}
	return nil
}

// lockedStatement takes lock in own, reads the rows of changes on scan, which
// queries in own, and runs statement in own.
func (r Rescan) lockedStatement(
	ctx context.Context,
	lock Lock,
	scan *dbschema.DatabaseConnection,
	own catalog.SchemaTransaction,
	changes []Change,
	statement func(catalog.SchemaExecutor) error,
) error {
	if err := lock.Take(ctx, own, Tables(changes)); err != nil {
		return err
	}
	if err := r.refuse(ctx, scan, changes); err != nil {
		return err
	}
	return statement(own)
}

// refuse is [Refuse] of changes on conn, with r's request and its sentence.
func (r Rescan) refuse(ctx context.Context, conn *dbschema.DatabaseConnection, changes []Change) error {
	err := Refuse(ctx, conn, changes, r.Request)
	if err == nil || r.Since == "" {
		return err
	}
	return fmt.Errorf("%w. %s", err, r.Since)
}

// place maps the index of each statement that converts a column of changes to
// the changes it converts, and returns the changes no statement converts.
func place(dialect string, statements []string, changes []Change) (map[int][]Change, []Change) {
	placed := make(map[int][]Change)
	var unplaced []Change
	for _, change := range changes {
		found := false
		for i, statement := range statements {
			if Converts(dialect, statement, change) {
				placed[i] = append(placed[i], change)
				found = true
			}
		}
		if !found {
			unplaced = append(unplaced, change)
		}
	}
	return placed, unplaced
}

// runUnits runs units [from, to) through run, and nothing for an empty range.
func runUnits(
	ctx context.Context,
	run func(ctx context.Context, exec catalog.SchemaExecutor, from, to int) error,
	exec catalog.SchemaExecutor,
	from, to int,
) error {
	if from >= to {
		return nil
	}
	return run(ctx, exec, from, to)
}
