package embedpg

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedstore"
)

// Outbox is the PostgreSQL transactional outbox for one source table.
//
// The mechanism is a trigger rather than an application write, and that is the
// whole guarantee: the event row and the source change are the same
// transaction, so a change that committed has an event and a change that rolled
// back has none. An application that writes both does not have that property --
// it has two writes and a hope (stokaro/ptah#2068).
type Outbox struct {
	db   outboxDatabase
	spec embedgen.Spec
}

// outboxDatabase is the SQL surface used while preparing or consuming an
// outbox. Both a pool and the pinned lifecycle session used by prepare satisfy
// it.
type outboxDatabase interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

// NewOutbox returns an outbox for a specification.
func NewOutbox(db outboxDatabase, spec embedgen.Spec) (*Outbox, error) {
	if err := validateSource(spec); err != nil {
		return nil, err
	}
	return &Outbox{db: db, spec: spec}, nil
}

// TableName is what this outbox's table is called.
//
// Named for the source table it watches rather than for the generation,
// because two generations over one table share the changes: the events say
// what happened to a row, and what a row MEANS is the generation's business.
//
// The name carries the sanitized table for a reader and a digest of the
// QUALIFIED name for correctness. Both halves are needed. Without the digest,
// `public.docs` and `archive.docs` produced one outbox table, one capture
// function and one pair of trigger names -- and since Install issues CREATE OR
// REPLACE FUNCTION, preparing the second rewrote the first's capture function
// to read the second specification's columns, after which every insert and
// delete on the first source table failed with `record "new" has no field ...`
// (stokaro/ptah#2629). Without the sanitized table nobody can tell at a glance
// which outbox they are looking at.
//
// The digest covers the schema and the table separately rather than a joined
// string, so a schema called `a_b` with table `c` and a schema `a` with table
// `b_c` cannot fold onto one name -- the same reason a key's components are
// length-prefixed everywhere else in the lifecycle.
func (o *Outbox) TableName() string {
	return o.objectName("")
}

func (o *Outbox) objectName(suffix string) string {
	return embedgen.ObjectName(embedstore.TablePrefix+"outbox_"+sanitizeIdentifier(o.spec.Source.Table),
		SourceIdentity(o.spec.Source.Schema, o.spec.Source.Table), suffix)
}

// SourceIdentity is what identifies the source a run reads and an outbox
// captures.
//
// One function because the two were each deciding it. An outbox is keyed on the
// qualified pair, digested; a run recorded `spec.Source.Table` alone, so
// `public.docs` and `archive.docs` were two outboxes and one source string --
// and OutboxFloor, which matches readers by that string, gave each of them the
// other's floor (stokaro/ptah#2724).
//
// The schema and the table are separate components, so a schema `a_b` with
// table `c` and a schema `a` with table `b_c` cannot fold onto one identity --
// the same reason a key's components are length-prefixed everywhere else in the
// lifecycle.
func SourceIdentity(schema, table string) string {
	return embedstore.SourceIdentity(schema, table)
}

// FunctionName is what this outbox's trigger function is called.
func (o *Outbox) FunctionName() string {
	return o.objectName("_capture")
}

// TriggerNames are what the triggers on the source table are called.
//
// Two of them, not one. An insert or a delete is always a change worth
// recording; an update is only worth recording when it touched a column the
// generation actually reads, and PostgreSQL's WHEN clause is what expresses
// that -- but a WHEN clause referring to OLD cannot sit on a trigger that also
// fires for INSERT.
func (o *Outbox) TriggerNames() []string {
	return []string{o.objectName("_write"), o.objectName("_update")}
}

// installForSpecs installs one source-level outbox for every live generation
// that reads it. Keys and versions are stored once in each event, so those
// contracts must agree. The update trigger watches the union of every
// generation's inputs and filter columns; otherwise preparing generation B
// replaces generation A's trigger and a change only A cares about disappears.
func (o *Outbox) installForSpecs(ctx context.Context, specs []embedgen.Spec) error {
	if err := o.validateSharedSpecs(specs); err != nil {
		return err
	}

	watched := make([]string, 0)
	for _, spec := range specs {
		candidate := &Outbox{db: o.db, spec: spec}
		// The filter's columns are asked of the server before anything is
		// created, because the update trigger has to watch them and this package
		// cannot parse SQL. See [Outbox.filterColumns].
		filtered, err := candidate.filterColumns(ctx)
		if err != nil {
			return err
		}
		watched = append(watched, spec.Source.KeyFields...)
		watched = append(watched, spec.Source.InputFields...)
		watched = append(watched, candidate.versionColumns()...)
		watched = append(watched, filtered...)
	}
	transaction, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin outbox installation for %s: %w", o.spec.Source.Table, err)
	}
	defer func() { _ = transaction.Rollback() }()
	// Resolve the installation schema once, under the same transaction as
	// the DDL. Application connections can have another search path.
	var schema string
	if err := transaction.QueryRowContext(ctx, "SELECT pg_catalog.current_schema()").Scan(&schema); err != nil {
		return fmt.Errorf("resolve outbox schema: %w", err)
	}
	for _, statement := range o.installStatements(schema, watched) {
		if _, err := transaction.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("install outbox for %s: %w", o.spec.Source.Table, err)
		}
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("finish outbox installation for %s: %w", o.spec.Source.Table, err)
	}
	return nil
}

// InstallForIsolatedSource installs this generation's source contract after a
// caller has established that no other live generation shares the outbox.
//
// Store.PrepareRun makes that decision under the source lifecycle lock. The
// distinction matters because installing one specification over a shared
// source would discard fields watched only by another generation. Integration
// fixtures that own their source table use the same production path directly.
func (o *Outbox) InstallForIsolatedSource(ctx context.Context) error {
	return o.installForSpecs(ctx, []embedgen.Spec{o.spec})
}

func (o *Outbox) validateSharedSpecs(specs []embedgen.Spec) error {
	if len(specs) == 0 {
		return fmt.Errorf("install outbox for %s: no source contracts were provided",
			o.spec.Source.Table)
	}
	for _, spec := range specs {
		if spec.Source.Schema != o.spec.Source.Schema ||
			spec.Source.Table != o.spec.Source.Table {
			return fmt.Errorf(
				"install outbox for %s: generation source %s does not match %s",
				o.spec.Source.Table,
				embedstore.QualifiedName(spec.Source.Schema, spec.Source.Table),
				embedstore.QualifiedName(o.spec.Source.Schema, o.spec.Source.Table))
		}
		if !slices.Equal(spec.Source.KeyFields, o.spec.Source.KeyFields) ||
			spec.Source.VersionStrategy != o.spec.Source.VersionStrategy ||
			spec.Source.VersionField != o.spec.Source.VersionField {
			return fmt.Errorf(
				"install outbox for %s: live generations sharing one source must use "+
					"the same ordered key fields, version strategy, and version field",
				o.spec.Source.Table)
		}
	}
	return nil
}

// filterColumns asks PostgreSQL which columns `source.filter` reads.
//
// The update trigger fires only when a watched column changed, and the watched
// set was the key, the input fields and the version. A row that leaves the
// filter's scope through any other column -- `published` flipping to false --
// therefore produced no event at all, so catch-up never learned, and the row
// kept a vector for a generation whose specification excludes it
// (stokaro/ptah#2659).
//
// The columns are read from the server rather than parsed here. A filter is
// arbitrary SQL: `published`, `NOT archived`, `status = ANY('{a,b}')`,
// `lower(kind) = 'x'`. Parsing it would be a second, worse SQL parser, and one
// whose mistakes are silent -- a column it failed to find is a column the
// trigger does not watch, which is the defect again.
//
// So the filter is offered to PostgreSQL as a CHECK constraint on a throwaway
// copy of the source table, and its columns are read back out of
// `pg_constraint.conkey`. The whole probe runs inside a transaction that is
// always rolled back, so nothing it creates outlives the call.
//
// A filter PostgreSQL will not accept as a CHECK is refused rather than
// silently unwatched. Measured on 17: it rejects a subquery -- `cannot use
// subquery in check constraint` -- which is the honest answer, since a
// row-level trigger could not evaluate one either.
//
// What it does NOT reject is a time-based predicate. `updated_at > now()::text`
// is accepted and reports `updated_at`, so the trigger watches the right
// column and the scope still moves with the clock, with no write to observe.
// No column trigger can catch that, and this probe does not pretend to: such a
// filter is watched as well as it can be, and a row that leaves scope because
// time passed is found by the next full verification rather than by an event.
func (o *Outbox) filterColumns(ctx context.Context) ([]string, error) {
	filter := strings.TrimSpace(o.spec.Source.Filter)
	if filter == "" {
		return nil, nil
	}

	transaction, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("read the filter's columns for %s: %w", o.spec.Source.Table, err)
	}
	// Always. The probe's whole purpose is to ask a question, and a committed
	// answer would leave a temporary table and a constraint behind.
	defer func() { _ = transaction.Rollback() }()

	const probe = "ptah_filter_probe"
	const constraint = "ptah_filter_probe_check"
	// #nosec G201 -- the relation name comes from the specification and goes
	// through qualify/quoteIdentifier; the filter is the operator's own SQL,
	// which is what the field is for and what this probe exists to inspect.
	create := fmt.Sprintf("CREATE TEMP TABLE %s (LIKE %s) ON COMMIT DROP",
		quoteIdentifier(probe), o.qualifiedSourceTable())
	if _, err := transaction.ExecContext(ctx, create); err != nil {
		return nil, fmt.Errorf("read the filter's columns for %s: %w", o.spec.Source.Table, err)
	}
	// #nosec G201 -- as above.
	add := fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s)",
		quoteIdentifier(probe), quoteIdentifier(constraint), filter)
	if _, err := transaction.ExecContext(ctx, add); err != nil {
		return nil, fmt.Errorf(
			"source.filter %q cannot be watched for changes: PostgreSQL refused it as a CHECK "+
				"constraint (%w). A filter the outbox cannot watch is one a row can leave "+
				"without producing an event, which would leave the vector behind",
			filter, err)
	}

	rows, err := transaction.QueryContext(ctx, filterColumnsSQL, constraint)
	if err != nil {
		return nil, fmt.Errorf("read the filter's columns for %s: %w", o.spec.Source.Table, err)
	}
	defer rows.Close()

	columns := make([]string, 0)
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, fmt.Errorf("read the filter's columns for %s: %w", o.spec.Source.Table, err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the filter's columns for %s: %w", o.spec.Source.Table, err)
	}
	return columns, nil
}

// filterColumnsSQL names the columns one constraint reads, in column order.
//
// `conkey` is the attribute numbers the constraint depends on, which is exactly
// the question: which columns, if changed, could change this predicate's answer.
// The constraint is found by name AND by namespace, because a constraint name
// is unique only within a schema. Without the second condition the probe
// answers with the columns of any identically named constraint anywhere in the
// database -- measured on PostgreSQL 17, a `ptah_filter_probe_check` sitting on
// an unrelated table added that table's column to the answer, and a column the
// filter never reads becomes a column the update trigger watches. If the
// collision happened to name the generation's own vector column, Ptah's writes
// would fire the trigger and the non-terminating catch-up loop of ADR 0014 §5
// would be back.
//
// `pg_my_temp_schema()` is the session's own temporary schema, so the scope is
// narrower than a name comparison can be: no other session's probe is visible
// through it either.
const filterColumnsSQL = `SELECT a.attname
	FROM pg_constraint c
	JOIN unnest(c.conkey) AS k(attnum) ON true
	JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
	WHERE c.conname = $1 AND c.connamespace = pg_my_temp_schema()
	ORDER BY a.attnum`

// installStatements renders what Install runs.
func (o *Outbox) installStatements(schema string, filtered []string) []string {
	table := qualify(schema, o.TableName())
	function := qualify(schema, o.FunctionName())
	// Only the installer needs EXECUTE to attach a trigger. The function
	// runs as its owner, so other roles must not attach it to their tables.
	statements := []string{o.createTable(table), o.createFunction(function, table),
		"REVOKE EXECUTE ON FUNCTION " + function + "() FROM PUBLIC"}
	statements = append(statements, o.dropTriggers()...)
	return append(statements, o.createWriteTrigger(function), o.createUpdateTrigger(function, filtered))
}

// createTable renders the outbox table.
//
// The transaction identity is a column of its own beside the sequence, and it
// is the one reads are bounded by. A sequence is allocated when the row is
// inserted and a transaction becomes visible when it commits, so two events
// routinely commit out of sequence order -- a reader advancing a sequence cursor
// past a committed event steps over an earlier one still in flight.
func (o *Outbox) createTable(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		sequence BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		xact BIGINT NOT NULL,
		row_key TEXT NOT NULL,
		operation TEXT NOT NULL,
		source_version TEXT,
		at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
	)`, table)
	// `at` is for a person reading the trail and is never the ordering key.
	// clock_timestamp() is taken at the write like the sequence is, so the two
	// agree on any tidy machine -- and it has microsecond resolution, so two
	// writes can share a value, and it follows the system clock, so it can go
	// backwards. A sequence does neither.
}

// createFunction renders the capture function.
//
// It writes a key and a version and nothing else. Capturing the row would make
// the outbox a second copy of the corpus, with its own retention and its own
// set of people who can read it -- and it would be tempting, because rereading
// the source costs a query and the row is right there in NEW.
func (o *Outbox) createFunction(function, table string) string {
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger AS $ptah$
		DECLARE
			captured_key jsonb;
			captured_version text;
		BEGIN
			IF (TG_OP = 'DELETE') THEN
				captured_key := to_jsonb(ARRAY[%s]);
				captured_version := %s;
			ELSE
				captured_key := to_jsonb(ARRAY[%s]);
				captured_version := %s;
				IF TG_OP = 'UPDATE' AND to_jsonb(ARRAY[%s]) IS DISTINCT FROM captured_key THEN
					INSERT INTO %s (xact, row_key, operation, source_version)
					VALUES (pg_current_xact_id()::text::bigint, to_jsonb(ARRAY[%s])::text, 'delete', %s);
				END IF;
			END IF;
			INSERT INTO %s (xact, row_key, operation, source_version)
			VALUES (pg_current_xact_id()::text::bigint, captured_key::text, lower(TG_OP), captured_version);
			RETURN NULL;
		END;
	$ptah$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp%s`,
		function,
		o.keyExpression("OLD"), o.versionExpression("OLD"),
		o.keyExpression("NEW"), o.versionExpression("NEW"),
		o.keyExpression("OLD"), table,
		o.keyExpression("OLD"), o.versionExpression("OLD"),
		table, outboxTextSettings())
}

func outboxTextSettings() string {
	var clauses []string
	for name, value := range textSettings {
		clauses = append(clauses, " SET "+name+" = '"+value+"'")
	}
	slices.Sort(clauses)
	return strings.Join(clauses, "")
}

// keyExpression renders the key components as text, from OLD or NEW.
func (o *Outbox) keyExpression(record string) string {
	components := make([]string, 0, len(o.spec.Source.KeyFields))
	for _, field := range o.spec.Source.KeyFields {
		components = append(components, fmt.Sprintf("%s.%s::text", record, quoteIdentifier(field)))
	}
	return strings.Join(components, ", ")
}

// versionExpression renders the source version, or NULL under a strategy that
// establishes none.
func (o *Outbox) versionExpression(record string) string {
	field := strings.TrimSpace(o.spec.Source.VersionField)
	if field == "" {
		return "NULL"
	}
	return fmt.Sprintf("%s.%s::text", record, quoteIdentifier(field))
}

// dropTriggers removes a previous installation.
//
// CREATE TRIGGER has no IF NOT EXISTS, so reinstalling means dropping first.
// The drop is IF EXISTS because the first install has nothing to drop.
func (o *Outbox) dropTriggers() []string {
	statements := make([]string, 0, len(o.TriggerNames()))
	for _, name := range o.TriggerNames() {
		statements = append(statements, fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
			quoteIdentifier(name), o.qualifiedSourceTable()))
	}
	return statements
}

// createWriteTrigger records every insert and every delete.
//
// AFTER, so a change the statement itself rolls back leaves no event, and FOR
// EACH ROW, because the events are about rows.
func (o *Outbox) createWriteTrigger(function string) string {
	return fmt.Sprintf(
		"CREATE TRIGGER %s AFTER INSERT OR DELETE ON %s FOR EACH ROW EXECUTE FUNCTION %s()",
		quoteIdentifier(o.TriggerNames()[0]), o.qualifiedSourceTable(),
		function)
}

// createUpdateTrigger records an update only when it touched something the
// generation reads.
//
// This is not an optimization. A generation's vector column lives ON the source
// table, so Ptah's own writes are updates to it -- and an outbox that recorded
// them would hand catch-up an event for every vector it just wrote, which it
// would then reread, re-embed, and write again. Measured against a live server
// before this clause existed: the catch-up loop did not terminate.
//
// The columns compared are the ones that decide a vector: the key, the input
// fields, and the version. An application update to an unrelated column
// produces no event for the same reason -- the vector it would recompute is the
// vector already there.
func (o *Outbox) createUpdateTrigger(function string, filtered []string) string {
	return fmt.Sprintf(
		"CREATE TRIGGER %s AFTER UPDATE ON %s FOR EACH ROW WHEN ((%s) IS DISTINCT FROM (%s)) "+
			"EXECUTE FUNCTION %s()",
		quoteIdentifier(o.TriggerNames()[1]), o.qualifiedSourceTable(),
		o.watchedColumns("OLD", filtered), o.watchedColumns("NEW", filtered),
		function)
}

// watchedColumns renders the columns whose change decides a vector, or whether
// the row is one at all.
//
// The second half is the filter's, and it is why this takes a parameter. A
// column that decides SCOPE decides as much as one that decides content: a row
// leaving the filter keeps a vector the specification excludes, and a row
// entering it has none. Neither produces an event unless the trigger watches
// the column that moved (stokaro/ptah#2659).
//
// Duplicates are dropped rather than tolerated. A filter over an input field --
// `body IS NOT NULL` is the ordinary case -- would otherwise name it twice, and
// the comparison is a row constructor whose arity has to match on both sides.
func (o *Outbox) watchedColumns(record string, filtered []string) string {
	fields := append([]string(nil), o.spec.Source.KeyFields...)
	fields = append(fields, o.spec.Source.InputFields...)
	fields = append(fields, o.versionColumns()...)
	fields = append(fields, filtered...)
	rendered := make([]string, 0, len(fields))
	seen := make(map[string]bool, len(fields))
	for _, field := range fields {
		if seen[field] {
			continue
		}
		seen[field] = true
		// The provider sees text. Comparing the native values can merge
		// different spellings (citext) or fail to find equality (json).
		rendered = append(rendered, fmt.Sprintf(`%s.%s::text COLLATE "C"`, record, quoteIdentifier(field)))
	}
	return strings.Join(rendered, ", ")
}

// versionColumns names the source version column, and is empty under a strategy
// that establishes none.
func (o *Outbox) versionColumns() []string {
	if field := strings.TrimSpace(o.spec.Source.VersionField); field != "" {
		return []string{field}
	}
	return nil
}

// Installed reports whether the trigger is actually on the source table.
//
// Asked of the catalog rather than remembered, because "we installed it" is a
// statement about a past run and the question is about now: a table restored
// from a dump, or recreated by a migration, has no trigger and no memory of
// having had one.
func (o *Outbox) Installed(ctx context.Context) (bool, error) {
	// Both triggers, and counted rather than existence-checked: half an
	// installation captures half the changes, and the half it misses is
	// whichever one somebody dropped. A trigger must also fire for ordinary
	// writes. PostgreSQL keeps disabled and replica-only triggers in pg_trigger;
	// counting their names reported capture installed while an application's
	// normal session emitted no events.
	// Scoped to the relation rather than to a bare relname: a same-named table
	// in another schema, carrying its own outbox, answered this question for a
	// source that had no trigger at all -- so a run reported itself as
	// capturing changes while every write went unrecorded (stokaro/ptah#2629).
	const query = `SELECT COUNT(*) FROM pg_trigger
		WHERE pg_trigger.tgname = ANY($1) AND pg_trigger.tgrelid = to_regclass($2)
			AND pg_trigger.tgenabled IN ('O', 'A')
			AND NOT pg_trigger.tgisinternal`
	names := o.TriggerNames()
	source := o.qualifiedSourceTable()
	var found int
	if err := o.db.QueryRowContext(ctx, query,
		triggerNameArray(names), source).Scan(&found); err != nil {
		return false, fmt.Errorf("read trigger state for %s: %w", source, err)
	}
	return found == len(names), nil
}

// triggerNameArray renders the trigger names as a PostgreSQL text array
// literal, so one query can ask about both.
func triggerNameArray(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, `"`+strings.ReplaceAll(name, `"`, `\"`)+`"`)
	}
	return "{" + strings.Join(quoted, ",") + "}"
}

// Horizon is the boundary below which every transaction has concluded.
//
// It is the current snapshot's xmin: every transaction identity below it has
// either committed and become visible, or aborted and left nothing. No row can
// appear below it afterwards, which is what makes advancing a cursor past it
// safe -- and is exactly what a sequence cannot promise.
func (o *Outbox) Horizon(ctx context.Context) (uint64, error) {
	var horizon uint64
	if err := o.db.QueryRowContext(ctx,
		`SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint`).Scan(&horizon); err != nil {
		return 0, fmt.Errorf("read the transaction horizon: %w", err)
	}
	return horizon, nil
}

// pendingPredicate selects the events a cursor still owes, below the horizon.
//
// The upper bound is not optional and is not the caller's to choose. An event
// written by a transaction that has not concluded is an event whose fate is
// unknown, and reading it would process a change that never happened.
//
// The lower bound is the pair rather than the transaction alone. Both halves of
// the pair are needed and neither is enough:
//
//   - the transaction, because a transaction still in flight has a sequence
//     already allocated. Resuming by sequence alone would step over an event
//     whose neighbours committed first, and it would never come back for it.
//   - the sequence, because a page is a LIMIT. Resuming by transaction alone
//     has to skip to the highest transaction the page held, and the events of
//     that transaction the page did not reach are then below the cursor.
//
// The second is stokaro/ptah#2628, measured at the default page size against an
// ordinary bulk update.
const pendingPredicate = `xact < $3 AND (xact > $1 OR (xact = $1 AND sequence >= $2))`

// Since reads the events a cursor still owes, up to the current horizon.
//
// Two orders appear here and they are not interchangeable. The SELECT orders by
// (xact, sequence) so that the page is a PREFIX of a total order, which is what
// lets the caller resume after the last event read without skipping one. The
// slice is then returned in SEQUENCE order, because that is the order the
// events actually happened in and the order this package's consumers document:
// a transaction can take its identity from an earlier write to some other table
// and reach this source afterwards, by which time a transaction with a later
// identity has already written and committed here, so transaction order would
// put those two the wrong way round.
//
// Sorting the page rather than the query is what keeps both properties. The
// sort is over one page, and Collapse sorts by sequence again on its own, so no
// consumer depends on this one having happened.
func (o *Outbox) Since(
	ctx context.Context, from embedcatchup.Cursor, limit int,
) ([]embedcatchup.Event, uint64, error) {
	if limit <= 0 {
		return nil, 0, fmt.Errorf("a catch-up limit of %d would read the whole outbox into memory", limit)
	}
	horizon, err := o.Horizon(ctx)
	if err != nil {
		return nil, 0, err
	}
	// #nosec G201 -- PostgreSQL takes no bind parameter for a relation name, so
	// the table has to be interpolated. What stops that being an injection is
	// quoteIdentifier, which doubles an embedded quote and is measured against
	// a live server by a fixture whose column name holds one.
	query := fmt.Sprintf(
		`SELECT sequence, xact, row_key, operation, COALESCE(source_version, ''), at
		 FROM %s WHERE %s ORDER BY xact, sequence LIMIT $4`,
		quoteIdentifier(o.TableName()), pendingPredicate)
	rows, err := o.db.QueryContext(ctx, query, from.Transaction, from.Sequence, horizon, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("read outbox for %s: %w", o.spec.Source.Table, err)
	}
	defer rows.Close()

	events, err := scanEvents(rows)
	if err != nil {
		return nil, 0, err
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read outbox for %s: %w", o.spec.Source.Table, err)
	}
	slices.SortStableFunc(events, func(left, right embedcatchup.Event) int {
		return cmp.Compare(left.Sequence, right.Sequence)
	})
	return events, horizon, nil
}

// Unprocessed counts the events between a cursor and the horizon.
func (o *Outbox) Unprocessed(ctx context.Context, from embedcatchup.Cursor) (int, error) {
	horizon, err := o.Horizon(ctx)
	if err != nil {
		return 0, err
	}
	// #nosec G201 -- PostgreSQL takes no bind parameter for a relation name, so
	// the table has to be interpolated. What stops that being an injection is
	// quoteIdentifier, which doubles an embedded quote and is measured against
	// a live server by a fixture whose column name holds one.
	query := fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE %s`,
		quoteIdentifier(o.TableName()), pendingPredicate)
	var count int
	if err := o.db.QueryRowContext(ctx, query,
		from.Transaction, from.Sequence, horizon).Scan(&count); err != nil {
		return 0, fmt.Errorf("count outbox for %s: %w", o.spec.Source.Table, err)
	}
	return count, nil
}

// Backlog counts the committed events a cursor still owes, on both sides of the
// horizon. One statement answers both counts, so they describe one moment.
//
// An event of a transaction that has not committed is invisible here and is not
// counted, because it may still vanish.
func (o *Outbox) Backlog(ctx context.Context, from embedcatchup.Cursor) (embedcatchup.Backlog, error) {
	// #nosec G201 -- PostgreSQL takes no bind parameter for a relation name.
	// quoteIdentifier doubles an embedded quote.
	query := fmt.Sprintf(`SELECT COUNT(*) FILTER (WHERE xact < horizon), COUNT(*) FILTER (WHERE xact >= horizon)
		FROM %s, (SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint AS horizon) AS boundary
		WHERE xact > $1 OR (xact = $1 AND sequence >= $2)`, quoteIdentifier(o.TableName()))
	var backlog embedcatchup.Backlog
	if err := o.db.QueryRowContext(ctx, query,
		from.Transaction, from.Sequence).Scan(&backlog.Settled, &backlog.Held); err != nil {
		return embedcatchup.Backlog{}, fmt.Errorf("count the changes of %s that wait: %w", o.spec.Source.Table, err)
	}
	return backlog, nil
}

// qualifiedSourceTable renders the source table with its schema when it has one.
func (o *Outbox) qualifiedSourceTable() string {
	return qualify(o.spec.Source.Schema, o.spec.Source.Table)
}

// scanEvents reads the result set.
func scanEvents(rows *sql.Rows) ([]embedcatchup.Event, error) {
	var events []embedcatchup.Event
	for rows.Next() {
		var event embedcatchup.Event
		var encodedKey, operation string
		if err := rows.Scan(&event.Sequence, &event.Transaction, &encodedKey,
			&operation, &event.Version, &event.At); err != nil {
			return nil, fmt.Errorf("read outbox event: %w", err)
		}
		if err := json.Unmarshal([]byte(encodedKey), &event.Key); err != nil {
			return nil, fmt.Errorf("decode outbox key %q: %w", encodedKey, err)
		}
		event.Operation = embedcatchup.Operation(operation)
		event.At = event.At.UTC()
		events = append(events, event)
	}
	return events, nil
}

// sanitizeIdentifier folds a source table name into something a generated
// object name can hold.
//
// Non-alphanumerics become underscores, which can collide -- two different
// table names can fold onto one. What separates them is the digest TableName
// appends, which is taken over the ORIGINAL schema and table rather than over
// this folded form.
func sanitizeIdentifier(name string) string {
	var b strings.Builder
	for _, symbol := range strings.ToLower(name) {
		switch {
		case symbol >= 'a' && symbol <= 'z', symbol >= '0' && symbol <= '9', symbol == '_':
			b.WriteRune(symbol)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
