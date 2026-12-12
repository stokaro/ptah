package dbexprprobe

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/internal/probetext"
)

// CheckProbeColumn is one column the probe table needs so a declared CHECK can
// be parsed against it.
type CheckProbeColumn struct {
	// Name is the column's name, quoted by the resolver.
	Name string
	// Type is the column's type as the catalog spells it, which is what makes
	// the rewrite faithful: `price >= 0` normalizes to `(0)::numeric` over
	// numeric and to `(0)` over integer.
	Type string
}

// CheckExpressionProbe is one declared CHECK whose expression needs the target
// server's own spelling before it can be compared with what the catalog holds.
type CheckExpressionProbe struct {
	// Key identifies the constraint to the caller. It is returned unchanged as
	// the map key and is never sent to the server.
	Key string
	// Table is the bare name of the table the constraint is on, as the server stores
	// it. The probe table takes that name, so a declaration naming its own
	// table resolves; see [newProbeRelation]. Empty keeps a numbered name.
	Table string
	// Schema is the schema that holds Table, as the server stores it. The
	// PostgreSQL probe takes it out where the expression writes it in front of
	// Table and a column; see [ownSchemaStripped]. Empty strips nothing.
	Schema string
	// Columns are the columns of the table the constraint belongs to, taken
	// from the LIVE read rather than from the declaration: the expression has
	// to parse against the table it will be added to.
	Columns []CheckProbeColumn
	// Expression is the declared CHECK, without the CHECK keyword and without
	// its enclosing parentheses.
	Expression string
	// Object names the constraint in a warning, such as `CHECK ck_price on
	// items`. It is never sent to the server.
	Object string
}

// ResolveCheckExpressions asks the connected server to normalize each declared
// table CHECK, so a comparison holds the same spelling on both sides.
//
// PostgreSQL stores a parsed CHECK, not its text, and prints it back from the
// parse tree. Every read-back therefore differs from the declaration that
// produced it: parentheses appear, literals gain casts, `IN` becomes
// `= ANY (ARRAY[...])` and `BETWEEN` becomes a pair of comparisons. A textual
// normalizer folds some of those and cannot fold the rest, so a schema Ptah had
// just applied planned `DROP CONSTRAINT` and `ADD CONSTRAINT` for a check
// nobody had changed -- on every run, and reported as destructive
// (stokaro/ptah#2044).
//
// The declaration is put through the same rewrite the catalog form already went
// through: a TEMPORARY table carrying the live table's columns and the declared
// constraint is created, its stored expression is read back, and the
// transaction is rolled back.
//
// The probe table is temporary and the target table is never touched. An
// `ALTER TABLE ... ADD CONSTRAINT ... NOT VALID` on the real table would parse
// the expression against the right columns with no rendering at all, and it
// would take an ACCESS EXCLUSIVE lock on a user's table to answer a question
// asked by `schema diff`. A comparison does not get to lock the thing it is
// comparing.
//
// A probe the server refuses -- an expression that does not parse, a column the
// live table does not have -- is returned with Resolved false rather than
// omitted, because an absent key and an unresolvable one are different facts
// and only one of them is a constraint the caller may compare. A probe refused
// for lack of privilege, SQLSTATE 42501, as for a role without TEMPORARY on
// the database or without USAGE on a schema the CHECK names, is unresolved
// too, and the run warns that the CHECK is compared as written.
//
// Dialects other than the ones below return nil: this rewrite is theirs, and
// the engines that store the text they were given need no normalization at
// all. A connection pinned to a session with a transaction open also returns
// nil, for the reason the package documentation gives: the rollback the probe
// needs would discard the session owner's work, so nothing is asked and the
// check stays uncompared.
func ResolveCheckExpressions(
	ctx context.Context,
	conn Session,
	probes []CheckExpressionProbe,
) (map[string]config.CheckExpression, error) {
	if conn == nil {
		return nil, fmt.Errorf("resolve check expressions: database connection is nil")
	}
	if len(probes) == 0 {
		return nil, nil
	}
	one, supported := checkProbeFor(conn.Info().Dialect)
	if !supported {
		return nil, nil
	}
	return resolveProbes(ctx, conn, conn.Info().Dialect, "resolve check expressions", probes,
		func(probe CheckExpressionProbe) (string, string) { return probe.Key, probe.Object },
		one)
}

// checkProbeFor picks the probe an engine needs, or reports that this engine
// stores the text it was given and needs none.
//
// Two engines rewrite a CHECK before storing it, and each prints its rewrite
// its own way. Measured for `price >= 0` on a numeric column:
//
//	PostgreSQL 17.11      (price >= (0)::numeric)
//	SQL Server 2025       ([price]>=(0))
//
// MySQL 8.4.11 and MariaDB 11.4.12 converged on every CHECK shape in the sweep
// that found this, so they are deliberately absent rather than unmeasured.
func checkProbeFor(dialect string) (probeFunc[CheckExpressionProbe, config.CheckExpression], bool) {
	switch expressionProbes(dialect) {
	case "pg-catalog":
		return resolveOnePostgresCheckExpression, true
	case "sys-catalog":
		return resolveOneSQLServerCheckExpression, true
	default:
		return nil, false
	}
}

// resolveOnePostgresCheckExpression creates one probe table and reads its
// stored expression back.
//
// Each probe runs inside its own savepoint, for the reason
// [resolveOneDomainExpression] gives: a declaration the server refuses aborts
// the transaction, and without the savepoint the first unparseable expression
// would take every later probe with it.
func resolveOnePostgresCheckExpression(
	ctx context.Context,
	tx *sql.Tx,
	dialect string,
	index int,
	probe CheckExpressionProbe,
) (config.CheckExpression, error) {
	expression := strings.TrimSpace(probe.Expression)
	if expression == "" || len(probe.Columns) == 0 {
		return config.CheckExpression{}, nil
	}
	written := ownSchemaStripped(expression, probe.Schema, probe.Table)
	if err := probetext.Fragment(dialect, written); err != nil {
		return config.CheckExpression{}, err
	}

	relation := newProbeRelation(probe.Table, "ptah_check_probe", index)
	if on := temporaryTablesOn(dialect); on != "" {
		relation.setup = slices.Insert(relation.setup, 0, on)
	}
	statements := relation.statements(fmt.Sprintf(
		"CREATE TEMPORARY TABLE %s (%s, CONSTRAINT ptah_check_probe_ck CHECK (%s\n))",
		relation.name, checkProbeColumnList(probe.Columns), written))

	const savepoint = "ptah_check_probe"
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return config.CheckExpression{}, fmt.Errorf("resolve check expressions: savepoint: %w", err)
	}
	for _, statement := range statements {
		if err := probetext.Exec(ctx, tx, statement); err != nil {
			if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
				return config.CheckExpression{}, fmt.Errorf(
					"resolve check expressions: roll back to savepoint after %q: %w",
					strings.TrimSpace(probe.Key), rollbackErr)
			}
			// The declaration is the caller's, and refusing it here would fail a
			// comparison over a constraint the server will refuse later anyway,
			// with a worse message. Unresolved is the honest answer, with a
			// warning where the server read more than one statement or the
			// role lacks a privilege a probe statement needs.
			return config.CheckExpression{}, warnedRefusal(err)
		}
	}

	// pg_get_expr is what the reader asks of a live constraint, so both sides
	// of the comparison are printed by the same function.
	const query = `
		SELECT COALESCE(pg_get_expr(c.conbin, c.conrelid), '')
		FROM pg_constraint c
		WHERE c.conrelid = $1::regclass AND c.contype = 'c'`

	var stored string
	if err := tx.QueryRowContext(ctx, query, relation.regclass).Scan(&stored); err != nil {
		return config.CheckExpression{}, fmt.Errorf(
			"resolve check expressions: read back %q: %w", strings.TrimSpace(probe.Key), err)
	}

	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); err != nil {
		return config.CheckExpression{}, fmt.Errorf("resolve check expressions: release probe: %w", err)
	}
	return config.CheckExpression{Expression: strings.TrimSpace(stored), Resolved: true}, nil
}

// temporaryTablesOn is the statement that makes temporary tables available
// for the rest of the transaction on dialect's server, or "" where they need
// no setting
// ([ptah.run/core/platform/descriptor.Comparison.TemporaryTablesSetting]).
// Without it CockroachDB v26.4.1 refuses the probe table with XCEXF, and the
// CHECK is compared as written: it stores `code <> 'C:x'` as
// `(code != 'C:x'::text)`, so the plan drops the CHECK and adds it again on
// every run. set_config's third argument keeps the setting to the
// transaction, and the probe's rollback to its savepoint turns it off again.
func temporaryTablesOn(dialect string) string {
	described, _ := platform.Lookup(dialect)
	setting := described.Comparison.TemporaryTablesSetting
	if setting == "" {
		return ""
	}
	return "SELECT set_config('" + setting + "', 'on', true)"
}

// checkProbeColumnList renders the probe table's columns.
//
// The names are quoted and the types are not: a type is a type expression --
// `numeric(10,2)`, `character varying(80)`, `text[]` -- and quoting one would
// make it an identifier the server has never heard of.
func checkProbeColumnList(columns []CheckProbeColumn) string {
	rendered := make([]string, 0, len(columns))
	for _, column := range columns {
		rendered = append(rendered, fmt.Sprintf(`%s %s`, quoteCheckProbeIdentifier(column.Name), column.Type))
	}
	return strings.Join(rendered, ", ")
}

// quoteCheckProbeIdentifier quotes a column name for the probe table, doubling
// any quote inside it.
func quoteCheckProbeIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// resolveOneSQLServerCheckExpression is [resolveOnePostgresCheckExpression] for
// the other engine that rewrites a CHECK.
//
// SQL Server prints its own rewrite: measured on 2025 (RTM-CU8), a declared
// `price >= 0` on a decimal column is stored as `([price]>=(0))` -- brackets
// around the identifier, parentheses around the literal, and the spaces gone.
// A comparison of the two texts planned a DROP and an ADD on every run, at
// severity destructive (stokaro/ptah#2054).
//
// The probe differs from the PostgreSQL one in three mechanical ways and in
// nothing else: a temporary table is `#name` rather than `pg_temp.name`, its
// constraints live in `tempdb.sys.check_constraints`, keyed by the object id
// of `tempdb..#name`, and the CHECK is left for the server to name. The server
// gives each session's `#name` a name of its own, but a constraint keeps the
// name it is written with, in tempdb, which every database on the server
// shares. Measured on SQL Server 2025: while one session's transaction holds
// a temporary table with CONSTRAINT ck CHECK (n > 0), another session, in
// another database, waits on the same CREATE TABLE until the first ends, and
// two Ptah runs comparing two databases at once waited on each other or were
// chosen as deadlock victims (stokaro/ptah#7392).
//
// The read back takes no shared locks, WITH (NOLOCK), for the same reason:
// it scans tempdb's catalog, and a lock-taking scan waits on the rows of every
// temporary table another session has created and not yet committed, and is
// chosen as a deadlock victim when that session reads too. The row it reads
// is its own table's, which its own transaction created, so no other
// session's uncommitted row can answer it.
func resolveOneSQLServerCheckExpression(
	ctx context.Context,
	tx *sql.Tx,
	dialect string,
	index int,
	probe CheckExpressionProbe,
) (config.CheckExpression, error) {
	expression := strings.TrimSpace(probe.Expression)
	if expression == "" || len(probe.Columns) == 0 {
		return config.CheckExpression{}, nil
	}
	if err := probetext.Fragment(dialect, expression); err != nil {
		return config.CheckExpression{}, err
	}

	name := fmt.Sprintf("#ptah_check_probe_%d", index)
	statements := []string{
		fmt.Sprintf("CREATE TABLE %s (%s, CHECK (%s\n))",
			name, sqlServerProbeColumnList(probe.Columns), expression),
	}

	const query = `
		SELECT COALESCE(MAX(c.definition), '')
		FROM tempdb.sys.check_constraints c WITH (NOLOCK)
		WHERE c.parent_object_id = OBJECT_ID(@p1)`

	var stored string
	ok, err := runProbe(ctx, tx, "resolve check expressions", probe.Key, "ptah_check_probe", sqlServerSavepoints,
		statements, func(ctx context.Context, tx *sql.Tx) error {
			return tx.QueryRowContext(ctx, query, "tempdb.."+name).Scan(&stored)
		})
	if err != nil || !ok {
		return config.CheckExpression{}, err
	}
	return config.CheckExpression{Expression: strings.TrimSpace(stored), Resolved: true}, nil
}

// sqlServerProbeColumnList renders the probe table's columns with SQL Server's
// own quoting.
func sqlServerProbeColumnList(columns []CheckProbeColumn) string {
	rendered := make([]string, 0, len(columns))
	for _, column := range columns {
		rendered = append(rendered, fmt.Sprintf("%s %s",
			quoteSQLServerProbeIdentifier(column.Name), column.Type))
	}
	return strings.Join(rendered, ", ")
}

// quoteSQLServerProbeIdentifier brackets a column name, doubling any bracket
// inside it.
func quoteSQLServerProbeIdentifier(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}
