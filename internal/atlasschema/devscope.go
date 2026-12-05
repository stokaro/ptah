package atlasschema

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/databasedefaults"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlreach"
)

// DevScopeError reports that a statement about to be rehearsed on the dev
// database names a schema the dev database does not own, on a dialect where a
// schema *is* a database. Executing it would modify that other database no
// matter which connection issues it, so the rehearsal is refused instead.
type DevScopeError struct {
	// StatementIndex is the 1-based position of the offending statement.
	StatementIndex int
	// Schema is the schema name the statement carries.
	Schema string
	// DevSchema is the database the dev connection is bound to.
	DevSchema string
	// Dialect is the normalized dialect whose schema names a database.
	Dialect string
}

func (e *DevScopeError) Error() string {
	return fmt.Sprintf(
		"dev database simulation refused: statement %d names schema %q, but the dev database is %q. "+
			"On %s a schema is a database, so that statement would modify %q no matter which connection "+
			"issues it, and a simulation must not touch anything but the dev database",
		e.StatementIndex, e.Schema, e.DevSchema, e.Dialect, e.Schema)
}

// IsDevScopeEscape reports whether err wraps a dev database scope refusal.
func IsDevScopeEscape(err error) bool {
	var target *DevScopeError
	return errors.As(err, &target)
}

// schemaScopeNamesDatabase reports whether a connection's schema scope names a
// whole database rather than a namespace inside the connected one: whether the
// dialect's descriptor states SchemaIsDatabase.
//
// This is the difference that makes stokaro/ptah#1240 a MySQL defect. Measured
// on 2026-08-07 against a live MySQL 9.7 and a live PostgreSQL 17, one apply
// each from a freshly created target/dev pair:
//
//   - MySQL: the plan reads CREATE TABLE `target`.`users`; rehearsing it on the
//     dev connection created `users` in the TARGET database and left the dev
//     database empty.
//   - PostgreSQL: the plan reads CREATE TABLE "public"."users"; rehearsing it on
//     the dev connection created `public.users` in the DEV database. The same
//     qualified-plan-against-dev shape is present, and it is contained, because
//     a PostgreSQL schema cannot name anything outside the connected database.
func schemaScopeNamesDatabase(dialect string) bool {
	return described(dialect).SchemaIsDatabase
}

// rescopeStatementsForDevDatabase rewrites an apply plan so it rehearses inside
// the dev database, and refuses it when that cannot be guaranteed.
//
// On dialects where a schema is a namespace inside the connected database the
// statements are returned untouched: the connection already contains them.
// Where a schema is a database, every schema name the statements carry is the
// target's, and executing them unchanged would modify the target. Each such
// name is rewritten to the dev database's own name, and any name that is left
// naming neither the dev database (a cross-database reference, or a spelling
// this rewrite does not recognize) refuses the rehearsal rather than running it
// somewhere unknown.
func rescopeStatementsForDevDatabase(statements []string, dialect, targetSchema, devSchema string) ([]string, error) {
	if !schemaScopeNamesDatabase(dialect) {
		return statements, nil
	}
	dev := strings.TrimSpace(devSchema)
	if dev == "" {
		return nil, errors.New(
			"--dev-url must name a database: the apply plan carries the target's schema name, and on this dialect a " +
				"schema is a database, so rehearsing the plan needs the dev database's own name to put in its place")
	}
	target := strings.TrimSpace(targetSchema)
	rescoped := make([]string, len(statements))
	for i, statement := range statements {
		rewritten := sqlqualifier.Rewrite(statement, dialect, target, dev)
		if err := checkStatementScopedToDev(rewritten, i+1, dialect, dev); err != nil {
			return nil, err
		}
		rescoped[i] = rewritten
	}
	return rescoped, nil
}

// withoutTargetDefaults is statements without each one that changes only the
// default character set or collation of target, the database a plan for one
// database is for ([databasedefaults.Of]).
//
// The rehearsal does not run such a statement. Its only effect is the default
// a table created later takes where it names no character set, and the dev
// database the plan runs on keeps defaults of its own, which are not the
// target's whether or not the statement runs. Run there, it changes the
// defaults of a dev database the operator named past the run, which no reset
// returns, or, unscoped, of the target itself: the statement names the
// database by its bare name, which re-scoping does not rewrite, and the
// replay guard refuses every ALTER DATABASE for that reason. Without the
// exclusion a declared database character set cannot be applied with a
// --dev-url at all.
func withoutTargetDefaults(statements []string, dialect, target string) []string {
	kept := make([]string, 0, len(statements))
	for _, statement := range statements {
		if databasedefaults.Of(statement, dialect, target) {
			continue
		}
		kept = append(kept, statement)
	}
	return kept
}

// scopeMaterializationToDev keeps the creation of a document on the dev
// database inside it.
//
// Where a schema is a database, a document that names its tables with a
// database -- an HCL document has to, a SQL file may -- renders statements
// that create them in that database, whichever connection runs them. Run as
// written on a dev database of the same server, the materialization of a
// document naming `app` wrote its tables into the target database `app`:
// measured on MySQL 8.4 and MariaDB 11.4, `schema diff --from <file> --to
// mysql://…/app --dev-url mysql://…/appdev` left `app`.`t9` in the target.
//
// A document that names one database is created in the dev database instead,
// that name rewritten to the dev database's own, which is how the pinned
// community binary v1.3.0 creates a one-schema HCL document there. A document
// naming two databases, or a statement that reaches any other, is refused
// before anything runs: there is no one database to put it in. That binary
// runs a SQL file as written and writes into the database it names; that is
// the defect this refusal exists for, and it is not copied.
//
// A whole dev server takes the document database by database, as written, and
// a dialect whose schema is a namespace inside the connected database already
// contains every statement, so both are returned untouched.
func scopeMaterializationToDev(statements []string, info catalog.ServerInfo) ([]string, error) {
	if info.WholeServer || !schemaScopeNamesDatabase(info.Dialect) {
		return statements, nil
	}
	return rescopeStatementsForDevDatabase(statements, info.Dialect, soleSchemaName(statements, info.Dialect), info.Schema)
}

// soleSchemaName returns the one schema the statements name, and "" when they
// name none or more than one.
func soleSchemaName(statements []string, dialect string) string {
	sole := ""
	for _, statement := range statements {
		tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
		for _, position := range sqlqualifier.Positions(tokens) {
			name := sqlqualifier.Name(tokens[position])
			switch {
			case sole == "":
				sole = name
			case name != sole:
				return ""
			}
		}
	}
	return sole
}

// checkStatementScopedToDev refuses a statement that still names a schema other
// than the dev database's own. It scans under both string-escape
// interpretations, like [CheckPlanStatementsSandboxable], so a statement whose
// tokenization depends on the escape mode cannot hide a name under the one that
// was not checked.
func checkStatementScopedToDev(statement string, index int, dialect, devSchema string) error {
	for _, backslashEscapes := range []bool{false, true} {
		tokens := sqlreach.SignificantTokens(statement, backslashEscapes, dialect)
		for _, position := range sqlqualifier.Positions(tokens) {
			name := sqlqualifier.Name(tokens[position])
			if name == devSchema || (readsCatalog(dialect, tokens) && isCatalogSchema(name)) {
				continue
			}
			return &DevScopeError{
				StatementIndex: index,
				Schema:         name,
				DevSchema:      devSchema,
				Dialect:        platform.NormalizeDialect(dialect),
			}
		}
	}
	return nil
}

// readsCatalog reports whether a statement may name a server's own catalog
// without leaving the dev database: the dialect's descriptor declares table
// rebuilds, whose plan reads the catalog before it drops a table, and every
// statement in the text is a SELECT.
//
// A SELECT changes no database. The plan hands one statement to each entry, but
// the check looks at every statement of the text, so a SELECT followed by a
// DROP TABLE after a semicolon does not pass on its first token.
func readsCatalog(dialect string, tokens []lexer.Token) bool {
	described, ok := platform.Lookup(dialect)
	if !ok || !described.TableRebuild {
		return false
	}
	start := 0
	for i := 0; i <= len(tokens); i++ {
		if i < len(tokens) && tokens[i].Type != lexer.TokenSemicolon {
			continue
		}
		if i > start && !sqlreach.IsKeyword(tokens[start], "SELECT") {
			return false
		}
		start = i + 1
	}
	return len(tokens) > 0
}

// isCatalogSchema reports whether a schema name is a server's own catalog, which
// a SELECT reads on the dev connection as it would on the target's. A table
// rebuild asks the catalog, system.tables on ClickHouse, whether a view reads
// the table before it drops it.
func isCatalogSchema(name string) bool {
	return strings.EqualFold(name, "system") || strings.EqualFold(name, "information_schema")
}

// RebindDatabase is state, a schema read through source, with the grants a
// one-database read records in source's database moved to destination's,
// where a schema is a database and the two connections select databases of
// different names. A dev database rehearses a target's schema with it, and the
// drift check compares a shadow database's replay with the target with it.
//
// A one-database read names a table, a view, a routine and a sequence of its
// database without a schema, and a view body reads that database's relations
// unqualified, so these objects are the same objects whichever database the
// read selected. A grant is not: it names its object by the database and the
// object, so `GRANT SELECT ON t` replayed in `app_shadow` reads as a grant on
// `app_shadow`.`t`, and it is the target's grant on `app`.`t`. A grant on the
// whole database names that database as its object, so `GRANT SELECT ON *`
// replayed there reads as a grant on `app_shadow`.*, and it is the target's
// grant on `app`.*. Left unqualified, a ClickHouse table grant is refused,
// since a ClickHouse grant always names its database, and a MySQL one is
// reported under another name than the target's own grants. A name compares
// exactly: on a server that keeps the case of a database name, `APP_SHADOW` is
// another database than `app_shadow`. state is not modified.
func RebindDatabase(state *catalog.Database, source, destination catalog.ServerInfo) *catalog.Database {
	from, to := source.Schema, destination.Schema
	if state == nil || !schemaScopeNamesDatabase(destination.Dialect) || from == "" || to == "" || from == to {
		return state
	}
	moved := *state
	moved.Grants = slices.Clone(state.Grants)
	for i := range moved.Grants {
		grant := &moved.Grants[i]
		switch {
		case strings.EqualFold(grant.ObjectType, "SCHEMA"):
			if grant.ObjectName == from {
				grant.ObjectName = to
			}
		case grant.Schema == from:
			grant.Schema = to
		}
	}
	return &moved
}
