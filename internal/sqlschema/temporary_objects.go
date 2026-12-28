package sqlschema

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/parser"
)

// temporaryNotes is what a parse found about the temporary objects of the AST
// it returned: the triggers CREATE TEMP TRIGGER created, and where each
// statement begins.
type temporaryNotes interface {
	TemporaryTrigger(trigger *ast.CreateTriggerNode) (string, bool)
	StatementStart(node ast.Node) (int, bool)
}

// refuseTemporaryObjects refuses the first of statements that creates an object
// the server of dialect makes temporary, at the statement's start; see
// [temporaryObjectRefusal]. It runs before any statement is followed, so the
// refusal names the temporary object rather than what a later statement does
// to the object of its name the schema holds.
func refuseTemporaryObjects(statements *ast.StatementList, notes temporaryNotes, dialect string) error {
	for _, statement := range statements.Statements {
		refusal := temporaryObjectRefusal(statement, notes, dialect)
		if refusal == nil {
			continue
		}
		if start, found := notes.StatementStart(statement); found {
			return &positionedRefusal{start: start, err: refusal}
		}
		return refusal
	}
	return nil
}

// temporaryObjectRefusal is the refusal of statement when it creates an object
// the server of dialect makes temporary, and nil otherwise. TEMP or TEMPORARY
// after CREATE makes an object temporary, and the parser refuses it for a table
// or a view and notes it for a trigger ([parser.Parser.TemporaryTrigger]). So
// does a name in a schema the server keeps temporary objects in
// ([temporarySchemaRefusal]), and a table name the server makes temporary
// ([temporaryTableRefusal]). Each is refused
// with [parser.TemporaryRefusal], the one refusal of a temporary object.
//
// Measured on sqlite3 3.54.0: `CREATE TABLE temp.t`, `CREATE VIEW temp.v` and
// `CREATE TEMP TRIGGER g AFTER INSERT ON t` each leave sqlite_schema without
// the object and put it in sqlite_temp_schema, and `CREATE TRIGGER temp.g
// AFTER INSERT ON t` puts a temporary trigger on the table t of the schema.
// The parser reads a trigger's schema as its table's, so that trigger arrives
// on temp.t. PostgreSQL 18.7 creates a table, a view and a sequence in pg_temp
// as temporary objects, and an index on such a table as a temporary index.
// Without the refusal each is read as an object of the schema, a plan creates
// it where the session keeps it, and the database never holds the object the
// file declares.
func temporaryObjectRefusal(statement ast.Node, notes temporaryNotes, dialect string) error {
	switch node := statement.(type) {
	case *ast.CreateTableNode:
		statement := "CREATE TABLE " + node.Name
		return cmp.Or(temporaryDatabaseRefusal(dialect, statement, node.Name, "table"),
			temporarySchemaRefusal(dialect, statement, node.Name, "table"), temporaryTableRefusal(dialect, statement, node.Name, "table"))
	case *ast.CreateViewNode:
		statement := "CREATE VIEW " + node.Name
		return cmp.Or(temporaryDatabaseRefusal(dialect, statement, node.Name, "view"), temporarySchemaRefusal(dialect, statement, node.Name, "view"))
	case *ast.CreateFunctionNode:
		return temporarySchemaRefusal(dialect, "CREATE FUNCTION "+node.Name, node.Name, "function")
	case *ast.RoutineNode:
		kind := string(node.Kind)
		return temporarySchemaRefusal(dialect, "CREATE "+strings.ToUpper(kind)+" "+node.Name, node.Name, strings.ToLower(kind))
	case *ast.CreateMaterializedViewNode:
		return temporarySchemaRefusal(dialect, "CREATE MATERIALIZED VIEW "+node.Name, node.Name, "materialized view")
	case *ast.EnumNode:
		return temporarySchemaRefusal(dialect, "CREATE TYPE "+node.Name, node.Name, "type")
	case *ast.CreateTypeNode:
		return temporarySchemaRefusal(dialect, "CREATE TYPE "+node.Name, node.Name, "type")
	case *ast.CreateSequenceNode:
		name := node.Name
		if node.Schema != "" {
			name = node.Schema + "." + node.Name
		}
		statement := "CREATE SEQUENCE " + name
		return cmp.Or(temporaryDatabaseRefusal(dialect, statement, name, "sequence"), temporarySchemaRefusal(dialect, statement, name, "sequence"))
	case *ast.IndexNode:
		statement := fmt.Sprintf("CREATE INDEX %s ON %s", node.Name, node.Table)
		return cmp.Or(temporaryDatabaseRefusal(dialect, statement, node.Table, "index"),
			temporarySchemaRefusal(dialect, statement, node.Table, "index"), temporaryTableRefusal(dialect, statement, node.Table, "index"))
	case *ast.CreateTriggerNode:
		if word, temporary := notes.TemporaryTrigger(node); temporary {
			return parser.TemporaryRefusal("CREATE "+word+" TRIGGER", "trigger")
		}
		statement := fmt.Sprintf("CREATE TRIGGER %s ON %s", node.Name, node.Table)
		return cmp.Or(temporaryDatabaseRefusal(dialect, statement, node.Table, "trigger"),
			temporarySchemaRefusal(dialect, statement, node.Table, "trigger"), temporaryTableRefusal(dialect, statement, node.Table, "trigger"))
	}
	return nil
}

// temporarySchemaRefusal is the refusal of statement, which creates an
// object of kind in the schema of name, when that schema is one dialect's
// server keeps temporary objects in, and nil otherwise.
//
// A schema is temporary when it is the descriptor's TemporarySchema or begins
// with its TemporarySchemaPrefix, compared as the server compares table names:
// SQLite takes temp, TEMP, "temp" and [TEMP] alike, and PostgreSQL folds an
// unquoted PG_TEMP to pg_temp and keeps a quoted "PG_TEMP" apart. Measured on
// PostgreSQL 18.7: a table, a view, a sequence or an index created in the
// session's own pg_temp_9 is temporary, as in pg_temp, and one created in
// pg_temp_8 or PG_TEMP_8, which no session of the server holds, answers
// "cannot create relations in temporary schemas of other sessions"; a quoted
// "PG_TEMP_8" is an ordinary name. YugabyteDB 2026.1.2 names a session's
// schema pg_temp_<uuid>_2 and CockroachDB v26.4.2 pg_temp_<session>_1, and
// each makes a table, a view, a sequence and an index in pg_temp temporary,
// CockroachDB only with experimental_enable_temp_tables on. Without the
// refusal, `ptah schema apply` of `CREATE TABLE pg_temp.t` reports success on
// YugabyteDB, and on CockroachDB with the setting in the URL, and every apply
// creates the table again in its own session.
//
// On an engine whose schema is a database, the refusal names the database.
// Measured on ClickHouse 26.11.9.22: a table created in
// _temporary_and_external_tables is missing from system.tables, every read
// and write of it answers code 291, and a restart removes it. Without the
// refusal `ptah schema apply` reports it created, and the next apply plans
// the CREATE again and fails with code 57.
func temporarySchemaRefusal(dialect, statement, name, kind string) error {
	facts := factsOf(dialect)
	parts := splitSQLIdentifier(strings.TrimSpace(name))
	if len(parts) < 2 {
		return nil
	}
	schema := strings.TrimSpace(parts[len(parts)-2])
	key := identifier.ForDialect(dialect).TableIdentityKey
	stored := key(foldedIdentifierPart(dialect, schema))
	named := facts.temporarySchema != "" && stored == key(facts.temporarySchema)
	prefixed := facts.temporarySchemaPrefix != "" && strings.HasPrefix(stored, key(facts.temporarySchemaPrefix))
	if !named && !prefixed {
		return nil
	}
	namespace := "schema"
	if facts.databaseIsSchema {
		namespace = "database"
	}
	return parser.TemporaryRefusal(fmt.Sprintf("%s, in the temporary %s %s", statement, namespace, schema), kind)
}

// temporaryDatabaseRefusal is the refusal of statement, which creates an
// object of kind named name, or on the table name, when the name's database
// part is the descriptor's TemporaryDatabase, and nil otherwise. The parser
// keeps a database part only when it names that database; see
// parser.Parser.databaseQualified.
//
// Measured on SQL Server 2025: CREATE TABLE tempdb.dbo.t4 and tempdb..t3, run
// from another database, create the table in tempdb, which the server creates
// again, empty, each time it starts. Without the refusal tempdb.dbo.t4 is read
// as a table of the file's database in a schema named tempdb.dbo.
func temporaryDatabaseRefusal(dialect, statement, name, kind string) error {
	temporary := factsOf(dialect).temporaryDatabase
	parts := splitSQLIdentifier(strings.TrimSpace(name))
	if temporary == "" || len(parts) < 3 {
		return nil
	}
	database := strings.TrimSpace(parts[len(parts)-3])
	if !strings.EqualFold(foldedIdentifierPart(dialect, database), temporary) {
		return nil
	}
	return parser.TemporaryRefusal(fmt.Sprintf("%s, in the temporary database %s", statement, database), kind)
}

// temporaryTableRefusal is the refusal of statement, which creates an object
// of kind on or as the table table, when the table's own name begins with the
// descriptor's TemporaryTablePrefix, and nil otherwise.
//
// Measured on SQL Server 2025: CREATE TABLE #t, dbo.#t2, [#q] and ##g each
// create the table in tempdb, and an index on #t is the temporary table's.
// `ptah schema apply` of `CREATE TABLE #t` reported success on every run, and
// the database never held the table. The server refuses a view or a sequence
// of such a name itself, with Msg 4103 and Msg 11714, so only a table's name
// is read for the prefix.
func temporaryTableRefusal(dialect, statement, table, kind string) error {
	prefix := factsOf(dialect).temporaryTablePrefix
	parts := splitSQLIdentifier(strings.TrimSpace(table))
	if prefix == "" || len(parts) == 0 {
		return nil
	}
	if !strings.HasPrefix(foldedIdentifierPart(dialect, strings.TrimSpace(parts[len(parts)-1])), prefix) {
		return nil
	}
	return parser.TemporaryRefusal(statement, kind)
}
