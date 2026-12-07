package sqlschema

import (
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
// does a name in the schema the server keeps temporary objects in
// ([descriptor.Dialect.TemporarySchema]). Each is refused with
// [parser.TemporaryRefusal], the one refusal of a temporary object.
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
		return temporaryNameRefusal(dialect, "CREATE TABLE "+node.Name, node.Name, "table")
	case *ast.CreateViewNode:
		return temporaryNameRefusal(dialect, "CREATE VIEW "+node.Name, node.Name, "view")
	case *ast.CreateSequenceNode:
		name := node.Name
		if node.Schema != "" {
			name = node.Schema + "." + node.Name
		}
		return temporaryNameRefusal(dialect, "CREATE SEQUENCE "+name, name, "sequence")
	case *ast.IndexNode:
		return temporaryNameRefusal(dialect, fmt.Sprintf("CREATE INDEX %s ON %s", node.Name, node.Table), node.Table, "index")
	case *ast.CreateTriggerNode:
		if word, temporary := notes.TemporaryTrigger(node); temporary {
			return parser.TemporaryRefusal("CREATE "+word+" TRIGGER", "trigger")
		}
		return temporaryNameRefusal(dialect, fmt.Sprintf("CREATE TRIGGER %s ON %s", node.Name, node.Table), node.Table, "trigger")
	}
	return nil
}

// temporaryNameRefusal is the refusal of statement, which creates an object of
// kind in the schema of name, when that schema is the one dialect's server
// keeps temporary objects in, and nil otherwise. The schema compares as the
// server compares table names: SQLite takes temp, TEMP, "temp" and [TEMP]
// alike, and PostgreSQL folds an unquoted PG_TEMP to pg_temp and keeps a
// quoted "PG_TEMP" apart.
func temporaryNameRefusal(dialect, statement, name, kind string) error {
	temporary := factsOf(dialect).temporarySchema
	if temporary == "" {
		return nil
	}
	parts := splitSQLIdentifier(strings.TrimSpace(name))
	if len(parts) < 2 {
		return nil
	}
	schema := strings.TrimSpace(parts[len(parts)-2])
	key := identifier.ForDialect(dialect).TableIdentityKey
	if key(foldedIdentifierPart(dialect, schema)) != key(temporary) {
		return nil
	}
	return parser.TemporaryRefusal(fmt.Sprintf("%s, in the temporary schema %s", statement, schema), kind)
}
