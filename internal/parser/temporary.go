package parser

import (
	"fmt"

	"ptah.run/core/ast"
)

// TemporaryObjectError is the refusal of a statement that creates an object the
// server makes temporary. Such an object belongs to the session that creates
// it, and the server keeps it apart from the schema: measured on sqlite3
// 3.54.0, `CREATE TEMP TABLE t (a INTEGER)` leaves sqlite_schema empty and puts
// t in sqlite_temp_schema, and after `CREATE TABLE t (a INTEGER); CREATE TEMP
// TABLE t (b INTEGER)`, `CREATE INDEX i ON t (b)` indexes the temporary t. A
// read that left the object out would put such an index on the other t, so the
// statement has no reading that keeps the rest of the file right. PostgreSQL
// 18.7 puts a temporary table in a pg_temp_N schema as LOCAL TEMPORARY, and
// MySQL 26.10 lists none in information_schema.tables.
//
// It is the one refusal of a temporary object, whichever word makes the
// object temporary: TEMP or TEMPORARY after CREATE, which this parser refuses
// for a table or a view, or the schema the server keeps temporary objects in,
// which the schema read refuses. A linter reads it as a statement this parser
// does not read rather than as a mistake, since a server runs it.
type TemporaryObjectError struct {
	// Statement is the statement as the refusal names it, such as `CREATE
	// TEMP TABLE`.
	Statement string
	// Kind is the kind of object the statement creates, such as `table`.
	Kind string
}

// Error names the statement and says why a schema file cannot hold it.
func (e *TemporaryObjectError) Error() string {
	return fmt.Sprintf("%s: a temporary %s belongs to the session that creates it, and the server keeps it apart "+
		"from the schema a file declares; leave it out of the schema file", e.Statement, e.Kind)
}

// TemporaryRefusal is the [TemporaryObjectError] of statement, which creates
// an object of kind.
func TemporaryRefusal(statement, kind string) error {
	return &TemporaryObjectError{Statement: statement, Kind: kind}
}

// TemporaryTrigger returns the word, TEMP or TEMPORARY, that made trigger a
// temporary trigger in the AST this parser returned, and whether one did.
//
// The parser reads `CREATE TEMP TRIGGER` as the trigger it creates and leaves
// the refusal to the schema read, which asks here: the linters read the same
// statements with this parser, and a temporary trigger is a statement they
// report on as they report on any other trigger. No AST node carries the word,
// since a renderer has no temporary trigger to write.
func (p *Parser) TemporaryTrigger(trigger *ast.CreateTriggerNode) (string, bool) {
	word, found := p.temporaryTriggers[trigger]
	return word, found
}

// recordTemporaryTrigger notes that word made trigger temporary; see
// [Parser.TemporaryTrigger].
func (p *Parser) recordTemporaryTrigger(trigger *ast.CreateTriggerNode, word string) {
	if p.temporaryTriggers == nil {
		p.temporaryTriggers = make(map[*ast.CreateTriggerNode]string)
	}
	p.temporaryTriggers[trigger] = word
}
