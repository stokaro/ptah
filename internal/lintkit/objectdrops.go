package lintkit

// What a DROP of an object takes away, for the kinds a plan renders from a node
// as well as from text.
const (
	LostFunction         = "DROP FUNCTION removes executable database behavior"
	LostProcedure        = "DROP PROCEDURE removes executable database behavior, and every caller of the procedure fails"
	LostRole             = "DROP ROLE removes an existing database principal"
	LostPolicy           = "DROP POLICY removes an access-control protection"
	LostSequence         = "DROP SEQUENCE removes the sequence and its position; one created again can hand out a key a row already holds"
	LostView             = "DROP VIEW removes a definition the plan cannot restore, and every query that reads the view fails"
	LostMaterializedView = "DROP MATERIALIZED VIEW removes the view and the rows it holds"
	LostTrigger          = "DROP TRIGGER removes executable behavior from every write to its table"
)

// lostObjects say what a DROP of each kind of object takes away, by the words
// after DROP.
var lostObjects = []struct {
	kind []string
	lost string
}{
	{[]string{"DATABASE"}, "DROP DATABASE removes the database and every object in it"},
	{[]string{"SCHEMA"}, "DROP SCHEMA removes the schema and every object in it"},
	{[]string{"OWNED"}, "DROP OWNED removes every object the role owns in the database, its tables and their rows included"},
	{[]string{"TYPE"}, "DROP TYPE removes an existing database type"},
	{[]string{"DOMAIN"}, "DROP DOMAIN removes a type, and with CASCADE every column that has it, with its values"},
	{[]string{"EXTENSION"}, "DROP EXTENSION removes database objects owned by the extension"},
	{[]string{"FUNCTION"}, LostFunction},
	{[]string{"PROCEDURE"}, LostProcedure},
	{[]string{"ROLE"}, LostRole},
	{[]string{"POLICY"}, LostPolicy},
	{[]string{"SEQUENCE"}, LostSequence},
	{[]string{"VIEW"}, LostView},
	{[]string{"MATERIALIZED", "VIEW"}, LostMaterializedView},
	{[]string{"TRIGGER"}, LostTrigger},
}

const (
	// lostObject is what a DROP of a kind [lostObjects] does not list takes
	// away.
	lostObject = "DROP removes a database object, with what it holds or does"
	// lostDetached is what a [DetachedForGood] takes away.
	lostDetached = "DETACH ... PERMANENTLY takes the object away from the server until an ATTACH names it"
)

// LostObject says what the DROP w takes away, and is empty for a DROP that
// loses nothing and for any other statement. Migration lint, the apply gate and
// the safety rating read an object's drop here and nowhere else.
//
// A kind this does not know is reported: engines have more kinds of object
// than any list holds, and one left out would be dropped without a question.
// The exception is dialect, the engine the statement is written for, where the
// registry does not describe it: its owner says what a drop of its own objects
// loses ([lintext.FactStatefulDrop], [lintext.FactSafetyEffect]).
//
// What is not reported is a DROP TABLE, which has rules of its own that know
// the tables a migration creates and rebuilds, and the kinds that hold nothing
// a statement cannot build again: an index and statistics are built from the
// rows, and a temporary object and a prepared statement end with their session.
// Neither is an object that shares out the capacity of the server, a WORKLOAD
// or a RESOURCE: it holds no data, and a query without it gives the same rows.
func LostObject(dialect string, w []string) string {
	if kind, _, detached := DetachedForGood(w); detached && kind != "TABLE" {
		return lostDetached
	}
	if len(w) < 3 || w[0] != "DROP" || !bareWord(w[1]) || keepsNothing(w[1:]) {
		return ""
	}
	for _, object := range lostObjects {
		if HasWordPrefix(w[1:], object.kind...) {
			return object.lost
		}
	}
	if dialect != "" && !dropReadings.Get(dialect).described {
		return ""
	}
	return lostObject
}

// keepsNothing reports whether kind, the words after a DROP, names an object
// whose loss [LostObject] does not report.
func keepsNothing(kind []string) bool {
	switch kind[0] {
	case "TABLE", "INDEX", "STATISTICS", "TEMP", "TEMPORARY", "PREPARE", "WORKLOAD", "RESOURCE":
		return true
	default:
		// A word before INDEX says which kind of index: SEARCH, VECTOR.
		return kind[1] == "INDEX"
	}
}

// bareWord reports whether word is written without quotes and is no symbol.
func bareWord(word string) bool {
	return word != "" && ('A' <= word[0] && word[0] <= 'Z')
}

// ReplacesTable reports a CREATE OR REPLACE TABLE, which MariaDB and
// ClickHouse take, and ClickHouse's REPLACE TABLE. Each drops the table it
// names and creates an empty one: measured on MariaDB 11.8.9 and 12.3.3 and on
// ClickHouse 26.9.3, a table holding two rows holds none after any of them. The
// index of the table's name follows.
//
// CREATE OR REPLACE TEMPORARY TABLE is not one. It replaces only a temporary
// table of the session: measured on MariaDB 12.3.3, over a table holding two
// rows it leaves both rows there once the temporary table is dropped.
func ReplacesTable(w []string) (at int, ok bool) {
	switch {
	case HasWordPrefix(w, "CREATE", "OR", "REPLACE", "TABLE"):
		return 4, true
	case HasWordPrefix(w, "REPLACE", "TABLE"):
		return 2, true
	default:
		return 0, false
	}
}

// DropsAttribute reports PostgreSQL's ALTER TYPE ... DROP ATTRIBUTE, which
// removes a field of a composite type and the value every stored row holds in
// it: measured on PostgreSQL 18, a row of a column of the type loses it without
// CASCADE, and a row of a table of the type with it.
func DropsAttribute(w []string) bool {
	return HasWordPrefix(w, "ALTER", "TYPE") && AnyAlterClause(w, func(clause []string) bool {
		return HasWordPrefix(clause, "DROP", "ATTRIBUTE")
	})
}

// DetachedForGood reports ClickHouse's DETACH ... PERMANENTLY, which takes an
// object away until an ATTACH names it, a restart included: measured on
// ClickHouse 26.12, no query finds a table after it. Without PERMANENTLY the
// server attaches the object again when it starts. kind is the word after
// DETACH, and the object's name follows at at.
func DetachedForGood(w []string) (kind string, at int, ok bool) {
	if len(w) < 4 || w[0] != "DETACH" || topLevelWord(w, "PERMANENTLY") < 3 {
		return "", 0, false
	}
	return w[1], SkipIfExists(w, 2), true
}
