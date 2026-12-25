package lintkit

import (
	"slices"
	"strings"
)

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

// lostObject is what a DROP of a kind [lostObjects] does not list takes away.
const lostObject = "DROP removes a database object, with what it holds or does"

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

// DefinedObject is what one statement does to an object that is its definition
// and holds nothing else: a view or a trigger. Created again, either one is the
// object the drop removed.
type DefinedObject struct {
	// Kind is VIEW or TRIGGER.
	Kind string
	// Name is the object's name as the statement writes it, bare words in
	// upper case.
	Name string
	// Table is the table a trigger hangs on, when the statement names it. A
	// drop that names none is matched by the trigger's name alone, which is
	// how MySQL and SQLite identify one.
	Table string
	// Drop is true for a DROP and false for a CREATE.
	Drop bool
	// Cascade is true for a DROP that cascades.
	Cascade bool
}

// DefinedKinds returns the kinds a [DefinedObject] may have.
//
// A sequence's position and a materialized view's rows are lost by a drop
// whatever follows it, so neither is one, and a routine is not either: its
// identity is its input signature, which the words of a DROP FUNCTION and a
// CREATE FUNCTION do not spell alike, and the drop takes the routine's grants
// with it.
func DefinedKinds() []string {
	return []string{"VIEW", "TRIGGER"}
}

// DefinedObjectOf reads the view or the trigger the statement w drops or
// creates. It reports false for any other statement, for one that names several
// objects, and for a name it cannot read exactly.
func DefinedObjectOf(w []string) (DefinedObject, bool) {
	if len(w) < 3 {
		return DefinedObject{}, false
	}
	switch w[0] {
	case "DROP":
		return droppedDefinition(w[1:])
	case "CREATE":
		return createdDefinition(w[1:])
	default:
		return DefinedObject{}, false
	}
}

// CreatedAgainBy reports whether later creates the object this statement
// drops.
func (o DefinedObject) CreatedAgainBy(later DefinedObject) bool {
	return o.Drop && !later.Drop && o.Kind == later.Kind && o.Name == later.Name &&
		(o.Table == "" || o.Table == later.Table)
}

// droppedDefinition reads `<kind> [IF EXISTS] <name> [ON <table>]` and the
// CASCADE after it.
func droppedDefinition(w []string) (DefinedObject, bool) {
	kind := w[0]
	if !slices.Contains(DefinedKinds(), kind) {
		return DefinedObject{}, false
	}
	name, rest, read := qualifiedName(w[SkipIfExists(w, 1):])
	if !read || (len(rest) > 0 && rest[0] == ",") {
		return DefinedObject{}, false
	}
	object := DefinedObject{Kind: kind, Name: name, Drop: true}
	if kind == "TRIGGER" && len(rest) > 0 && rest[0] == "ON" {
		table, after, readTable := qualifiedName(rest[1:])
		if !readTable {
			return DefinedObject{}, false
		}
		object.Table, rest = table, after
	}
	object.Cascade = slices.Contains(rest, "CASCADE")
	return object, true
}

// createdDefinition reads the object a CREATE names: the first of
// [DefinedKinds] among its leading words, which may carry OR REPLACE, a
// temporary marker or MySQL's view and trigger options before it, then `[IF
// NOT EXISTS] <name>`, and for a trigger the table after its first ON. A
// materialized view and an event trigger are other kinds.
func createdDefinition(w []string) (DefinedObject, bool) {
	at := slices.IndexFunc(w, func(word string) bool {
		return word == "AS" || slices.Contains(DefinedKinds(), word)
	})
	if at < 0 || w[at] == "AS" || (at > 0 && (w[at-1] == "MATERIALIZED" || w[at-1] == "EVENT")) {
		return DefinedObject{}, false
	}
	kind, rest := w[at], w[at+1:]
	if HasWordPrefix(rest, "IF", "NOT", "EXISTS") {
		rest = rest[3:]
	}
	name, rest, read := qualifiedName(rest)
	if !read {
		return DefinedObject{}, false
	}
	object := DefinedObject{Kind: kind, Name: name}
	if kind == "TRIGGER" {
		on := slices.Index(rest, "ON")
		if on < 0 {
			return DefinedObject{}, false
		}
		table, _, readTable := qualifiedName(rest[on+1:])
		if !readTable {
			return DefinedObject{}, false
		}
		object.Table = table
	}
	return object, true
}

// qualifiedName reads `part[.part]...` and returns it with the words after it.
// A part is a quoted name, kept with its quotes, or a bare one, which the
// scanner upper-cases; anything else is not read, so a name is never matched by
// an approximation of it.
func qualifiedName(w []string) (string, []string, bool) {
	var parts []string
	for len(w) > 0 && NamePart(w[0]) {
		parts = append(parts, w[0])
		w = w[1:]
		if len(w) == 0 || w[0] != "." {
			return strings.Join(parts, "."), w, true
		}
		w = w[1:]
	}
	return "", nil, false
}

// NamePart reports whether word is one part of a name as the scanner reports
// it.
func NamePart(word string) bool {
	if len(word) >= 2 {
		switch opening, closing := word[0], word[len(word)-1]; {
		case (opening == '"' || opening == '`') && closing == opening, opening == '[' && closing == ']':
			return true
		}
	}
	for i, r := range word {
		switch {
		case r == '_', 'A' <= r && r <= 'Z', 'a' <= r && r <= 'z':
		case i > 0 && ('0' <= r && r <= '9' || r == '$'):
		default:
			return false
		}
	}
	return word != "" && !slices.Contains(endsName, word)
}

// endsName are the words that end a name in the statements read here rather
// than being one.
var endsName = []string{"ON", "AS", "CASCADE", "RESTRICT", "BEFORE", "AFTER", "INSTEAD", "FOR"}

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
