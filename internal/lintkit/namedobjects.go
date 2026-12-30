package lintkit

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/routineargs"
)

// objectKind is a kind of object whose DROP and CREATE the reader matches by
// name.
type objectKind struct {
	// words are the kind as a statement writes it.
	words []string
	// stores says that the object holds something its definition does not
	// spell: rows, a position, or members. Created again it is an empty one. A
	// type stores nothing, since a server refuses to drop one that a column
	// uses, unless the statement says CASCADE or FORCE.
	stores bool
	// onTable says that the name is the table's, which ON introduces in a DROP.
	onTable bool
	// createdOn is the word that introduces the table in a CREATE, where it is
	// not ON: a rule names its event behind that word.
	createdOn string
	// overloads says that two objects of the kind may share a name and differ
	// in their arguments.
	overloads bool
}

// Match a schema only where dropping a nonempty one requires CASCADE.
var objectKinds = []objectKind{
	{words: []string{"MATERIALIZED", "VIEW"}, stores: true},
	{words: []string{"VIEW"}},
	{words: []string{"PUBLIC", "SYNONYM"}},
	{words: []string{"SYNONYM"}},
	{words: []string{"FUNCTION"}, overloads: true},
	{words: []string{"PROCEDURE"}, overloads: true},
	{words: []string{"ROUTINE"}, overloads: true},
	{words: []string{"AGGREGATE"}, overloads: true},
	{words: []string{"EVENT", "TRIGGER"}},
	{words: []string{"TRIGGER"}, onTable: true},
	{words: []string{"RULE"}, onTable: true, createdOn: "TO"},
	{words: []string{"ROW", "POLICY"}, onTable: true},
	{words: []string{"SECURITY", "POLICY"}},
	{words: []string{"POLICY"}, onTable: true},
	{words: []string{"PUBLICATION"}},
	{words: []string{"EVENT"}},
	{words: []string{"TEXT", "SEARCH", "CONFIGURATION"}},
	{words: []string{"DICTIONARY"}},
	{words: []string{"SEQUENCE"}, stores: true},
	{words: []string{"TYPE"}}, {words: []string{"SCHEMA"}, stores: true},
	{words: []string{"DOMAIN"}},
	{words: []string{"ROLE"}, stores: true},
	{words: []string{"USER"}, stores: true},
}

// name is the kind's name in a statement, such as MATERIALIZED VIEW.
func (k objectKind) name() string { return strings.Join(k.words, " ") }

// objectKindAt returns the kind w[at:] starts with.
func objectKindAt(w []string, at int) (objectKind, bool) {
	index := slices.IndexFunc(objectKinds, func(kind objectKind) bool { return HasWordPrefix(w[min(at, len(w)):], kind.words...) })
	if index < 0 || HasWordPrefix(w[at:], "USER", "MAPPING") {
		return objectKind{}, false
	}
	return objectKinds[index], true
}

// namedObject is an object one statement drops or creates.
type namedObject struct {
	placedName

	kind string
	// table is the name of the table the statement puts the object on, where it
	// names one.
	table placedName
	// arguments are the words of the argument list behind the name, and
	// hasArguments says that there is one.
	arguments    string
	hasArguments bool
	// temporary says that the name, or the CREATE, places the object in the
	// session, so it is no object of a schema whatever its name.
	temporary bool
}

// objectDrop is a DROP of one or more objects of one kind.
type objectDrop struct {
	kind    objectKind
	objects []namedObject
	// reach is the word with which the drop takes the objects that depend on the
	// named ones: CASCADE, or Oracle's FORCE, which marks the columns of a type
	// unused. It is empty where the server refuses the drop for them.
	reach string
}

// objectCreate is a CREATE of one object.
type objectCreate struct {
	kind   objectKind
	object namedObject
	// surelyNew says that the statement fails where the object exists: it has
	// neither OR REPLACE nor IF NOT EXISTS.
	surelyNew bool
}

// ofKind folds the last of parts, the name of an object of kind, where the
// dialect compares the names of that kind without their case.
func (r nameReading) ofKind(kind objectKind, parts []string) []string {
	if r.routinesIgnoreCase && kind.overloads {
		parts[len(parts)-1] = strings.ToLower(parts[len(parts)-1])
	}
	return parts
}

// objectReader reads the names in one statement.
type objectReader struct {
	w, source []string
	dialect   string
	names     nameReading
	session   Session
}

func newObjectReader(dialect string, statement *lintext.Statement, session Session) objectReader {
	reader := objectReader{dialect: dialect, w: statement.Words, source: statement.SourceWords, names: nameReadings.Get(dialect), session: session}
	if len(reader.source) != len(reader.w) {
		reader.source = reader.w
	}
	return reader
}

// name reads `part[.part]...` at at and returns the index past it. A part is a
// quoted name or a bare one; anything else is not read, so a name is never
// matched by an approximation of it.
func (r objectReader) name(at int) (parts []string, next int, ok bool) {
	for at < len(r.w) && NamePart(r.w[at]) {
		parts = append(parts, r.names.fold(r.source[at]))
		at++
		if at == len(r.w) || r.w[at] != "." {
			return parts, at, true
		}
		at++
	}
	return nil, at, false
}

// arguments reads the parenthesized list at at into object.
func (r objectReader) arguments(object *namedObject, at int) (next int) {
	if at >= len(r.w) || r.w[at] != "(" {
		return at
	}
	closing := closingParenthesis(r.w, at)
	object.arguments, object.hasArguments = strings.Join(r.source[at+1:closing], " "), true
	if described, ok := platform.Lookup(r.dialect); ok && described.Comparison.RoutineOverloads {
		object.arguments = routineargs.InputTypes(object.arguments)
	}
	return min(closing+1, len(r.w))
}

// drop reads `DROP <kind> [IF EXISTS] <name> [(arguments)] [, ...] [ON
// <table>] [CASCADE]`. It reports false for any other statement, and for one it
// cannot read whole.
func (r objectReader) drop() (objectDrop, bool) {
	if !HasWordPrefix(r.w, "DROP") {
		return objectDrop{}, false
	}
	kind, known := objectKindAt(r.w, 1)
	if !known {
		return objectDrop{}, false
	}
	dropped := objectDrop{kind: kind}
	at := SkipIfExists(r.w, 1+len(kind.words))
	for {
		parts, next, ok := r.name(at)
		if !ok {
			return objectDrop{}, false
		}
		object := r.object(kind, parts)
		at = r.arguments(&object, next)
		dropped.objects = append(dropped.objects, object)
		if at >= len(r.w) || r.w[at] != "," {
			break
		}
		at++
	}
	if kind.onTable && HasWordPrefix(r.w[at:], "ON") {
		table, next, ok := r.name(at + 1)
		if !ok || next < len(r.w) && r.w[next] == "," {
			return objectDrop{}, false
		}
		for i := range dropped.objects {
			dropped.objects[i].table = r.names.place(table, r.session)
		}
	}
	for _, word := range []string{"CASCADE", "FORCE"} {
		if slices.Contains(r.w[at:], word) {
			dropped.reach = word
		}
	}
	return dropped, at >= len(r.w) || slices.Contains(afterDropped, r.w[at])
}

// afterDropped are the words that may follow the names of a DROP.
var afterDropped = []string{"ON", "CASCADE", "RESTRICT", "SYNC", "NO", "FORCE"}

// createOptions are the words that may stand between CREATE and the kind of
// the object.
var createOptions = []string{
	"OR", "REPLACE", "ALTER", "TEMP", "TEMPORARY", "RECURSIVE", "CONSTRAINT", "FORCE", "NO", "NOFORCE", "EDITIONABLE",
	"NONEDITIONABLE", "EDITIONING",
}

// create reads a CREATE of one object. A definer, an algorithm and SQL SECURITY
// may stand before the kind on MySQL and MariaDB.
func (r objectReader) create() (objectCreate, bool) {
	at, kind, temporary := createdObject(r.w)
	if at == 0 {
		return objectCreate{}, false
	}
	if kind.name() == "SCHEMA" {
		described, ok := platform.Lookup(r.dialect)
		if !ok || described.Schemas.Selection != descriptor.SchemaSelectionSearchPath || HasWordPrefix(r.w[at+1:], "AUTHORIZATION") {
			return objectCreate{}, false
		}
	}
	replaces := HasWordPrefix(r.w, "CREATE", "OR")
	at += len(kind.words)
	if kind.name() == "AGGREGATE" && HasWordPrefix(r.w[at:], "FUNCTION") {
		// MariaDB's CREATE AGGREGATE FUNCTION makes what DROP FUNCTION drops.
		kind, _ = objectKindAt(r.w, at)
		at++
	}
	named := SkipIfNotExists(r.w, at)
	parts, next, ok := r.name(named)
	if !ok {
		return objectCreate{}, false
	}
	created := objectCreate{
		kind:      kind,
		object:    r.object(kind, parts),
		surelyNew: !replaces && named == at,
	}
	created.object.temporary = created.object.temporary || temporary
	next = r.arguments(&created.object, next)
	if kind.onTable {
		if on := slices.Index(r.w[next:], cmp.Or(kind.createdOn, "ON")); on >= 0 {
			table, _, _ := r.name(next + on + 1)
			created.object.table = r.names.place(table, r.session)
		}
	}
	if kind.name() == "MATERIALIZED VIEW" {
		// ClickHouse's materialized view with TO writes its rows to a table of
		// its own name, which a DROP of the view leaves.
		query := slices.Index(r.w[next:], "AS")
		created.kind.stores = query < 0 || !slices.Contains(r.w[next:next+query], "TO")
	}
	return created, true
}

// object is the object of kind that parts name.
func (r objectReader) object(kind objectKind, parts []string) namedObject {
	return namedObject{
		placedName: r.names.place(r.names.ofKind(kind, parts), r.session),
		kind:       kind.name(),
		temporary:  r.names.temporaryName(parts),
	}
}

// drops reports whether this object of a DROP is the one of a CREATE: surely
// one name ([placedName.is]), on one table where both name it. A DROP ROUTINE
// names a function, a procedure or an aggregate, and ClickHouse's DROP VIEW a
// materialized view too.
func (o namedObject) drops(created namedObject) bool {
	oneKind := o.kind == created.kind ||
		o.kind == "ROUTINE" && slices.Contains([]string{"FUNCTION", "PROCEDURE", "AGGREGATE"}, created.kind) ||
		o.kind == "VIEW" && created.kind == "MATERIALIZED VIEW"
	return oneKind && o.named(created) && (o.table.parts == nil || created.table.parts == nil || o.table.is(created.table))
}

// named reports whether this object of a DROP has the name of a created one. A
// temporary object goes by its bare name, or by one that places it in the
// session.
func (o namedObject) named(created namedObject) bool {
	if created.temporary {
		return lastPart(o) == lastPart(created) && (len(o.parts) == 1 || o.temporary)
	}
	return o.is(created.placedName)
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
		case r == '_', 'A' <= r && r <= 'Z', 'a' <= r && r <= 'z', r > 0x7f:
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

// CreatedObjectKind locates the name after a CREATE header, including the
// ALGORITHM, DEFINER and SQL SECURITY clauses a view can carry.
func CreatedObjectKind(words []string) (nameAt int, kindName string) {
	at, kind, _ := createdObject(words)
	if at == 0 {
		return 0, ""
	}
	return at + len(kind.words), kind.name()
}

func createdObject(words []string) (int, objectKind, bool) {
	if !HasWordPrefix(words, "CREATE") {
		return 0, objectKind{}, false
	}
	at, defining, temporary := 1, false, false
	kind, known := objectKindAt(words, at)
	for ; !known; kind, known = objectKindAt(words, at) {
		if at >= len(words) || !defining && !slices.Contains(createOptions, words[at]) &&
			!slices.Contains([]string{"ALGORITHM", "DEFINER", "SQL"}, words[at]) {
			return 0, objectKind{}, false
		}
		defining = defining || !slices.Contains(createOptions, words[at])
		temporary = temporary || !defining && strings.HasPrefix(words[at], "TEMP")
		at++
	}

	return at, kind, temporary
}
