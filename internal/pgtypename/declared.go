package pgtypename

import (
	"slices"
	"strings"
)

// Declaration is a type a schema declares, by the names the catalog holds it
// under once it is created. Schema is empty where the declaration names none.
type Declaration struct {
	Schema string
	Name   string
}

// Declared are the types of one schema, which a column's type may name.
type Declared []Declaration

// Spelling is the text of a column's type and what wrote it. SQL marks a type
// only SQL wrote. A Go annotation and a YAML document write the name of a
// declared type as the declaration does, without SQL quotes.
type Spelling struct {
	Text string
	SQL  bool
}

// Find returns the declaration spelling names, and false when it names none of
// them or more than one.
//
// The name of a built-in type names that type, in any letter case and whatever
// a schema declares under it: PostgreSQL reads float before it looks a name up
// and searches pg_catalog first for money. A declared type of such a name is
// reached through its schema alone.
//
// A spelling is read as SQL text, and one that not only SQL wrote names the type
// whose declared name it is to the letter as well: type="Role" is the enum Role,
// where SQL reads Role as role.
//
// A name without a schema that several schemas declare names the one declared
// without a schema, which is the schema the connection resolves the name to.
// Among several schemas nothing says which is meant. A name with a schema that
// no declaration has is the one declared without a schema as well.
func (d Declared) Find(spelling Spelling) (Declaration, bool) {
	if BuiltIn(spelling.Text) {
		return Declaration{}, false
	}
	if !spelling.SQL {
		if found, ok := d.byName(withoutArray(spelling.Text)); ok {
			return found, true
		}
	}
	ref, ok := Parse(spelling.Text)
	if !ok {
		return Declaration{}, false
	}
	if ref.Schema == "" {
		return d.byName(ref.Name)
	}
	if exact := (Declaration{Schema: ref.Schema, Name: ref.Name}); slices.Contains(d, exact) {
		return exact, true
	}
	if unplaced := (Declaration{Name: ref.Name}); slices.Contains(d, unplaced) {
		return unplaced, true
	}
	return Declaration{}, false
}

// Resolve reads spelling as the type it names among d: with the declaration's
// schema where the spelling gives none, and with the modifier list and the
// array marker the spelling has. It answers false where [Declared.Find] does.
func (d Declared) Resolve(spelling Spelling) (Ref, bool) {
	found, ok := d.Find(spelling)
	if !ok {
		return Ref{}, false
	}
	ref, parsed := Parse(d.Spelled(spelling))
	if !parsed {
		return Ref{}, false
	}
	if ref.Schema == "" {
		ref.Schema = found.Schema
	}
	return ref, true
}

// FromSQL is text, a type only SQL wrote, for a place that does not say so. It
// is text itself, unless a declaration is called that to the letter: Mood is
// the type mood in SQL, and reads as a type declared as "Mood" without the
// [Spelling.SQL] mark, so it becomes mood there.
func (d Declared) FromSQL(text string) string {
	name := withoutArray(text)
	if slices.ContainsFunc(d, func(declaration Declaration) bool { return declaration.Name == name }) {
		return folded(text)
	}
	return text
}

// byName is the one declaration called name, or the one of them that names no
// schema.
func (d Declared) byName(name string) (Declaration, bool) {
	var found Declaration
	matches, unqualified := 0, 0
	for _, declaration := range d {
		if declaration.Name != name {
			continue
		}
		matches++
		if declaration.Schema == "" {
			found = declaration
			unqualified++
		} else if unqualified == 0 {
			found = declaration
		}
	}
	if matches != 1 && unqualified != 1 {
		return Declaration{}, false
	}
	return found, true
}

// Spelled is spelling with the schema and the quotes the declaration it names
// needs in SQL. It is spelling itself where it names no declaration, and where
// it is already that SQL text: a spelling with a schema of its own, or a name
// whose declaration gives no schema and needs no quotes.
func (d Declared) Spelled(spelling Spelling) string {
	found, ok := d.Find(spelling)
	if !ok {
		return spelling.Text
	}
	ref, suffix, parsed := parse(spelling.Text)
	if parsed && ref.Name == found.Name && (ref.Schema != "" || found.Schema == "" && (ref.Quoted || part(ref.Name) == ref.Name)) {
		return spelling.Text
	}
	if name := withoutArray(spelling.Text); name == found.Name {
		suffix = strings.TrimPrefix(strings.TrimSpace(spelling.Text), name)
	}
	return Spell(found.Schema, found.Name) + suffix
}

// withoutArray is spelling without the array markers it ends with.
func withoutArray(spelling string) string {
	name := strings.TrimSpace(spelling)
	for strings.HasSuffix(name, "]") {
		open := strings.LastIndexByte(name, '[')
		if open < 0 || strings.Trim(name[open+1:len(name)-1], " 0123456789") != "" {
			break
		}
		name = strings.TrimSpace(name[:open])
	}
	return name
}
