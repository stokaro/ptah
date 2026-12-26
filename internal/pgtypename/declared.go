package pgtypename

import "strings"

// Declaration is a type a schema declares, by the names the catalog holds it
// under once it is created. Schema is empty where the declaration names none.
type Declaration struct {
	Schema string
	Name   string
}

// Declared are the types of one schema, which a column's type may name.
type Declared []Declaration

// Find returns the declaration spelling names, and false when it names none of
// them or more than one.
//
// The name of a built-in type names that type, in any letter case and whatever
// a schema declares under it: PostgreSQL reads float before it looks a name up
// and searches pg_catalog first for money. A declared type of such a name is
// reached through its schema alone.
//
// A spelling is SQL text. A Go annotation and a YAML document write the name
// of a declared type as the declaration does, without SQL quotes, so a
// spelling that is a declared name to the letter names that type as well:
// type="Role" is the enum Role. Pass sqlText for a type only SQL wrote, which
// reads Role as role.
//
// A name without a schema that several schemas declare names the one declared
// without a schema, which is the schema the connection resolves the name to.
// Among several schemas nothing says which is meant.
func (d Declared) Find(spelling string, sqlText bool) (Declaration, bool) {
	if BuiltIn(spelling) {
		return Declaration{}, false
	}
	if !sqlText {
		if found, ok := d.byName(withoutArray(spelling)); ok {
			return found, true
		}
	}
	ref, ok := Parse(spelling)
	if !ok {
		return Declaration{}, false
	}
	if ref.Schema == "" {
		return d.byName(ref.Name)
	}
	for _, declaration := range d {
		if declaration.Name == ref.Name && (declaration.Schema == ref.Schema || declaration.Schema == "") {
			return declaration, true
		}
	}
	return Declaration{}, false
}

// Resolve reads spelling as the type it names among d: with the declaration's
// schema where the spelling gives none, and with the modifier list and the
// array marker the spelling has. It answers false where [Declared.Find] does.
func (d Declared) Resolve(spelling string, sqlText bool) (Ref, bool) {
	found, ok := d.Find(spelling, sqlText)
	if !ok {
		return Ref{}, false
	}
	ref, parsed := Parse(d.Spelled(spelling, sqlText))
	if !parsed {
		return Ref{}, false
	}
	if ref.Schema == "" {
		ref.Schema = found.Schema
	}
	return ref, true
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
func (d Declared) Spelled(spelling string, sqlText bool) string {
	found, ok := d.Find(spelling, sqlText)
	if !ok {
		return spelling
	}
	ref, suffix, parsed := parse(spelling)
	if parsed && ref.Name == found.Name && (ref.Schema != "" || found.Schema == "" && (ref.Quoted || part(ref.Name) == ref.Name)) {
		return spelling
	}
	if name := withoutArray(spelling); name == found.Name {
		suffix = strings.TrimPrefix(strings.TrimSpace(spelling), name)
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
