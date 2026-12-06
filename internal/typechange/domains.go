package typechange

import (
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Domains are the domains a schema holds, each a name of the user's for a
// built-in type with constraints, and the base type each stands for. A
// conversion from or to a domain converts the values of its base type, and
// the domain's constraints refuse a value they reject with an error, so the
// conversion is read as one of the base type ([Domains.Resolve]). The zero
// value holds none.
type Domains struct {
	declared []declaredDomain
}

// declaredDomain is one domain of [Domains], its schema and name folded.
type declaredDomain struct {
	schema, name, base string
}

// maxDomainDepth is how many domains over domains [Domains.Resolve] reads
// through before it gives up on a base type.
const maxDomainDepth = 8

// DomainsOf reads the domains of defined, as a schema's feature objects
// define them ([schemaext.DefinedTypes]): each type of kind
// [objectidentity.KindDomain], whose one reference is its base type. A domain
// with no base type is left out.
func DomainsOf(defined []schemaext.DefinedType) Domains {
	var domains Domains
	for _, typ := range defined {
		if typ.ID.Kind != objectidentity.KindDomain || len(typ.References) == 0 {
			continue
		}
		domains = domains.Declare(typ.ID.Schema.Source, typ.ID.Name.Source, typ.References[0])
	}
	return domains
}

// Declare returns d with the domain schema.name over base, in place of a
// domain d holds under that schema and name. A name is compared as the
// server folds it unquoted, in lower case, and read without the quotes it
// may carry; an empty schema is one the search path decides.
func (d Domains) Declare(schema, name, base string) Domains {
	entry := declaredDomain{schema: foldName(schema), name: foldName(name), base: strings.TrimSpace(base)}
	declared := make([]declaredDomain, 0, len(d.declared)+1)
	for _, held := range d.declared {
		if held.schema != entry.schema || held.name != entry.name {
			declared = append(declared, held)
		}
	}
	return Domains{declared: append(declared, entry)}
}

// Merge returns d with each domain of other that d holds no domain of that
// schema and name for: d's answer is the one kept.
func (d Domains) Merge(other Domains) Domains {
	merged := Domains{declared: append([]declaredDomain(nil), d.declared...)}
	for _, entry := range other.declared {
		if !d.holds(entry.schema, entry.name) {
			merged.declared = append(merged.declared, entry)
		}
	}
	return merged
}

// holds reports whether d holds a domain under exactly schema and name.
func (d Domains) holds(schema, name string) bool {
	for _, entry := range d.declared {
		if entry.schema == schema && entry.name == name {
			return true
		}
	}
	return false
}

// Resolve is typ as the type the server stores, for a dialect whose own
// types begin with one of builtIns ([descriptor.Rounding.BuiltIns]): a
// domain's name, alone or as an array's element, is replaced by its base
// type, through each domain the base type names in turn, and a built-in
// named through pg_catalog, `pg_catalog.numeric(8,1)`, by its bare name. A
// domain written without its schema is found where one schema alone holds
// that name. typ is returned as written where it names no domain d holds, or
// more than one: the caller reads such a type as one whose values it cannot
// read. A built-in's name written without a schema, quoted or not, names the
// built-in, since the server looks in pg_catalog first. A dialect with no list
// of built-ins reads every name as its own, so typ is returned as written there:
// a domain on such a dialect stays a type whose values the caller cannot read.
func (d Domains) Resolve(builtIns []string, typ string) string {
	resolved := strings.TrimSpace(typ)
	if len(builtIns) == 0 {
		return resolved
	}
	for range maxDomainDepth {
		element, arrays := cutArrayMarkers(resolved)
		if bare, inCatalog := cutCatalogSchema(element); inCatalog && ownType(builtIns, bare) {
			return bare + arrays
		}
		schema, name, qualified := splitTypeName(element)
		if name == "" || !qualified && ownType(builtIns, name) {
			return resolved
		}
		base, found := d.find(schema, name)
		if !found {
			return resolved
		}
		resolved = base + arrays
	}
	return resolved
}

// cutCatalogSchema takes PostgreSQL's pg_catalog schema off the start of typ,
// quoted or not, and reports whether typ began with it.
func cutCatalogSchema(typ string) (string, bool) {
	for _, prefix := range []string{"pg_catalog.", `"pg_catalog".`} {
		if len(typ) > len(prefix) && strings.EqualFold(typ[:len(prefix)], prefix) {
			return strings.TrimSpace(typ[len(prefix):]), true
		}
	}
	return typ, false
}

// find is the base type of the domain schema.name. An empty schema matches a
// domain declared without one, a statement's own CREATE DOMAIN that the same
// search path places, and otherwise the one domain of that name. It is false
// where none matches or an unqualified name matches more than one.
func (d Domains) find(schema, name string) (string, bool) {
	var matched, unplaced []string
	for _, entry := range d.declared {
		if entry.name != name || schema != "" && entry.schema != schema {
			continue
		}
		matched = append(matched, entry.base)
		if entry.schema == "" {
			unplaced = append(unplaced, entry.base)
		}
	}
	switch {
	case schema == "" && len(unplaced) == 1:
		return unplaced[0], true
	case len(matched) == 1:
		return matched[0], true
	default:
		return "", false
	}
}

// cutArrayMarkers takes the bracket pairs an array type ends with off typ,
// and returns them.
func cutArrayMarkers(typ string) (element, markers string) {
	element = typ
	for {
		trimmed, isArray := strings.CutSuffix(strings.TrimSpace(element), "[]")
		if !isArray {
			return strings.TrimSpace(element), markers
		}
		element, markers = trimmed, markers+"[]"
	}
}

// splitTypeName reads typ as a type name, perhaps qualified by a schema, each
// part folded ([foldName]). name is empty where typ is not a name alone, such
// as a type with arguments or of more than one word.
func splitTypeName(typ string) (schema, name string, qualified bool) {
	parts := splitOutsideQuotes(typ, '.')
	for _, part := range parts {
		if !isNamePart(part) {
			return "", "", false
		}
	}
	switch len(parts) {
	case 1:
		return "", foldName(parts[0]), false
	case 2:
		return foldName(parts[0]), foldName(parts[1]), true
	default:
		return "", "", false
	}
}

// splitOutsideQuotes divides text at each separator outside double quotes.
func splitOutsideQuotes(text string, separator byte) []string {
	var parts []string
	start, quoted := 0, false
	for i := 0; i < len(text); i++ {
		switch {
		case text[i] == '"':
			quoted = !quoted
		case text[i] == separator && !quoted:
			parts = append(parts, text[start:i])
			start = i + 1
		}
	}
	return append(parts, text[start:])
}

// isNamePart reports whether part is one name: a quoted name, or a word of
// letters, digits, underscores and dollar signs.
func isNamePart(part string) bool {
	part = strings.TrimSpace(part)
	if len(part) >= 2 && part[0] == '"' && part[len(part)-1] == '"' {
		return true
	}
	if part == "" {
		return false
	}
	return !strings.ContainsFunc(part, func(r rune) bool { return !isNameRune(r) })
}

// isNameRune reports a letter, a digit, an underscore or a dollar sign.
func isNameRune(r rune) bool {
	switch {
	case r == '_', r == '$', r > 127:
		return true
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	default:
		return false
	}
}

// foldName is a name as it is compared: without the double quotes it may
// carry, a doubled quote inside them read as one, and in lower case.
func foldName(name string) string {
	name = strings.TrimSpace(name)
	if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
		name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	return strings.ToLower(name)
}
