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
// conversion is read as one of the base type ([Domains.Resolve]). They also
// hold the other types the schema defines, which a name written without a
// schema may find before a domain of that name, and, for a database read, the
// schemas the server looks such a name up in ([HeldDomains]). The zero value
// holds none.
type Domains struct {
	declared []declaredDomain
	// path is the search path of the session, folded, and read the schemas
	// the read covers: a name written without a schema is looked up in the
	// first schema of path that holds a type of that name, and only where
	// each schema before it was read.
	path []string
	read map[string]bool
}

// declaredDomain is one type of [Domains], its schema and name folded: a
// domain over base, or another type a name may find.
type declaredDomain struct {
	schema, name, base string
	domain             bool
}

// Session is where a database read places a type: DefaultSchema is the schema
// of a type the read names without one, SearchPath the schemas the server looks
// up a type named without a schema in, in order, and Read the schemas the read
// covers. A schema of SearchPath that was not read may hold a type of any name.
type Session struct {
	DefaultSchema string
	SearchPath    []string
	Read          []string
}

// maxDomainDepth is how many domains over domains [Domains.Resolve] reads
// through before it gives up on a base type.
const maxDomainDepth = 8

// DomainsOf reads the types of defined, as a declared schema's feature
// objects define them ([schemaext.DefinedTypes]): each type of kind
// [objectidentity.KindDomain], whose one reference is its base type, and each
// other type by its name alone. A domain with no base type is held as a type
// of no base. A type declared without a schema is the one a name written
// without a schema finds, since the declaration places it where the session
// creates it.
func DomainsOf(defined []schemaext.DefinedType) Domains {
	var domains Domains
	for _, typ := range defined {
		domains = domains.declare(typ.ID.Schema.Source, typ)
	}
	return domains
}

// HeldDomains reads the types of defined as a database read under session
// holds them ([DomainsOf]): a type the read names without a schema is in
// session.DefaultSchema, and a name written without a schema is looked up
// along session.SearchPath, as the server looks it up. Where the session
// states no default schema, a type named without one is left out.
func HeldDomains(defined []schemaext.DefinedType, session Session) Domains {
	placed := foldName(session.DefaultSchema)
	domains := Domains{read: make(map[string]bool, len(session.Read))}
	for _, schema := range session.SearchPath {
		domains.path = append(domains.path, foldName(schema))
	}
	for _, schema := range session.Read {
		if folded := foldName(schema); folded != "" {
			domains.read[folded] = true
		}
	}
	for _, typ := range defined {
		schema := typ.ID.Schema.Source
		if strings.TrimSpace(schema) == "" {
			schema = placed
		}
		if strings.TrimSpace(schema) != "" {
			domains = domains.declare(schema, typ)
		}
	}
	return domains
}

// declare returns d with typ under schema: a domain over its one reference,
// or a type of no base.
func (d Domains) declare(schema string, typ schemaext.DefinedType) Domains {
	if typ.ID.Kind == objectidentity.KindDomain && len(typ.References) > 0 {
		return d.Declare(schema, typ.ID.Name.Source, typ.References[0])
	}
	return d.with(declaredDomain{schema: foldName(schema), name: foldName(typ.ID.Name.Source)})
}

// Declare returns d with the domain schema.name over base, in place of a
// domain d holds under that schema and name. A name is compared as the
// server folds it unquoted, in lower case, and read without the quotes it
// may carry; an empty schema is one the search path decides.
func (d Domains) Declare(schema, name, base string) Domains {
	return d.with(declaredDomain{schema: foldName(schema), name: foldName(name), base: strings.TrimSpace(base), domain: true})
}

// with returns d with entry in place of a type d holds under its schema and
// name.
func (d Domains) with(entry declaredDomain) Domains {
	declared := make([]declaredDomain, 0, len(d.declared)+1)
	for _, held := range d.declared {
		if held.schema != entry.schema || held.name != entry.name {
			declared = append(declared, held)
		}
	}
	declared = append(declared, entry)
	d.declared = declared
	return d
}

// Merge returns d with each type of other that d holds no type of that schema
// and name for: d's answer is the one kept. Where d states no search path, the
// result looks a name up along other's.
func (d Domains) Merge(other Domains) Domains {
	merged := d
	merged.declared = append([]declaredDomain(nil), d.declared...)
	for _, entry := range other.declared {
		if _, held := d.entry(entry.schema, entry.name); !held {
			merged.declared = append(merged.declared, entry)
		}
	}
	if merged.path == nil && merged.read == nil {
		merged.path, merged.read = other.path, other.read
	}
	return merged
}

// entry is the type d holds under exactly schema and name.
func (d Domains) entry(schema, name string) (declaredDomain, bool) {
	for _, entry := range d.declared {
		if entry.schema == schema && entry.name == name {
			return entry, true
		}
	}
	return declaredDomain{}, false
}

// Resolve is typ as the type the server stores, for a dialect whose own
// types begin with one of builtIns ([descriptor.Rounding.BuiltIns]): a
// domain's name, alone or as an array's element, is replaced by its base
// type, through each domain the base type names in turn, and a built-in
// named through pg_catalog, `pg_catalog.numeric(8,1)`, by its bare name. A
// name written without a schema finds a type declared without one, and
// otherwise the type of the first schema of the search path that holds that
// name, where every schema up to it was read. typ is returned as written where
// it names no domain d holds, or where the search path cannot say which type it
// names: the caller reads such a type as one whose values it cannot read. A built-in's name written without a schema, quoted or not, names the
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
// type declared without one, such as a statement's own CREATE DOMAIN, which
// the session creates where it looks the name up first; and otherwise the type
// of the first schema of the search path that holds the name. It is false where
// the type found is no domain, where none is found, and where a schema of the
// path before the one that holds the name was not read, since it may hold a
// type of that name the server would find first. Measured on PostgreSQL 19,
// with public.amt over numeric(8,1) and billing.amt over numeric(12,3) and
// search_path public, ALTER TABLE billing.prices ALTER COLUMN amount TYPE amt
// stores 1234.567 as 1234.6.
func (d Domains) find(schema, name string) (string, bool) {
	if schema != "" {
		entry, found := d.entry(schema, name)
		return entry.base, found && entry.domain
	}
	if entry, found := d.entry("", name); found {
		return entry.base, entry.domain
	}
	for _, onPath := range d.path {
		if !d.read[onPath] {
			return "", false
		}
		if entry, found := d.entry(onPath, name); found {
			return entry.base, entry.domain
		}
	}
	return "", false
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
