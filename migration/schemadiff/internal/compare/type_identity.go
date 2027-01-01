package compare

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/pgtypename"
)

// A column's type on the PostgreSQL family is a built-in type or one somebody
// created: an enum, a domain, a composite, a range or an extension's type. A
// created type is its schema and its name, both in the letter case the catalog
// holds, so "Mood" and mood are two types and so are "App".mood and app.mood.
// The two sides of a column whose types are both created ones are compared
// here by that identity and nothing else; see [pgtypename].

// desiredTypes are the types the desired schema declares, which a column names
// by a string that says nothing about the kind of the type.
type desiredTypes struct {
	// domains indexes the declared domains by folded bare name, for an engine
	// whose type names are not PostgreSQL's.
	domains map[string]domainIdentity
	// declared are all declared types, as [pgtypename.Declared] resolves them.
	// A domain, a composite and a range declared without a schema are in
	// defaultSchema, where the comparison binds them. An enum declared without
	// one is matched to an enum of its name in any schema, and stays without.
	declared pgtypename.Declared
	// defaultSchema is the schema of a type whose current side names none.
	defaultSchema string
}

func desiredTypesOf(desired *schemamodel.Database, semantics identifier.Semantics) desiredTypes {
	types := desiredTypes{domains: desiredDomainIdentities(desired, semantics), defaultSchema: semantics.DefaultSchema}
	if desired == nil {
		return types
	}
	for _, enum := range desired.Enums {
		types.declared = append(types.declared, declaredenum.Declaration(enum.Schema, enum.Name))
	}
	for _, defined := range schemaext.DefinedTypes(desired.FeatureObjects) {
		schema := defined.ID.Schema.Authored()
		if strings.TrimSpace(schema) == "" {
			schema = semantics.DefaultSchema
		}
		types.declared = append(types.declared, pgtypename.Declaration{Schema: schema, Name: defined.ID.Name.Source})
	}
	return types
}

// createdTypeChange compares a column's type by the identity of the created
// types the two sides name. It answers false where that does not decide: one
// side has a built-in type, or a type this comparison knows by no more than a
// word, such as a type name of another engine.
func createdTypeChange(desired schemamodel.Field, current catalog.Column, currentType string, types desiredTypes) (change string, decided bool) {
	held, created := heldTypeRef(current, currentType)
	wanted, declared := types.wantedTypeRef(desired)
	change = difftypes.ChangeText(currentType, strings.TrimSpace(desired.Type))
	if !created && pgtypename.BuiltIn(desired.Type) && pgtypename.Format(desired.Type) == pgtypename.Format(currentType) {
		return "", true
	}
	if !created || wanted == (pgtypename.Ref{}) {
		// A domain is no spelling of the base type its column stores, a type
		// the server spelled as a name is no built-in one, and a declared type
		// is no spelling of one either.
		return change, created && !held.Array && current.FormattedType != "" || current.DomainName != "" || declared
	}
	if held.Schema == "" {
		held.Schema = types.defaultSchema
	}
	sameSchema := wanted.Schema == "" || held.Schema == "" || wanted.Schema == held.Schema
	if sameSchema && wanted.Name == held.Name && wanted.Array == held.Array && strings.EqualFold(wanted.Modifier, held.Modifier) {
		return "", true
	}
	return change, true
}

// typeOfAnotherSchema reports whether declared names the schema of a type and
// current has a created type of another one.
func typeOfAnotherSchema(declared string, current catalog.Column, currentType string) bool {
	held, created := heldTypeRef(current, currentType)
	wanted, parsed := pgtypename.Parse(declared)
	return created && parsed && wanted.Schema != "" && held.Schema != "" && wanted.Schema != held.Schema
}

// heldTypeRef is the created type a current column has, and false where its
// type is a built-in one.
//
// information_schema names a domain in domain_name and any other created type
// in udt_name, each with its schema, and those are the catalog's names: a dot in
// one is part of it. The type of an array column, of a type with a modifier, and
// of a column a document describes is SQL text, read as PostgreSQL reads it.
func heldTypeRef(current catalog.Column, currentType string) (pgtypename.Ref, bool) {
	spelled, parsed := pgtypename.Parse(currentType)
	if current.DomainName != "" {
		schema := current.DomainSchema
		if schema == "" && parsed {
			schema = spelled.Schema
		}
		return pgtypename.Ref{Schema: schema, Name: current.DomainName}, true
	}
	if namedApart(current, currentType) {
		return pgtypename.Ref{Schema: current.UDTSchema, Name: current.UDTName}, true
	}
	if !parsed || pgtypename.BuiltIn(currentType) {
		return pgtypename.Ref{}, false
	}
	if spelled.Schema == "" && current.UDTSchema != "pg_catalog" {
		spelled.Schema = current.UDTSchema
	}
	return spelled, true
}

// namedApart reports whether current gives a created type by the catalog's name
// alone, beside the schema or as the kind information_schema gives such a type.
func namedApart(current catalog.Column, currentType string) bool {
	if current.FormattedType != "" || current.ColumnType != "" || current.UDTName == "" {
		return false
	}
	return strings.EqualFold(current.DataType, "USER-DEFINED") ||
		current.UDTSchema != "" && current.UDTSchema != "pg_catalog" && strings.TrimSpace(currentType) == current.UDTName &&
			!strings.ContainsAny(current.UDTName, `"[(`)
}

// wantedTypeRef is the created type a desired column names, the zero value
// where its type is a built-in one, and whether the desired schema declares it.
func (t desiredTypes) wantedTypeRef(desired schemamodel.Field) (wanted pgtypename.Ref, declared bool) {
	if wanted, declared = t.declared.Resolve(pgtypename.Spelling{Text: desired.Type, SQL: desired.TypeRawSQL}); declared {
		return wanted, true
	}
	wanted, parsed := pgtypename.Parse(desired.Type)
	if !parsed || pgtypename.BuiltIn(desired.Type) {
		return pgtypename.Ref{}, false
	}
	return wanted, false
}
