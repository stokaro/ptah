// Package tablelookup resolves structural table references without depending
// on a migration planner.
package tablelookup

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// Declared returns the position in tables of the table reference names: the
// one of that name, in the schema a qualified reference names. It returns -1
// where no table matches, since a reference may name a table the document
// leaves to the database. A reference that is not a table reference is
// refused, and so is one that more than one table matches, naming their
// schemas.
func Declared(tables []schemamodel.Table, reference string) (int, error) {
	ref, ok := tableref.Parse(reference)
	if !ok {
		return -1, fmt.Errorf("%w: %q is not a table reference", ptaherr.ErrInvalidAttributeValue, reference)
	}
	var matches []int
	for i, declared := range tables {
		if declared.Name == ref.Name && (!ref.Qualified || declared.Schema == ref.Schema) {
			matches = append(matches, i)
		}
	}
	switch len(matches) {
	case 0:
		return -1, nil
	case 1:
		return matches[0], nil
	}
	schemas := make([]string, 0, len(matches))
	for _, i := range matches {
		schemas = append(schemas, strconv.Quote(cmp.Or(tables[i].Schema, "(default)")))
	}
	return -1, fmt.Errorf("%w: table %q is declared in schemas %s; name the schema",
		ptaherr.ErrInvalidAttributeValue, reference, strings.Join(schemas, " and "))
}

// Scope is how a target reads the table a foreign key references.
type Scope struct {
	// DefaultSchema is the schema the target creates a table declared
	// without one in, and empty for a dialect with none.
	DefaultSchema string
	// BareInSession reports that the target reads a reference written
	// without a schema along the session's search path, whichever schema
	// holds the referencing table
	// ([descriptor.Schemas.BareReferenceInSessionSchema]).
	BareInSession bool
	// SearchPath is the schemas the session resolves a name without a schema
	// in, in the order it tries them ([identifier.Semantics.SearchPath]).
	// Empty takes DefaultSchema alone.
	SearchPath []string
}

// ScopeOf is the scope of dialect. defaultSchema is the default schema the
// session reported, where the caller read it from a connection; empty takes
// the dialect's fixed one, which is the session's unless the connection
// names another.
func ScopeOf(dialect, defaultSchema string) Scope {
	described, _ := platform.Lookup(dialect)
	return Scope{
		DefaultSchema: cmp.Or(defaultSchema, identifier.ForDialect(dialect).DefaultSchema),
		BareInSession: described.Schemas.BareReferenceInSessionSchema,
	}
}

// SessionScopeOf is [ScopeOf] for the session semantics a connection
// reported, its search path included.
func SessionScopeOf(dialect string, semantics identifier.Semantics) Scope {
	scope := ScopeOf(dialect, semantics.DefaultSchema)
	scope.SearchPath = slices.Clone(semantics.SearchPath)
	return scope
}

// ResolveReference returns the canonical identity of a referenced table when
// the reference can be resolved without guessing: the qualified name of the
// declared table the target reads it as, or else the reference as written.
// It decides which declared table a key depends on, never the text a plan
// writes ([WrittenReference]).
//
// A table declared without a schema and a reference that names
// scope.DefaultSchema are one table: SQL Server creates u in dbo, so
// REFERENCES dbo.u finds it. A table declared in the default schema under
// that name is preferred.
//
// A reference written without a schema is read as the target reads it.
// Where scope.BareInSession holds, that is the first schema of the search
// path that declares the table, a table declared without a schema being of
// the default schema, and no other: SQL Server reads REFERENCES u from a
// table of s1 as dbo.u beside a table s1.u, and a session whose default
// schema is app and holds no u reads it as dbo.u too. Elsewhere the
// referencing table's own schema is looked in first, and then any single
// table of that name.
func ResolveReference(tables []schemamodel.Table, current schemamodel.Table, reference string, scope Scope) string {
	ref, ok := tableref.Parse(reference)
	if !ok {
		return reference
	}
	defaultSchema := scope.DefaultSchema
	if ref.Qualified {
		if resolved, found := declaredInDefaultSchema(tables, ref, defaultSchema); found {
			return resolved
		}
		return schemamodel.QualifyTableName(ref.Schema, ref.Name)
	}
	if scope.BareInSession {
		if resolved, found := alongSearchPath(tables, ref.Name, scope); found {
			return resolved
		}
		return reference
	}

	for _, table := range tables {
		if sameSchema(table.Schema, current.Schema, defaultSchema) && table.Name == ref.Name {
			return table.QualifiedName()
		}
	}

	match := ""
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		if match != "" {
			return reference
		}
		match = table.QualifiedName()
	}
	if match != "" {
		return match
	}
	return reference
}

// WrittenReference is the reference a plan writes for the table reference
// names from current. Where scope.BareInSession holds, it is the reference
// as declared: written without a schema, the target reads it in the
// session's default schema, as it reads the declaration, and written with
// one, it names that schema whatever the session's default is. REFERENCES
// dbo.u stays dbo.u for a table u declared without a schema, since a session
// whose default schema is not dbo creates u elsewhere. Elsewhere it is the
// declared table [ResolveReference] finds.
func WrittenReference(tables []schemamodel.Table, current schemamodel.Table, reference string, scope Scope) string {
	ref, ok := tableref.Parse(reference)
	if !ok || !scope.BareInSession {
		return ResolveReference(tables, current, reference, scope)
	}
	return schemamodel.QualifyTableName(ref.Schema, ref.Name)
}

// SessionSchemaHint is the clause a refusal of reference as naming no
// declared table adds where scope reads a reference without a schema in the
// session's default schema and the document declares a table of that name in
// another schema: it names the qualified reference that reaches that table.
// It is empty otherwise.
func SessionSchemaHint(tables []schemamodel.Table, reference string, scope Scope) string {
	ref, ok := tableref.Parse(reference)
	if !ok || ref.Qualified || !scope.BareInSession {
		return ""
	}
	for _, table := range tables {
		if table.Name == ref.Name && table.Schema != "" && table.Schema != scope.DefaultSchema {
			return fmt.Sprintf("; the target reads a reference without a schema in the session's default schema %s, "+
				"and the schema declares %s in %s: write %s to name it",
				cmp.Or(scope.DefaultSchema, "of the connection"), ref.Name, table.Schema, table.QualifiedName())
		}
	}
	return ""
}

// alongSearchPath finds the declared table named name in the first schema of
// scope's search path that declares one, a table declared without a schema
// being of the default schema.
func alongSearchPath(tables []schemamodel.Table, name string, scope Scope) (string, bool) {
	path := scope.SearchPath
	if len(path) == 0 {
		path = []string{scope.DefaultSchema}
	}
	for _, schema := range path {
		if resolved, found := declaredInDefaultSchema(tables, tableref.Ref{Schema: schema, Name: name, Qualified: true}, scope.DefaultSchema); found {
			return resolved, true
		}
		for _, table := range tables {
			if schema != "" && table.Schema == schema && table.Name == name {
				return table.QualifiedName(), true
			}
		}
	}
	return "", false
}

// declaredInDefaultSchema finds the table a reference qualified with
// defaultSchema names: the one declared in that schema, or else the one
// declared without a schema, which the dialect places there. found is false
// for a reference to another schema and when neither is declared.
func declaredInDefaultSchema(tables []schemamodel.Table, ref tableref.Ref, defaultSchema string) (string, bool) {
	if defaultSchema == "" || ref.Schema != defaultSchema {
		return "", false
	}
	unqualified := ""
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		switch table.Schema {
		case defaultSchema:
			return table.QualifiedName(), true
		case "":
			unqualified = table.QualifiedName()
		}
	}
	return unqualified, unqualified != ""
}

// sameSchema reports whether two declared schemas name one schema, reading
// an empty one as defaultSchema.
func sameSchema(a, b, defaultSchema string) bool {
	if a == b {
		return true
	}
	return defaultSchema != "" && (a == "" && b == defaultSchema || b == "" && a == defaultSchema)
}
