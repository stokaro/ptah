// Package tablelookup resolves structural table references without depending
// on a migration planner.
package tablelookup

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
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
	// CaseInsensitive reports that the target compares the names of schemas
	// and tables without regard to case when it resolves a reference, as SQL
	// Server does under a case-insensitive catalog collation
	// ([caseInsensitiveCatalog]).
	CaseInsensitive bool
	comparison      identifier.Comparison
}

// ScopeOf is the scope of dialect. defaultSchema is the default schema the
// session reported, where the caller read it from a connection; empty takes
// the dialect's fixed one, which is the session's unless the connection
// names another.
func ScopeOf(dialect, defaultSchema string) Scope {
	offline := identifier.ForDialect(dialect)
	return Scope{
		DefaultSchema:   cmp.Or(defaultSchema, offline.DefaultSchema),
		BareInSession:   bareInSession.Get(dialect),
		CaseInsensitive: caseInsensitiveCatalog(offline),
		comparison:      offline.TableNames,
	}
}

// bareInSession is the descriptor's BareReferenceInSessionSchema of each
// dialect.
var bareInSession = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Schemas.BareReferenceInSessionSchema
})

// SessionScopeOf is [ScopeOf] for the session semantics a connection
// reported, its search path and catalog collation included.
func SessionScopeOf(dialect string, semantics identifier.Semantics) Scope {
	scope := ScopeOf(dialect, semantics.DefaultSchema)
	scope.SearchPath = slices.Clone(semantics.SearchPath)
	if semantics.TableNames != "" {
		scope.CaseInsensitive = caseInsensitiveCatalog(semantics)
		scope.comparison = semantics.TableNames
	}
	return scope
}

// ConnectionScopeOf is the scope of the session a connection says info of its
// server on: [SessionScopeOf] in the schema the connection resolved.
func ConnectionScopeOf(info catalog.ServerInfo) Scope {
	return SessionScopeOf(info.Dialect, info.IdentifierSemantics).In(info.Schema)
}

// In is s for a session whose default schema is schema. A search path that
// does not hold schema is of another session, and s keeps none. An empty
// schema is s itself.
func (s Scope) In(schema string) Scope {
	if schema == "" {
		return s
	}
	s.DefaultSchema = schema
	if !slices.Contains(s.SearchPath, schema) {
		s.SearchPath = nil
	}
	return s
}

// caseInsensitiveCatalog reports a target whose catalog compares names by a
// collation that ignores case: one that compares names under its catalog's
// collation, as SQL Server does, where the collation is not case-sensitive
// (_CS) or binary (_BIN, _BIN2). Where no collation was read, as offline, it
// takes the one SQL Server installs by default, SQL_Latin1_General_CP1_CI_AS,
// which ignores case.
func caseInsensitiveCatalog(semantics identifier.Semantics) bool {
	if semantics.TableNames != identifier.ComparisonCatalogUnknown && semantics.TableNames != identifier.ComparisonCatalogResolved {
		return false
	}
	collation := strings.ToUpper(semantics.CatalogCollation)
	return !strings.Contains(collation, "_CS") && !strings.Contains(collation, "_BIN")
}

// sameName reports whether the target reads a and b, names of schemas or
// tables, as one name.
func (s Scope) sameName(a, b string) bool {
	if s.comparison == identifier.ComparisonASCIIInsensitive {
		return s.comparison.IdentityKey(a) == s.comparison.IdentityKey(b)
	}
	if s.CaseInsensitive {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// path is the schemas s resolves a name without a schema in, in order: the
// search path, or the default schema alone where none was reported.
func (s Scope) path() []string {
	if len(s.SearchPath) == 0 {
		return []string{s.DefaultSchema}
	}
	return s.SearchPath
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
		if resolved, found := declaredInDefaultSchema(tables, ref, scope); found {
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
		if sameSchema(table.Schema, current.Schema, defaultSchema) && scope.sameName(table.Name, ref.Name) {
			return table.QualifiedName()
		}
	}

	match := ""
	for _, table := range tables {
		if !scope.sameName(table.Name, ref.Name) {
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

// RelationReference returns the relation a grant or a trigger written ON
// reference belongs to, where the views of database leave it open:
// [schemamodel.Finalize] keeps a name written without a schema that a declared
// view has, because it knows no session. Any other reference is returned as
// written.
//
// The name keeps its spelling where the session finds one of those views: the
// view v of the default schema is what GRANT ... ON v names beside a table
// other.v, and rights on the view would open the table. Otherwise it is the
// only declared table of that name: beside app.items and a view rep.items, a
// session on public finds no items, and app.items is the one table the author
// can mean.
func RelationReference(database *schemamodel.Database, reference string, scope Scope) string {
	ref, ok := tableref.Parse(reference)
	if !ok || ref.Qualified {
		return reference
	}
	views := viewsNamed(database, ref.Name)
	if len(views) == 0 || slices.ContainsFunc(views, func(view tableref.Ref) bool { return scope.finds(view, ref.Name) }) {
		return reference
	}
	position, err := Declared(database.Tables, reference)
	if err != nil || position < 0 {
		return reference
	}
	return database.Tables[position].QualifiedName()
}

// viewsNamed is the views and the materialized views of database whose own
// name is name in some letter case, whichever schema they are in.
func viewsNamed(database *schemamodel.Database, name string) []tableref.Ref {
	var named []tableref.Ref
	add := func(declared string) {
		if ref, ok := tableref.Parse(declared); ok && strings.EqualFold(ref.Name, name) {
			named = append(named, ref)
		}
	}
	for _, view := range database.Views {
		add(view.Name)
	}
	for _, view := range database.MaterializedViews {
		add(view.Name)
	}
	return named
}

// finds reports whether the session reads name, written without a schema, as
// the declared relation: one declared without a schema, or in a schema the
// session looks in.
func (s Scope) finds(declared tableref.Ref, name string) bool {
	return s.sameName(declared.Name, name) && (!declared.Qualified ||
		slices.ContainsFunc(s.path(), func(schema string) bool { return s.sameName(schema, declared.Schema) }))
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
//
// The clause names the schemas the session resolves the reference in, in
// order: the default schema alone, or the search path a connection reported,
// such as app, dbo for a SQL Server user whose default schema is app.
func SessionSchemaHint(tables []schemamodel.Table, reference string, scope Scope) string {
	ref, ok := tableref.Parse(reference)
	if !ok || ref.Qualified || !scope.BareInSession {
		return ""
	}
	path := scope.path()
	for _, table := range tables {
		if !scope.sameName(table.Name, ref.Name) || table.Schema == "" ||
			slices.ContainsFunc(path, func(schema string) bool { return scope.sameName(schema, table.Schema) }) {
			continue
		}
		where := fmt.Sprintf("in the session's default schema %s", cmp.Or(scope.DefaultSchema, "of the connection"))
		if len(path) > 1 {
			where = "in the schemas of the session's search path, " + strings.Join(path, ", ") + ", in that order"
		}
		return fmt.Sprintf("; the target reads a reference without a schema %s, "+
			"and the schema declares %s in %s: write %s to name it", where, ref.Name, table.Schema, table.QualifiedName())
	}
	return ""
}

// alongSearchPath finds the declared table named name in the first schema of
// scope's search path that declares one, a table declared without a schema
// being of the default schema. Names compare as the target compares them
// ([Scope.CaseInsensitive]).
func alongSearchPath(tables []schemamodel.Table, name string, scope Scope) (string, bool) {
	for _, schema := range scope.path() {
		if resolved, found := declaredInDefaultSchema(tables, tableref.Ref{Schema: schema, Name: name, Qualified: true}, scope); found {
			return resolved, true
		}
		for _, table := range tables {
			if schema != "" && scope.sameName(table.Schema, schema) && scope.sameName(table.Name, name) {
				return table.QualifiedName(), true
			}
		}
	}
	return "", false
}

// declaredInDefaultSchema finds the table a reference qualified with scope's
// default schema names: the one declared in that schema, or else the one
// declared without a schema, which the dialect places there. found is false
// for a reference to another schema and when neither is declared. Names
// compare as the target compares them ([Scope.CaseInsensitive]).
func declaredInDefaultSchema(tables []schemamodel.Table, ref tableref.Ref, scope Scope) (string, bool) {
	defaultSchema := scope.DefaultSchema
	if defaultSchema == "" || !scope.sameName(ref.Schema, defaultSchema) {
		return "", false
	}
	unqualified := ""
	for _, table := range tables {
		if !scope.sameName(table.Name, ref.Name) {
			continue
		}
		switch {
		case table.Schema == "":
			unqualified = table.QualifiedName()
		case scope.sameName(table.Schema, defaultSchema):
			return table.QualifiedName(), true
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
