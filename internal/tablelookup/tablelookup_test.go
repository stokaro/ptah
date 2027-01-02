package tablelookup_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
)

// TestResolveReference_HappyPath resolves a reference against the tables a
// document declares. A table declared without a schema sits in the dialect's
// default schema, so a reference that names that schema finds it. Without the
// default schema a SQL Server file that declares u and references dbo.u is
// refused as naming an unknown table (stokaro/ptah#7404).
//
// A bare reference is read as the target reads it. SQL Server and the
// PostgreSQL family read it in the session's default schema, so from a table
// of s2 it finds dbo.u beside s2.u, and nothing where the default schema holds
// no such table. A plan that finds s2.u writes REFERENCES [s2].[u], and the
// next comparison reads the bare declaration as dbo.u (stokaro/ptah#7459).
// Elsewhere the referencing table's own schema is looked in first.
func TestResolveReference_HappyPath(t *testing.T) {
	u := schemamodel.Table{Name: "u"}
	dboU := schemamodel.Table{Schema: "dbo", Name: "u"}
	s2U := schemamodel.Table{Schema: "s2", Name: "u"}
	c := schemamodel.Table{Name: "c"}
	s2C := schemamodel.Table{Schema: "s2", Name: "c"}
	session := tablelookup.Scope{DefaultSchema: "dbo", BareInSession: true}
	own := tablelookup.Scope{DefaultSchema: "dbo"}
	tests := []struct {
		name      string
		tables    []schemamodel.Table
		current   schemamodel.Table
		reference string
		scope     tablelookup.Scope
		want      string
	}{
		{
			name:      "the default schema names a table declared without one",
			tables:    []schemamodel.Table{u, c},
			current:   c,
			reference: "dbo.u",
			scope:     session,
			want:      "u",
		},
		{
			name:      "from a table of another schema",
			tables:    []schemamodel.Table{u, s2C},
			current:   s2C,
			reference: "dbo.u",
			scope:     session,
			want:      "u",
		},
		{
			name:      "a table declared in the default schema is preferred",
			tables:    []schemamodel.Table{dboU, c},
			current:   c,
			reference: "dbo.u",
			scope:     session,
			want:      "dbo.u",
		},
		{
			name:      "a dialect without a default schema keeps the reference",
			tables:    []schemamodel.Table{u, c},
			current:   c,
			reference: "dbo.u",
			scope:     tablelookup.Scope{},
			want:      "dbo.u",
		},
		{
			name:      "another schema keeps the reference",
			tables:    []schemamodel.Table{u, c},
			current:   c,
			reference: "s2.u",
			scope:     session,
			want:      "s2.u",
		},
		{
			name:      "a bare reference from a table without a schema looks in the default schema",
			tables:    []schemamodel.Table{dboU, s2U, c},
			current:   c,
			reference: "u",
			scope:     own,
			want:      "dbo.u",
		},
		{
			name:      "a bare reference two schemas hold stays ambiguous without a default schema",
			tables:    []schemamodel.Table{dboU, s2U, c},
			current:   c,
			reference: "u",
			scope:     tablelookup.Scope{},
			want:      "u",
		},
		{
			name:      "a bare reference from a table of a schema finds that schema's table where the target reads it there",
			tables:    []schemamodel.Table{dboU, s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     own,
			want:      "s2.u",
		},
		{
			name:      "a bare reference from a table of a schema finds the session's table",
			tables:    []schemamodel.Table{dboU, s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     session,
			want:      "dbo.u",
		},
		{
			name:      "a bare reference from a table of a schema finds the table declared without a schema",
			tables:    []schemamodel.Table{u, s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     session,
			want:      "u",
		},
		{
			name:      "a bare reference the session's schema does not hold stays unresolved",
			tables:    []schemamodel.Table{s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     session,
			want:      "u",
		},
		{
			name:      "the session's own default schema",
			tables:    []schemamodel.Table{dboU, s2U, c},
			current:   c,
			reference: "u",
			scope:     tablelookup.Scope{DefaultSchema: "s2", BareInSession: true},
			want:      "s2.u",
		},
		{
			name:      "a later schema of the path, the default one holding no such table",
			tables:    []schemamodel.Table{dboU, s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     tablelookup.Scope{DefaultSchema: "app", BareInSession: true, SearchPath: []string{"app", "dbo"}},
			want:      "dbo.u",
		},
		{
			name:      "the first schema of the path that declares the table",
			tables:    []schemamodel.Table{dboU, s2U, s2C},
			current:   s2C,
			reference: "u",
			scope:     tablelookup.Scope{DefaultSchema: "s2", BareInSession: true, SearchPath: []string{"s2", "dbo"}},
			want:      "s2.u",
		},
		{
			name:      "a table declared without a schema, of the default schema first on the path",
			tables:    []schemamodel.Table{u, dboU, s2C},
			current:   s2C,
			reference: "u",
			scope:     tablelookup.Scope{DefaultSchema: "app", BareInSession: true, SearchPath: []string{"app", "dbo"}},
			want:      "u",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := tablelookup.ResolveReference(test.tables, test.current, test.reference, test.scope)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestWrittenReference writes the reference a plan puts in REFERENCES. Where
// the target reads a bare reference in the session's default schema, the plan
// writes the reference as declared: bare stays bare, so the server reads it
// where it reads the declaration, and dbo.u stays dbo.u, since a session whose
// default schema is not dbo creates a table declared without a schema
// elsewhere (stokaro/ptah#7457, stokaro/ptah#7459). Elsewhere it writes the
// declared table the reference finds.
func TestWrittenReference(t *testing.T) {
	u := schemamodel.Table{Name: "u"}
	s2U := schemamodel.Table{Schema: "s2", Name: "u"}
	s2C := schemamodel.Table{Schema: "s2", Name: "c"}
	tests := []struct {
		name      string
		reference string
		scope     tablelookup.Scope
		want      string
	}{
		{name: "bare, read in the session's schema", reference: "u", scope: tablelookup.Scope{DefaultSchema: "dbo", BareInSession: true}, want: "u"},
		{name: "qualified, read in the session's schema", reference: "dbo.u", scope: tablelookup.Scope{DefaultSchema: "dbo", BareInSession: true}, want: "dbo.u"},
		{name: "bare, read in the table's schema", reference: "u", scope: tablelookup.Scope{DefaultSchema: "dbo"}, want: "s2.u"},
		{name: "qualified with the default schema, read in the table's schema", reference: "dbo.u", scope: tablelookup.Scope{DefaultSchema: "dbo"}, want: "u"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := tablelookup.WrittenReference([]schemamodel.Table{u, s2U, s2C}, s2C, test.reference, test.scope)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestWrittenReference_Oracle writes the references of a document with tables of
// two accounts. Oracle reads a bare name in the schema of the session, the
// connected user's, which holds the tables declared without a schema. Offline
// that schema has no name. A name only another account declares is written with
// the account, so the plan runs as any user.
func TestWrittenReference_Oracle(t *testing.T) {
	bare := schemamodel.Table{Name: "users"}
	named := schemamodel.Table{Schema: "ptah", Name: "users"}
	other := schemamodel.Table{Schema: "app", Name: "users"}
	hr := schemamodel.Table{Schema: "hr", Name: "users"}
	orders := schemamodel.Table{Schema: "app", Name: "orders"}
	notes := schemamodel.Table{Name: "notes"}
	offline := tablelookup.ScopeOf("oracle", "")
	connected := tablelookup.ScopeOf("oracle", "PTAH")
	tests := []struct {
		name      string
		tables    []schemamodel.Table
		current   schemamodel.Table
		reference string
		scope     tablelookup.Scope
		want      string
	}{
		{name: "both declared, offline", tables: []schemamodel.Table{bare, other}, current: orders, reference: "users", scope: offline, want: "users"},
		{name: "both declared, connected", tables: []schemamodel.Table{other, bare}, current: orders, reference: "users", scope: connected, want: "users"},
		{name: "both declared with a schema, connected", tables: []schemamodel.Table{other, named}, current: orders, reference: "users", scope: connected, want: "ptah.users"},
		{name: "the session's alone", tables: []schemamodel.Table{bare}, current: orders, reference: "users", scope: offline, want: "users"},
		{name: "the other account's alone, offline", tables: []schemamodel.Table{other}, current: notes, reference: "users", scope: offline, want: "app.users"},
		{name: "the other account's alone, connected", tables: []schemamodel.Table{other}, current: notes, reference: "users", scope: connected, want: "app.users"},
		{name: "two other accounts', the table's own first", tables: []schemamodel.Table{hr, other}, current: orders, reference: "users", scope: connected, want: "app.users"},
		{name: "two other accounts' and none of the table's", tables: []schemamodel.Table{hr, other}, current: notes, reference: "users", scope: connected, want: "users"},
		{name: "a schema written out", tables: []schemamodel.Table{bare, other}, current: notes, reference: "app.users", scope: offline, want: "app.users"},
		{name: "the session's schema written out", tables: []schemamodel.Table{bare, other}, current: orders, reference: "ptah.users", scope: connected, want: "users"},
		{name: "one schema, written on each table", tables: []schemamodel.Table{named}, current: schemamodel.Table{Schema: "ptah", Name: "orders"}, reference: "users", scope: offline, want: "ptah.users"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := tablelookup.WrittenReference(slices.Concat(test.tables, []schemamodel.Table{test.current}), test.current, test.reference, test.scope)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestResolveReference_CaseInsensitiveCatalog resolves a reference written in
// another case than the declared table. SQL Server under a case-insensitive
// collation, the one it installs by default, reads REFERENCES u as dbo.U, so
// the scope of the dialect, and of a session whose catalog collation ignores
// case, finds U; a case-sensitive or binary collation, and a target that
// compares names as written, find none and keep the reference.
func TestResolveReference_CaseInsensitiveCatalog(t *testing.T) {
	dboU := schemamodel.Table{Schema: "dbo", Name: "U"}
	appT := schemamodel.Table{Schema: "app", Name: "t"}
	withCollation := func(collation string) tablelookup.Scope {
		semantics := identifier.ForSQLServerCatalog(collation)
		semantics.SearchPath = []string{"dbo"}
		return tablelookup.SessionScopeOf("sqlserver", semantics)
	}
	tests := []struct {
		name  string
		scope tablelookup.Scope
		want  string
	}{
		{name: "SQL Server offline", scope: tablelookup.ScopeOf("sqlserver", ""), want: "dbo.U"},
		{name: "a case-insensitive collation", scope: withCollation("SQL_Latin1_General_CP1_CI_AS"), want: "dbo.U"},
		{name: "a case-sensitive collation", scope: withCollation("Latin1_General_CS_AS"), want: "u"},
		{name: "a binary collation", scope: withCollation("Latin1_General_BIN2"), want: "u"},
		{name: "PostgreSQL", scope: tablelookup.Scope{DefaultSchema: "dbo", BareInSession: true}, want: "u"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := tablelookup.ResolveReference([]schemamodel.Table{dboU, appT}, appT, "u", test.scope)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestSessionSchemaHint names the schemas the session reads a reference
// without a schema in: the default schema alone offline, and the search path
// a connection reported, in order, for a SQL Server user whose default schema
// is app. A table in a schema of the path is not hinted at, since the server
// reads the reference as that table.
func TestSessionSchemaHint(t *testing.T) {
	s1U := schemamodel.Table{Schema: "s1", Name: "u"}
	appU := schemamodel.Table{Schema: "app", Name: "u"}
	session := tablelookup.Scope{DefaultSchema: "app", BareInSession: true, SearchPath: []string{"app", "dbo"}}
	tests := []struct {
		name   string
		tables []schemamodel.Table
		scope  tablelookup.Scope
		want   string
	}{
		{
			name: "offline", tables: []schemamodel.Table{s1U}, scope: tablelookup.ScopeOf("sqlserver", ""),
			want: "; the target reads a reference without a schema in the session's default schema dbo, " +
				"and the schema declares u in s1: write s1.u to name it",
		},
		{
			name: "a session's search path", tables: []schemamodel.Table{s1U}, scope: session,
			want: "; the target reads a reference without a schema in the schemas of the session's search path, app, dbo, " +
				"in that order, and the schema declares u in s1: write s1.u to name it",
		},
		{name: "a table on the path", tables: []schemamodel.Table{appU}, scope: session, want: ""},
		{
			name: "a session whose schema has no name", tables: []schemamodel.Table{s1U, appU}, scope: tablelookup.ScopeOf("oracle", ""),
			want: "; the target reads a reference without a schema in the session's default schema, " +
				"and the schema declares u in s1: write s1.u to name it",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(tablelookup.SessionSchemaHint(test.tables, "u", test.scope), qt.Equals, test.want)
		})
	}
}

// TestConnectionScopeOf reads the schema and the search path a connection
// resolved: a path that holds the schema is the session's, one that does not is
// of another session, and a connection that resolved no schema keeps the
// dialect's.
func TestConnectionScopeOf(t *testing.T) {
	path := func(schemas ...string) identifier.Semantics {
		semantics := identifier.ForDialect("postgres")
		semantics.SearchPath = schemas
		return semantics
	}
	tests := []struct {
		name       string
		info       catalog.ServerInfo
		wantSchema string
		wantPath   []string
	}{
		{name: "a schema on the path", info: catalog.ServerInfo{Dialect: "postgres", Schema: "app", IdentifierSemantics: path("app", "rep")},
			wantSchema: "app", wantPath: []string{"app", "rep"}},
		{name: "a schema off the path", info: catalog.ServerInfo{Dialect: "postgres", Schema: "app", IdentifierSemantics: path("public")}, wantSchema: "app"},
		{name: "no schema", info: catalog.ServerInfo{Dialect: "postgres", IdentifierSemantics: path("public")}, wantSchema: "public", wantPath: []string{"public"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scope := tablelookup.ConnectionScopeOf(test.info)

			c.Assert(scope.DefaultSchema, qt.Equals, test.wantSchema)
			c.Assert(scope.SearchPath, qt.DeepEquals, test.wantPath)
		})
	}
}

func TestResolveReference_SQLite(t *testing.T) {
	c := qt.New(t)
	scope := tablelookup.ScopeOf("sqlite", "")
	tables := []schemamodel.Table{{Name: "users"}, {Name: "Übersicht"}}
	c.Assert(tablelookup.ResolveReference(tables, schemamodel.Table{}, "USERS", scope), qt.Equals, "users")
	c.Assert(tablelookup.ResolveReference(tables, schemamodel.Table{}, "übersicht", scope), qt.Equals, "übersicht")
	c.Assert(tablelookup.ResolveReference(tables, schemamodel.Table{}, "missing", scope), qt.Equals, "missing")
}
