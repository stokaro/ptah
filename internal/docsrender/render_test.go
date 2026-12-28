package docsrender_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/docsrender"
	"ptah.run/internal/schemadoc"
)

func TestMarkdownContentsUseHeadingAnchors(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{Tables: []schemamodel.Table{
		{Name: "order_items"}, {Name: "Kunden Übersicht"}, {Name: "заказы"},
	}}
	result, err := docsrender.Render(db, docsrender.Options{})
	c.Assert(err, qt.IsNil)
	for _, tc := range []struct{ name, slug string }{{"order_items", "order_items"}, {"Kunden Übersicht", "kunden-übersicht"}, {"заказы", "заказы"}} {
		c.Assert(string(result.Data), qt.Contains, "## "+tc.name+"\n")
		c.Assert(string(result.Data), qt.Contains, "- ["+tc.name+"](#"+tc.slug+")")
	}
}

func TestDocumentsDistinguishSchemas(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "users", Schema: "app", StructName: "A"}, {Name: "users", Schema: "audit", StructName: "B"}},
		Fields: []schemamodel.Field{{StructName: "A", Name: "email", Type: "TEXT"}, {StructName: "B", Name: "happened", Type: "TEXT"}},
	}
	md, err := docsrender.Render(db, docsrender.Options{})
	c.Assert(err, qt.IsNil)
	page, err := schemadoc.Render(db, schemadoc.Options{})
	c.Assert(err, qt.IsNil)
	for _, name := range []string{"app.users", "audit.users"} {
		c.Assert(string(md.Data), qt.Contains, "## "+name)
		c.Assert(string(page.Data), qt.Contains, "<h3>"+name+"</h3>")
		c.Assert(string(page.Data), qt.Contains, `<section id="`+strings.ReplaceAll(name, ".", "-")+`"`)
		c.Assert(string(page.Data), qt.Contains, ">"+name+"</text>")
	}
	for _, field := range []string{"email", "happened"} {
		c.Assert(strings.Count(string(md.Data), field), qt.Equals, 1)
		c.Assert(strings.Count(string(page.Data), ">"+field+"</td>"), qt.Equals, 1)
	}
}

func TestDocumentsShowTableConstraintsAndExpressions(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables:  []schemamodel.Table{{Name: "orders", StructName: "Order"}, {Name: "users", StructName: "User"}},
		Fields:  []schemamodel.Field{{StructName: "Order", Name: "gross", Type: "INTEGER", GeneratedExpression: "net + tax"}, {StructName: "User", Name: "id", Type: "INTEGER"}},
		Indexes: []schemamodel.Index{{Name: "paid", StructName: "Order", Fields: []string{"gross"}, Condition: "paid IS TRUE"}},
		Constraints: []schemamodel.Constraint{
			{Name: "fk_p", Table: "orders", Type: "FOREIGN KEY", Columns: []string{"a", "b"}, ForeignTable: "users", ForeignColumns: []string{"id", "no"}, OnDelete: "CASCADE"},
			{Name: "ck", Table: "orders", Type: "CHECK", CheckExpression: "gross != 0"},
			{Name: "uq", Table: "orders", Type: "UNIQUE", Columns: []string{"gross", "a"}},
		},
	}
	md, err := docsrender.Render(db, docsrender.Options{})
	c.Assert(err, qt.IsNil)
	page, err := schemadoc.Render(db, schemadoc.Options{})
	c.Assert(err, qt.IsNil)
	for _, want := range []string{"fk_p FOREIGN KEY (a, b) REFERENCES users (id, no) ON DELETE CASCADE", "ck CHECK (gross != 0)", "uq UNIQUE (gross, a)", "WHERE paid IS TRUE", "GENERATED ALWAYS AS (net + tax)"} {
		c.Assert(string(md.Data), qt.Contains, want)
		c.Assert(string(page.Data), qt.Contains, want)
	}
	c.Assert(string(page.Data), qt.Contains, `marker-end="url(#a)"`)
}

func usersSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users", Comment: "People who can sign in."},
			{StructName: "Post", Name: "posts"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "BIGINT", Primary: true},
			{StructName: "User", Name: "email", Type: "TEXT", Unique: true, Comment: "Login identity."},
			{StructName: "User", Name: "status", Type: "TEXT", Default: "'active'", Nullable: true},
			{StructName: "Post", Name: "author_id", Type: "BIGINT", Foreign: "users(id)"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "User", Name: "idx_users_email", Fields: []string{"email"}, Unique: true},
		},
		Enums: []schemamodel.Enum{{Name: "status", Values: []string{"active", "banned"}}},
	}
}

func TestRenderDocumentsEveryColumnOfEveryTable(t *testing.T) {
	c := qt.New(t)

	result, err := docsrender.Render(usersSchema(), docsrender.Options{})

	c.Assert(err, qt.IsNil)
	doc := string(result.Data)
	// Every column appears, unlike the API targets which project a public
	// shape: documentation that hid a column would describe a schema the
	// reader does not have.
	for _, want := range []string{"| id |", "| email |", "| status |", "| author_id |"} {
		c.Assert(doc, qt.Contains, want)
	}
	c.Assert(doc, qt.Contains, "People who can sign in.")
	c.Assert(doc, qt.Contains, "Login identity.")
	c.Assert(doc, qt.Contains, "FK → users(id)")
	c.Assert(doc, qt.Contains, "`idx_users_email` — unique index on email")
	c.Assert(doc, qt.Contains, "`status` — active, banned")
}

// TestRenderReportsAYAMLDeclaredDefault pins the asymmetry that would otherwise
// document every YAML schema as having no defaults at all.
//
// The Go annotation parser sets DefaultSet beside Default; the YAML loader sets
// only Default. A renderer that required the flag would be correct on one
// source and silently wrong on the other.
func TestRenderReportsADefaultFromEitherSource(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "from_yaml", Type: "TEXT", Default: "'a'"},
			{StructName: "T", Name: "from_go", Type: "TEXT", Default: "'b'", DefaultSet: true},
			{StructName: "T", Name: "empty_on_purpose", Type: "TEXT", DefaultSet: true},
			{StructName: "T", Name: "expression", Type: "TIMESTAMP", DefaultExpr: "now()"},
			{StructName: "T", Name: "none", Type: "TEXT"},
		},
	}

	result, err := docsrender.Render(db, docsrender.Options{})

	c.Assert(err, qt.IsNil)
	doc := string(result.Data)
	c.Assert(doc, qt.Contains, "| from_yaml | TEXT | no | 'a' |")
	c.Assert(doc, qt.Contains, "| from_go | TEXT | no | 'b' |")
	c.Assert(doc, qt.Contains, "| expression | TIMESTAMP | no | now() |")
	// No default and a deliberately empty one both render as the placeholder,
	// because a blank table cell is indistinguishable from a broken row.
	c.Assert(doc, qt.Contains, "| none | TEXT | no | — |")
}

func TestRenderSaysSoWhenTheSelectionMatchesNothing(t *testing.T) {
	c := qt.New(t)

	result, err := docsrender.Render(usersSchema(), docsrender.Options{IncludeTables: []string{"absent"}})

	c.Assert(err, qt.IsNil)
	// An empty document cannot be told apart from "the filter matched none",
	// so it says which one it is and warns.
	c.Assert(string(result.Data), qt.Contains, "No tables are selected.")
	c.Assert(result.Diagnostics, qt.DeepEquals, []string{"no tables matched the selection"})
}

func TestRenderEscapesAPipeRatherThanBreakingTheRow(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "c", Type: "TEXT", Comment: "a | b"}},
	}

	result, err := docsrender.Render(db, docsrender.Options{})

	c.Assert(err, qt.IsNil)
	line := rowFor(string(result.Data), "| c |")
	// An unescaped pipe would split the comment into two cells and shift every
	// column after it.
	c.Assert(line, qt.Contains, `a \| b`)
	c.Assert(strings.Count(line, "|")-strings.Count(line, `\|`), qt.Equals, 7)
}

// rowFor keeps the search out of the test body, which teststyle governs.
func rowFor(document, prefix string) string {
	for line := range strings.SplitSeq(document, "\n") {
		if strings.HasPrefix(line, prefix) {
			return line
		}
	}
	return ""
}

func TestRenderRefusesANilSchema(t *testing.T) {
	c := qt.New(t)

	_, err := docsrender.Render(nil, docsrender.Options{})

	c.Assert(err, qt.ErrorMatches, "schema database is nil")
}

// keyedSchema declares a column-level key without NOT NULL, the shape a SQL
// schema file's `id BIGINT PRIMARY KEY` reads as, and a table whose key is
// declared at table level, beside an ordinary nullable column as the control.
func keyedSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Note", Name: "notes"},
			{StructName: "Membership", Name: "memberships", PrimaryKey: []string{"org_id", "user_id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "Note", Name: "id", Type: "BIGINT", Primary: true, Nullable: true},
			{StructName: "Note", Name: "body", Type: "TEXT", Nullable: true},
			{StructName: "Membership", Name: "org_id", Type: "BIGINT", Nullable: true},
			{StructName: "Membership", Name: "user_id", Type: "BIGINT", Nullable: true},
		},
	}
}

// TestRenderMarksAPrimaryKeyColumnNotNullable holds the Markdown table to the
// rule every export shares: a key column is NOT NULL whatever its own
// declaration says, as the rendered DDL writes it and as the OpenAPI and
// GraphQL exports already said. A key declared at table level marks its
// columns as key columns too.
func TestRenderMarksAPrimaryKeyColumnNotNullable(t *testing.T) {
	c := qt.New(t)

	result, err := docsrender.Render(keyedSchema(), docsrender.Options{})

	c.Assert(err, qt.IsNil)
	doc := string(result.Data)
	c.Assert(doc, qt.Contains, "| id | BIGINT | no | — | PK | — |")
	c.Assert(doc, qt.Contains, "| org_id | BIGINT | no | — | PK | — |")
	c.Assert(doc, qt.Contains, "| user_id | BIGINT | no | — | PK | — |")
	c.Assert(doc, qt.Contains, "| body | TEXT | yes | — | — | — |")
}
