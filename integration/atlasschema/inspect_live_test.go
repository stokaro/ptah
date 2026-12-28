//go:build integration

package atlasschema_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dbtarget"
)

// These cases pin the half of `schema inspect` a single-namespace fixture
// cannot express: which schemas the connection's scope puts in the document.
//
// The two scopes are reached by two URL spellings and both are exercised on
// the SAME database below, because a suite that always pins `search_path`
// cannot fail on realm scope — which is exactly how stokaro/ptah#1257 stayed
// invisible, and how the realm half of stokaro/ptah#1264 reached master.
//
// Every want string was produced by the pinned Atlas community binary v1.3.0
// against PostgreSQL 17 on 2026-08-07, through `--format '{{ json . }}'`, and
// is reproduced byte for byte. The database each row was measured on is named
// on the row.

// inspectLiveMultiSchema is the state that separates the two scopes: one table
// in the connection's own schema and one in a schema the URL never names.
var inspectLiveMultiSchema = []string{
	"CREATE SCHEMA extra",
	"CREATE TABLE public.a (id integer)",
	"CREATE TABLE extra.b (id integer)",
}

func TestInspectLive_ScopeSelectsSchemas(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		query   string
		setup   []string
		schemas []string
		want    string
	}{
		{
			// The issue's headline row. `extra` and its table were absent
			// entirely: the tool described less of the database than it found
			// and said nothing about it.
			name:  "plain URL describes every schema",
			setup: inspectLiveMultiSchema,
			want: `{"schemas":[{"name":"extra","tables":[{"name":"b","columns":[{"name":"id","type":"integer",` +
				`"null":true}]}]},{"name":"public","tables":[{"name":"a","columns":[{"name":"id","type":"integer",` +
				`"null":true}]}],"comment":"standard public schema"}]}`,
		},
		{
			// The control for the row above, on the same state. A URL that
			// pins a schema keeps describing exactly that schema, so the realm
			// fix cannot be a fix that stopped filtering.
			name:  "search_path keeps the document at one schema",
			query: "search_path=public",
			setup: inspectLiveMultiSchema,
			want: `{"schemas":[{"name":"public","tables":[{"name":"a","columns":[{"name":"id","type":"integer",` +
				`"null":true}]}],"comment":"standard public schema"}]}`,
		},
		{
			// An empty database reports the schema it has, at both scopes.
			// Reporting `{}` there breaks anything walking `.schemas` on a
			// database that is merely empty.
			name: "empty database reports its schema at realm scope",
			want: `{"schemas":[{"name":"public","comment":"standard public schema"}]}`,
		},
		{
			name:  "empty database reports its schema at schema scope",
			query: "search_path=public",
			want:  `{"schemas":[{"name":"public","comment":"standard public schema"}]}`,
		},
		{
			// --schema outranks the URL's realm scope.
			name:    "an explicit schema narrows realm scope",
			setup:   inspectLiveMultiSchema,
			schemas: []string{"extra"},
			want: `{"schemas":[{"name":"extra","tables":[{"name":"b","columns":[{"name":"id","type":"integer",` +
				`"null":true}]}]}]}`,
		},
		{
			// The control that stops "an empty database reports its schema"
			// from becoming "every database reports a schema": a selection that
			// matched nothing is an empty document on both implementations.
			name:    "a schema that does not exist stays an empty document",
			setup:   inspectLiveMultiSchema,
			schemas: []string{"nope"},
			want:    `{}`,
		},
		{
			// A schema comment is carried wherever the catalog has one, not
			// only on `public`.
			name: "schema comments are carried",
			setup: []string{
				"CREATE SCHEMA app",
				"COMMENT ON SCHEMA app IS 'app schema comment'",
			},
			schemas: []string{"app"},
			want:    `{"schemas":[{"name":"app","comment":"app schema comment"}]}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := newInspectLiveConnection(c, ctx, test.query, test.setup)

			renderedResult, err := atlasschema.Inspect(ctx, conn, atlasschema.InspectOptions{
				Runtime: must.Must(builtin.New()),
				Format:  "json",
				Schemas: test.schemas,
			})

			c.Assert(err, qt.IsNil)
			rendered := renderedResult.Rendered
			c.Assert(rendered, qt.Equals, test.want)
		})
	}
}

// TestInspectLive_SQLSchemaStatements pins which runs put schema DDL in the SQL
// rendering.
//
// The other two formats describe the schema in every scope, and that is
// deliberate: stokaro/ptah#1264 is about a document that claimed a database had
// no schema at all. The SQL format does not follow, and the split is the pinned
// community binary v1.3.0's own. Counting `CREATE SCHEMA` in
// `--format '{{ sql . }}'` on a PostgreSQL 17.10 database holding `public` and
// `extra`, 2026-08-07:
//
//	plain URL                        2
//	?search_path=public              0
//	--schema public                  1
//	--schema public --schema extra   2
//	MySQL 9.7, connected database    0
//
// So the rule is not "realm scope only" — a named schema is rendered. What that
// binary leaves out is the schema it was merely connected to.
//
// The `search_path` row is the one that can go red. Making the reader describe
// the connected schema, which is what #1264 required, put a
// `CREATE SCHEMA IF NOT EXISTS "public";` and its `COMMENT ON SCHEMA` in front
// of every scoped PostgreSQL script and every MySQL script, where that binary
// emits neither (stokaro/ptah#1275 review).
//
// The MySQL cell has no row here because this package's live PostgreSQL helper
// cannot reach a MySQL server; it travels through the same
// `describesSchemas` branch, which answers from the connected schema on that
// dialect.
func TestInspectLive_SQLSchemaStatements(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		query   string
		schemas []string
		want    int
		wantSQL []string
		notWant []string
	}{
		{
			name:    "plain URL renders every schema it describes",
			want:    2,
			wantSQL: []string{`CREATE SCHEMA IF NOT EXISTS "extra";`},
		},
		{
			name:    "search_path renders no schema statement",
			query:   "search_path=public",
			want:    0,
			notWant: []string{"CREATE SCHEMA", "COMMENT ON SCHEMA"},
		},
		{
			name:    "an explicit schema is rendered",
			schemas: []string{"public"},
			want:    1,
		},
		{
			name:    "two explicit schemas are both rendered",
			schemas: []string{"public", "extra"},
			want:    2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := newInspectLiveConnection(c, ctx, test.query, inspectLiveMultiSchema)

			renderedResult, err := atlasschema.Inspect(ctx, conn, atlasschema.InspectOptions{
				Runtime: must.Must(builtin.New()),
				Format:  "sql",
				Schemas: test.schemas,
			})

			c.Assert(err, qt.IsNil)
			rendered := renderedResult.Rendered
			c.Assert(strings.Count(rendered, "CREATE SCHEMA"), qt.Equals, test.want)
			// The tables are asserted in every row so that a rendering which
			// lost its whole body cannot pass by having zero schema statements.
			c.Assert(rendered, qt.Contains, `CREATE TABLE`)
			for _, want := range test.wantSQL {
				c.Assert(rendered, qt.Contains, want)
			}
			for _, notWant := range test.notWant {
				c.Assert(rendered, qt.Not(qt.Contains), notWant)
			}
		})
	}
}

// TestInspectLive_HCLRealmScope records what the HCL surface does with the same
// two URL forms.
//
// It is the same scope question in the other rendering, and the fix reaches it
// through the same reader: a plain URL now renders a `schema` block for every
// schema, and the tables of a schema the URL never named. Only the blocks this
// issue is about are asserted — the compatibility surface also renders roles
// and permissions the pinned binary does not model, which is Ptah describing
// more of the database and is not what this test is for.
func TestInspectLive_HCLRealmScope(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name    string
		query   string
		want    []string
		notWant []string
	}{
		{
			name: "plain URL renders both schemas and both tables",
			want: []string{
				`schema "extra" {`,
				`schema "public" {`,
				`table "a" {`,
				`table "b" {`,
			},
		},
		{
			name:  "search_path renders only the schema it pins",
			query: "search_path=public",
			want: []string{
				`schema "public" {`,
				`table "a" {`,
			},
			notWant: []string{
				`schema "extra" {`,
				`table "b" {`,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := newInspectLiveConnection(c, ctx, test.query, inspectLiveMultiSchema)

			renderedResult, err := atlasschema.Inspect(ctx, conn, atlasschema.InspectOptions{
				Runtime: must.Must(builtin.New()), Format: "hcl"})

			c.Assert(err, qt.IsNil)
			rendered := renderedResult.Rendered
			for _, block := range test.want {
				c.Assert(rendered, qt.Contains, block)
			}
			for _, block := range test.notWant {
				c.Assert(rendered, qt.Not(qt.Contains), block)
			}
		})
	}
}

// newInspectLiveConnection provisions a throwaway database in the state the
// case is about, so a case that creates schemas and tables cannot disturb any
// other live test sharing the server.
//
// query is appended to the URL and is what selects the scope. Passing "" is the
// plain URL the compatibility documentation uses, and it is a fixture in its
// own right.
//
// setup runs through a separate connection that is closed again before the
// connection under test is opened, which is the real order: the database is
// already in that state when a run reaches it.
func newInspectLiveConnection(
	c *qt.C,
	ctx context.Context,
	query string,
	setup []string,
) *dbschema.DatabaseConnection {
	c.Helper()
	adminURL := requireInspectLiveURL(c)
	admin, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Assert(admin.PingContext(ctx), qt.IsNil)

	name := fmt.Sprintf("ptah_inspect_%d", time.Now().UnixNano())
	nameIdent := pgx.Identifier{name}.Sanitize()
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+nameIdent)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(
			context.WithoutCancel(ctx),
			"DROP DATABASE IF EXISTS "+nameIdent+" WITH (FORCE)",
		)
		c.Check(dropErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})

	parsed, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	parsed.Path = "/" + name
	parsed.RawPath = ""
	applyInspectLiveFixture(c, ctx, parsed.String(), setup)

	parsed.RawQuery = inspectLiveQuery(parsed.RawQuery, query)
	conn, err := dbschema.ConnectToDatabase(ctx, parsed.String())
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

// applyInspectLiveFixture puts the throwaway database into the state under test
// through a connection of its own.
func applyInspectLiveFixture(c *qt.C, ctx context.Context, dbURL string, statements []string) {
	c.Helper()
	if len(statements) == 0 {
		return
	}
	seed, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(seed.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, execErr := seed.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
}

// inspectLiveQuery joins the admin URL's own parameters, such as sslmode, with
// the fixture's.
func inspectLiveQuery(base, extra string) string {
	switch {
	case base == "":
		return extra
	case extra == "":
		return base
	default:
		return base + "&" + extra
	}
}

func requireInspectLiveURL(c *qt.C) string {
	c.Helper()
	// dbtarget answers with the address as configured, and this helper has
	// always handed its callers the postgres:// spelling. The fold stays here
	// rather than moving into the registry, where it would rewrite the address
	// every PostgreSQL consumer receives on the strength of what three
	// integration tests happen to want.
	parsed, err := url.Parse(dbtarget.URL(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	parsed.Scheme = "postgres"
	return parsed.String()
}

func TestInspectLive_PostgresAtlasConstraints(t *testing.T) {
	c := qt.New(t)
	conn := newInspectLiveConnection(c, t.Context(), "search_path=public", []string{
		"CREATE TABLE a(id int PRIMARY KEY,x int CHECK(x>0),y int,CONSTRAINT named CHECK(y<>3),u int UNIQUE)",
		"CREATE TABLE b(z int CONSTRAINT extra CHECK(z>0))",
		"COMMENT ON CONSTRAINT extra ON b IS 'keep this comment'",
	})
	var warnings strings.Builder
	result, err := atlasschema.Inspect(t.Context(), conn, atlasschema.InspectOptions{
		Runtime: must.Must(builtin.New()), Format: "hcl", OmitAtlasRefusedBlocks: true, CompatibilityHCLFraming: true, Diagnostics: &warnings,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Rendered, qt.Contains, `check "a_x_check" {`)
	c.Assert(result.Rendered, qt.Contains, `check "named" {`)
	c.Assert(result.Rendered, qt.Contains, `unique "a_u_key" {`)
	c.Assert(result.Rendered, qt.Contains, "columns = [column.u]")
	c.Assert(result.Rendered, qt.Contains, `constraint "extra" {`)
	c.Assert(result.Rendered, qt.Contains, "keep this comment")
	c.Assert(warnings.String(), qt.Contains, "Atlas ignores")
}
