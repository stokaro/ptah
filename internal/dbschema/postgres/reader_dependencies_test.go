package postgres_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// dependencyCatalog answers a full schema read as a database holding
// nothing but the dependency rows given, or the refusal given, and records
// the schemas each dependency query was asked about.
type dependencyCatalog struct {
	rows    [][]driver.Value
	refusal error
	asked   [][]driver.Value
}

func (d *dependencyCatalog) query(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "SELECT EXISTS"):
		return dbtest.QueryResult{Columns: []string{"exists"}, Rows: [][]driver.Value{{true}}}, nil
	case strings.Contains(query, "has_table_privilege"):
		return dbtest.QueryResult{Columns: []string{"has_table_privilege"}, Rows: [][]driver.Value{{false}}}, nil
	case strings.Contains(query, "dependent_namespace"):
		schemas := make([]driver.Value, 0, len(args))
		for _, arg := range args {
			schemas = append(schemas, arg.Value)
		}
		d.asked = append(d.asked, schemas)
		return dbtest.QueryResult{Columns: []string{"a", "b", "c", "d", "e", "f", "g", "h"}, Rows: d.rows}, d.refusal
	default:
		return dbtest.QueryResult{Columns: []string{"a", "b", "c", "d", "e", "f", "g", "h"}}, nil
	}
}

// read reads the schemas public and audit through d as dialect.
func (d *dependencyCatalog) read(c *qt.C, dialect string, caps capability.Capabilities) (*catalog.Database, error) {
	c.Helper()
	db := dbtest.Open(c, d.query)
	reader := postgres.NewPostgreSQLWireReaderWithCapabilities(db.SQL, "public", dialect, caps)
	reader.SetSchemas([]string{"public", "audit"})
	return reader.ReadSchemaContext(c.Context())
}

// The read records what pg_depend says each object of the schemas it reads
// depends on, with the schema each side of an edge gets in the rest of the
// read: none for public, the connection's schema, and audit for audit. An
// empty answer is recorded as such, which a comparison tells apart from a
// read that did not ask.
func TestReadSchemaContext_DependenciesHappyPath(t *testing.T) {
	table := catalog.DependencyObject{Kind: catalog.DependencyTable, Name: "u"}
	domain := catalog.DependencyObject{Kind: catalog.DependencyType, Name: "d2"}
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
		rows    [][]driver.Value
		want    map[catalog.DependencyObject][]catalog.DependencyObject
	}{
		{
			name:    "PostgreSQL",
			dialect: platform.Postgres,
			caps:    capability.Postgres18(),
			rows: [][]driver.Value{
				{"table", "public", "u", "", "function", "audit", "idxfn", "i integer"},
				{"table", "public", "u", "", "sequence", "public", "useq", ""},
				{"type", "public", "d2", "", "type", "public", "d1", ""},
			},
			want: map[catalog.DependencyObject][]catalog.DependencyObject{
				table: {
					{Kind: catalog.DependencyFunction, Schema: "audit", Name: "idxfn", Arguments: "i integer"},
					{Kind: catalog.DependencySequence, Name: "useq"},
				},
				domain: {{Kind: catalog.DependencyType, Name: "d1"}},
			},
		},
		{
			name:    "YugabyteDB",
			dialect: platform.YugabyteDB,
			caps:    capability.YugabyteDB25(),
			rows:    [][]driver.Value{{"table", "audit", "w", "", "type", "audit", "mood", ""}},
			want: map[catalog.DependencyObject][]catalog.DependencyObject{
				{Kind: catalog.DependencyTable, Schema: "audit", Name: "w"}: {{Kind: catalog.DependencyType, Schema: "audit", Name: "mood"}},
			},
		},
		{
			name:    "nothing recorded",
			dialect: platform.Postgres,
			caps:    capability.Postgres18(),
			want:    make(map[catalog.DependencyObject][]catalog.DependencyObject),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := &dependencyCatalog{rows: test.rows}

			schema, err := server.read(c, test.dialect, test.caps)

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Dependencies, qt.DeepEquals, test.want)
			c.Assert(server.asked, qt.DeepEquals, [][]driver.Value{{"public", "audit"}})
		})
	}
}

// CockroachDB's pg_depend records no edge from a table's objects to a
// routine, so the read does not ask, and records nothing rather than an
// empty answer a comparison would trust.
func TestReadSchemaContext_DependenciesNotAskedOfCockroachDB(t *testing.T) {
	c := qt.New(t)
	server := &dependencyCatalog{rows: [][]driver.Value{{"table", "public", "u", "", "function", "public", "f", ""}}}

	schema, err := server.read(c, platform.CockroachDB, capability.CockroachDB26())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Dependencies, qt.IsNil)
	c.Assert(server.asked, qt.IsNil)
}

// A refused dependency query fails the read: a read that went on without it
// would hand a comparison the expressions alone on a server that records
// more.
func TestReadSchemaContext_DependenciesFailurePath(t *testing.T) {
	c := qt.New(t)
	refused := errors.New("ERROR: permission denied for table pg_depend (SQLSTATE 42501)")
	server := &dependencyCatalog{refusal: refused}

	schema, err := server.read(c, platform.Postgres, capability.Postgres18())

	c.Assert(err, qt.ErrorIs, refused)
	c.Assert(err, qt.ErrorMatches, `failed to read dependencies: .*SQLSTATE 42501.*`)
	c.Assert(schema, qt.IsNil)
}
