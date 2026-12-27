package mssql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

// answeringView scripts a server that holds one view, with its definition.
func answeringView(definition string) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "OBJECT_DEFINITION(v.object_id)") {
			return dbtest.QueryResult{}, nil
		}
		return dbtest.QueryResult{
			Columns: []string{"schema_name", "view_name", "definition", "is_encrypted"},
			Rows:    [][]driver.Value{{"dbo", "v", definition, int64(0)}},
		}, nil
	}
}

// TestReader_KeepsTheColumnNamesOfAView reads a view created with a column list.
// The names go into its query, where the SQL parser puts those of the same
// statement in a schema file. The header is read as T-SQL, so a bracket inside
// a quoted name opens nothing.
func TestReader_KeepsTheColumnNamesOfAView(t *testing.T) {
	tests := []struct {
		name, definition, want string
		attributes             []string
	}{
		{name: "a column and an expression", definition: "CREATE VIEW dbo.v (n, m) AS SELECT id, id + 1 FROM dbo.t",
			want: "SELECT id AS n, id + 1 AS m FROM dbo.t"},
		{name: "quoted names and an attribute", definition: `CREATE VIEW dbo.v ([my col], "x]y") WITH SCHEMABINDING, view_metadata AS SELECT id AS q, n FROM dbo.t;`,
			want: `SELECT id AS [my col], n AS "x]y" FROM dbo.t`, attributes: []string{"SCHEMABINDING", "VIEW_METADATA"}},
		{name: "a comment in the list", definition: "CREATE VIEW dbo.v (n /* AS (x) */, -- the second, m\n m) AS SELECT id, n FROM dbo.t",
			want: "SELECT id AS n, n AS m FROM dbo.t"},
		{name: "a common table expression", definition: "CREATE VIEW dbo.v (n) AS WITH c AS (SELECT id FROM dbo.t) SELECT id FROM c",
			want: "WITH c AS (SELECT id FROM dbo.t) SELECT id AS n FROM c"},
		{name: "no list", definition: `CREATE VIEW dbo."v]" AS SELECT id FROM dbo.t`, want: "SELECT id FROM dbo.t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringView(test.definition))

			live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

			c.Assert(err, qt.IsNil)
			c.Assert(live.Views, qt.HasLen, 1)
			c.Assert(live.Views[0].Body, qt.Equals, test.want)
			c.Assert(live.Views[0].Attributes, qt.DeepEquals, test.attributes)
			c.Assert(live.UnmodeledObjects, qt.HasLen, 0)
		})
	}
}

// TestReader_NamesAViewWhoseColumnNamesItCannotKeep reads a view that names the
// columns of a star. The names have no item to go on, so the query stays as the
// server holds it, and the read says what SQL written from it loses.
func TestReader_NamesAViewWhoseColumnNamesItCannotKeep(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringView("CREATE VIEW dbo.v (a, b) AS SELECT * FROM dbo.t"))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.Views, qt.HasLen, 1)
	c.Assert(live.Views[0].Body, qt.Equals, "SELECT * FROM dbo.t")
	c.Assert(live.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(live.UnmodeledObjects[0].Kind, qt.Equals, "view column list")
	c.Assert(live.UnmodeledObjects[0].Name, qt.Equals, "v")
	c.Assert(live.UnmodeledObjects[0].Reason, qt.Matches, "Ptah cannot write the names of its column list into its query .*")
}

// TestReader_ReadsTheCheckOptionOfAView takes the clause off the query, which a
// declaration does not hold it in. The same words in a string, and in a
// subquery's hint, are the query's.
func TestReader_ReadsTheCheckOptionOfAView(t *testing.T) {
	tests := []struct{ name, definition, body, option string }{
		{name: "the clause", definition: "CREATE VIEW dbo.v AS SELECT id FROM dbo.t with check /* c */ option;", body: "SELECT id FROM dbo.t", option: "CASCADED"},
		{name: "behind a column list", definition: "CREATE VIEW dbo.v (n) AS SELECT id FROM dbo.t WITH CHECK OPTION", body: "SELECT id AS n FROM dbo.t", option: "CASCADED"},
		{name: "no clause", definition: "CREATE VIEW dbo.v AS SELECT id FROM dbo.t", body: "SELECT id FROM dbo.t", option: "NONE"},
		{name: "a string", definition: "CREATE VIEW dbo.v AS SELECT id FROM dbo.t WHERE s = 'WITH CHECK OPTION'", body: "SELECT id FROM dbo.t WHERE s = 'WITH CHECK OPTION'", option: "NONE"},
		{name: "a quoted name", definition: "CREATE VIEW dbo.v AS SELECT id FROM dbo.t WITH CHECK [OPTION]", body: "SELECT id FROM dbo.t WITH CHECK [OPTION]", option: "NONE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringView(test.definition))

			live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

			c.Assert(err, qt.IsNil)
			c.Assert(live.Views, qt.HasLen, 1)
			c.Assert(live.Views[0].Body, qt.Equals, test.body)
			c.Assert(live.Views[0].CheckOption, qt.Equals, test.option)
		})
	}
}
