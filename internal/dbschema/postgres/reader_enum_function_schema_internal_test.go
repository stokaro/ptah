package postgres

// White-box testing required: the fix for stokaro/ptah#933 is that
// readEnumsForSchema and readFunctionsForSchema stamp the schema they were
// asked about onto every row they build, following the same outputSchema
// convention tables, views and domains already follow. Both methods are
// unexported, and the exported ReadSchema path reaches them only through a live
// server, so the schema they stamp has no other observation point in a unit
// test. The value under test is the field, not the SQL, so this file simulates
// only the two result sets those methods read.

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
)

// enumFunctionCatalog answers the two reads this file exercises with one row
// each. The function row keeps its full declaration and overload identity
// observably different so the reader cannot substitute one for the other.
func enumFunctionCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "pg_enum") {
		return dbtest.QueryResult{
			Columns: []string{"enum_name", "enum_value", "type_comment", "rebuild_may_change_access"},
			Rows:    [][]driver.Value{{"color", "r", "", false}},
		}, nil
	}
	if !strings.Contains(query, "pg_get_function_identity_arguments(p.oid)") {
		return dbtest.QueryResult{}, errors.New("function query does not request identity arguments")
	}
	return dbtest.QueryResult{
		Columns: []string{
			"function_name", "parameters", "identity_arguments", "returns", "returns_set", "language",
			"security", "volatility", "body", "comment", "kind", "settings",
			"leakproof", "strict", "parallel",
		},
		Rows: [][]driver.Value{{
			"fn_app", "value integer DEFAULT 1, OUT doubled integer", "integer",
			"integer", false, "sql", "INVOKER", "VOLATILE", " SELECT 2 ", "", "function",
			// A routine that sets nothing: proconfig is NULL, which the query
			// coalesces to the empty string (stokaro/ptah#2356).
			"",
			// The three routine properties at their server defaults.
			false, false, "UNSAFE",
		}},
	}, nil
}

// TestReadEnumsAndFunctionsForSchema_StampTheSchemaTheyWereAskedFor asserts the
// VALUE, not that the field compiles: a reader that left it empty would keep
// every existing test green while `--exclude app.color` went on matching
// nothing. It also pins the declaration/identity split read from PostgreSQL's
// two catalog helpers; a default or OUT argument belongs only to Parameters.
//
// The row shape is the outputSchema convention every other resource follows --
// blank for the connection's own schema, named otherwise -- so both directions
// are asserted here. A reader that stamped the schema unconditionally would
// turn the default-schema rows red; the pre-fix reader turns the non-default
// rows red.
func TestReadEnumsAndFunctionsForSchema_StampTheSchemaTheyWereAskedFor(t *testing.T) {
	wantIdentityArguments := "integer"
	tests := []struct {
		name       string
		schemas    []string
		readSchema string
		want       string
	}{
		{
			name:       "a second schema is named",
			schemas:    []string{"public", "app"},
			readSchema: "app",
			want:       "app",
		},
		{
			name:       "the connection's own schema stays blank",
			schemas:    []string{"public", "app"},
			readSchema: "public",
			want:       "",
		},
		{
			name:       "an unscoped reader leaves every schema blank",
			schemas:    nil,
			readSchema: "app",
			want:       "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, enumFunctionCatalog)
			reader := NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres16())
			reader.SetSchemas(test.schemas)

			enums, err := reader.readEnumsForSchema(t.Context(), test.readSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(enums, qt.HasLen, 1)
			c.Assert(enums[0].Name, qt.Equals, "color")
			c.Assert(enums[0].Schema, qt.Equals, test.want)

			functions, err := reader.readFunctionsForSchema(t.Context(), test.readSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(functions, qt.HasLen, 1)
			c.Assert(functions[0].Name, qt.Equals, "fn_app")
			c.Assert(functions[0].Schema, qt.Equals, test.want)
			c.Assert(functions[0].Parameters, qt.Equals, "value integer DEFAULT 1, OUT doubled integer")
			c.Assert(functions[0].IdentityArguments, qt.DeepEquals, &wantIdentityArguments)
		})
	}
}
