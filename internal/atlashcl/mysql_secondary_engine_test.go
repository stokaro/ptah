package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

// secondaryEngineDocument is the table Atlas documents for MySQL HeatWave: the
// engine as a bare word, and a column kept out of it.
const secondaryEngineDocument = `table "orders" {
  secondary_engine = RAPID
  column "id" {
    type = bigint
  }
  column "note" {
    type      = text
    secondary = false
  }
}
`

func TestParseReadsAMySQLSecondaryEngine(t *testing.T) {
	for _, dialect := range []string{"mysql", ""} {
		t.Run("dialect "+dialect, func(t *testing.T) {
			c := qt.New(t)

			database, err := atlashcl.ParseWithOptions(t.Context(), []byte(secondaryEngineDocument), "schema.hcl",
				atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: dialect})

			c.Assert(err, qt.IsNil)
			c.Assert(database.Tables, qt.HasLen, 1)
			c.Assert(database.Tables[0].Overrides, qt.DeepEquals, map[string]map[string]string{"mysql": {"secondary_engine": "RAPID"}})
			c.Assert(database.Fields, qt.HasLen, 2)
			c.Assert(database.Fields[0].Overrides, qt.HasLen, 0)
			c.Assert(database.Fields[1].Overrides, qt.DeepEquals, map[string]map[string]string{"mysql": {"secondary": "false"}})
		})
	}
}

// MariaDB has neither clause, so its document refuses both by name rather
// than read one that no statement would write.
func TestParseRefusesASecondaryEngineOnMariaDB(t *testing.T) {
	for _, test := range []struct{ name, document, wantErr string }{
		{"the table attribute", "table \"orders\" {\n  secondary_engine = RAPID\n  column \"id\" {\n    type = bigint\n  }\n}\n",
			`.*unsupported table attribute "secondary_engine"`},
		{"the column attribute", "table \"orders\" {\n  column \"id\" {\n    type = bigint\n    secondary = false\n  }\n}\n",
			`.*unsupported column attribute "secondary"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := atlashcl.ParseWithOptions(t.Context(), []byte(test.document), "schema.hcl",
				atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: "mariadb"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestParseRefusesASecondaryThatIsNoBool(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.ParseWithOptions(t.Context(),
		[]byte("table \"orders\" {\n  column \"id\" {\n    type = bigint\n    secondary = \"no\"\n  }\n}\n"), "schema.hcl",
		atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: "mysql"})

	c.Assert(err, qt.ErrorMatches, `.*column attribute "secondary" must be a bool`)
}
