package atlashcl_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
)

func TestReadRetainsRenameAttributes(t *testing.T) {
	for _, compatibility := range []bool{false, true} {
		t.Run(fmt.Sprintf("compatibility=%t", compatibility), func(t *testing.T) {
			c := qt.New(t)
			source := []byte(`table "people" {
  renamed_from = "old.People"
  column "email" {
    type = text
    renamed_from = " old e\u0301mail "
  }
}`)
			database, err := atlashcl.ParseWithOptions(c.Context(), source, "schema.hcl",
				atlashcl.Options{HCL: hclext.None(), IgnoreUnknownNames: compatibility})
			c.Assert(err, qt.IsNil)
			c.Assert(database.Tables, qt.HasLen, 1)
			c.Assert(database.Fields, qt.HasLen, 1)
			c.Check(database.Tables[0].RenamedFrom, qt.Equals, "old.People")
			c.Check(database.Fields[0].RenamedFrom, qt.Equals, " old e\u0301mail ")
		})
	}
}

func TestCompatibilityReadRefusesInvalidRenameAttributes(t *testing.T) {
	for _, row := range []struct{ name, expression, match string }{
		{"boolean", "true", "must be a string"},
		{"number", "1", "must be a string"},
		{"null", "null", "must be a string"},
		{"unresolved", "table.old", "must be a string"},
		{"empty", `""`, "must name a nonempty identifier"},
		{"nul", `"old\u0000name"`, "must name a nonempty identifier"},
	} {
		t.Run(row.name, func(t *testing.T) {
			for _, source := range []string{
				"table \"people\" {\n  renamed_from = %s\n  column \"id\" { type = int }\n}",
				"table \"people\" {\n  column \"email\" {\n    type = text\n    renamed_from = %s\n  }\n}",
			} {
				c := qt.New(t)
				_, err := atlashcl.ParseWithOptions(c.Context(), []byte(fmt.Sprintf(source, row.expression)), "schema.hcl",
					atlashcl.Options{HCL: hclext.None(), IgnoreUnknownNames: true})
				c.Check(err, qt.ErrorMatches, `(?s).*renamed_from.*`+row.match+`.*`)
			}
		})
	}
}

func TestCompatibilityReadRefusesMisplacedRenameAttributes(t *testing.T) {
	for _, row := range []struct{ name, source string }{
		{"index", `table "people" {
  column "id" { type = int }
  index "idx_people_id" {
    columns = [column.id]
    renamed_from = "old_index"
  }
}`},
		{"dropped_block", `annotation {
  data {
    renamed_from = "old"
  }
}
`},
		{"top_level", `renamed_from = "old"
table "people" {
  column "id" { type = int }
}`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.ParseWithOptions(c.Context(), []byte(row.source), "schema.hcl",
				atlashcl.Options{HCL: hclext.None(), IgnoreUnknownNames: true})
			c.Assert(err, qt.ErrorMatches, `(?s).*renamed_from is only supported on table and column declarations.*`)
		})
	}
}
