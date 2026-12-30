package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

func TestPostgresSchemaSpellings(t *testing.T) {
	for _, tc := range []struct {
		name            string
		short, expanded string
	}{
		{"unnamed argument", `function "f" {
   arg { type = integer }
   return = integer
   as = "SELECT $1"
 }`, `function "f" {
   params = "integer"
   return = integer
   as = "SELECT $1"
 }`},
		{"sequence", `sequence "s" { owner = table.t.column.id }`, `sequence "s" { owned_by = table.t.column.id }`},
		{"exclude", `table "t" {
    column "during" { type = tsrange }
    exclude "no_overlap" {
      type = GIST
      on {
        column = column.during
        op = "&&"
      }
    }
 }`, `table "t" {
   column "during" { type = tsrange }
   exclude {
     name = "no_overlap"
     using = GIST
     elements = "during WITH &&"
   }
 }`},
		{"local reference and timing", `table "t" {
   column "id" { type = integer }
   column "parent" { type = integer }
   foreign_key "fk" {
     columns = [column.parent]
     ref_columns = [column.id]
     deferrable = INITIALLY_DEFERRED
   }
 }`, `table "t" {
   column "id" { type = integer }
   column "parent" { type = integer }
   foreign_key "fk" {
     columns = [column.parent]
     ref_columns = [table.t.column.id]
     deferrable = true
     initially = "deferred"
   }
 }`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			opts := atlashcl.Options{Dialect: "postgres", HCL: builtintest.Runtime().HCL()}
			want, err := atlashcl.ParseWithOptions(c.Context(), []byte(tc.expanded), "schema.hcl", opts)
			c.Assert(err, qt.IsNil)
			got, err := atlashcl.ParseWithOptions(c.Context(), []byte(tc.short), "schema.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

func TestPostgresMaterializedIndex(t *testing.T) {
	c := qt.New(t)
	db, err := parseRoles(c, `schema "x" {}
 materialized "m" {
  schema = schema.x
  as = "SELECT 1 AS id"
  index "idx" { columns = [column.id] }
 }`)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].TableName, qt.Equals, "x.m")
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"id"})
}

func TestPostgresPartitionOf(t *testing.T) {
	c := qt.New(t)
	db, err := parseRoles(c, `schema "x" {}
 table "t" {
   schema = schema.x
   column "day" { type = date }
   partition {
     type = RANGE
     columns = [column.day]
   }
 }
 partition "june" {
   schema = schema.x
   of = table.t
   range {
     from = ["2025-06-01"]
     to = ["2025-07-01"]
   }
 }`)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	part, found, err := pgtable.PartitionMemberOf(db.Tables[1].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(part, qt.DeepEquals, &pgtable.PartitionMember{ParentSchema: "x", Parent: "t", Bound: "FOR VALUES FROM ('2025-06-01') TO ('2025-07-01')"})
}
