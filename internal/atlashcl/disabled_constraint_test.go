package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
)

// disabledDocument declares a check and a foreign key on child, with body
// written in each block.
func disabledDocument(body string) []byte {
	return []byte(`schema "dbo" {
}

table "parent" {
  schema = schema.dbo
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}

table "child" {
  schema = schema.dbo
  column "n" {
    type = int
  }
  column "parent_id" {
    type = int
  }
  check "ck_n" {
    expr = "n > 0"
` + body + `
  }
  foreign_key "fk_parent" {
    columns     = [column.parent_id]
    ref_columns = [table.parent.column.id]
` + body + `
  }
}
`)
}

// constraintStates answers each constraint of db as its name and whether it
// is disabled, in the order db holds them.
func constraintStates(db *schemamodel.Database) map[string]bool {
	states := make(map[string]bool, len(db.Constraints))
	for _, constraint := range db.Constraints {
		states[constraint.Name] = constraint.Disabled
	}
	return states
}

// TestParse_DisabledConstraint_HappyPath reads `disabled` on a check and a
// foreign key, which SQL Server writes as NOCHECK CONSTRAINT
// (stokaro/ptah#7359). A key over one column takes it as a constraint of the
// table, since a column's reference has no room for the state; without the
// attribute it stays on its column.
func TestParse_DisabledConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want map[string]bool
	}{
		{name: "disabled", body: "    disabled = true", want: map[string]bool{"ck_n": true, "fk_parent": true}},
		{name: "disabled false", body: "    disabled = false", want: map[string]bool{"ck_n": false}},
		{name: "left out", body: "", want: map[string]bool{"ck_n": false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), disabledDocument(test.body), "schema.hcl")

			c.Assert(err, qt.IsNil)
			c.Assert(constraintStates(db), qt.DeepEquals, test.want)
		})
	}
}

// TestParse_DisabledConstraint_FailurePath refuses a value that is no
// boolean, which would otherwise declare the constraint enabled.
func TestParse_DisabledConstraint_FailurePath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), disabledDocument(`    disabled = "yes"`), "schema.hcl")

	c.Assert(err, qt.ErrorMatches, `(?s).*disabled.*`)
	c.Assert(db, qt.IsNil)
}

// constraintBlockDocument declares a CHECK and a foreign key of child as Ptah
// constraint blocks, the shape a constraint that does not fit its Atlas block
// takes, with body written in each block.
func constraintBlockDocument(body string) []byte {
	return []byte(`schema "dbo" {
}

table "parent" {
  schema = schema.dbo
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}

table "child" {
  schema = schema.dbo
  column "n" {
    type = int
  }
  column "parent_id" {
    type = int
  }
  constraint "ck_n" {
    type    = "CHECK"
    check   = "n > 0"
    comment = "positive"
` + body + `
  }
  constraint "fk_parent" {
    type            = "FOREIGN KEY"
    columns         = ["parent_id"]
    foreign_table   = "dbo.parent"
    foreign_columns = ["id"]
    comment         = "owner"
` + body + `
  }
}
`)
}

// TestParse_DisabledConstraintBlock_HappyPath reads `disabled` on a Ptah
// constraint block, which the HCL writer uses for a CHECK or foreign key that
// carries what its Atlas block cannot, such as a comment. Read back enabled,
// the export of a database plans the enable that the rows refuse.
func TestParse_DisabledConstraintBlock_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want map[string]bool
	}{
		{name: "disabled", body: "    disabled = true", want: map[string]bool{"ck_n": true, "fk_parent": true}},
		{name: "left out", body: "", want: map[string]bool{"ck_n": false, "fk_parent": false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), constraintBlockDocument(test.body), "schema.hcl")

			c.Assert(err, qt.IsNil)
			c.Assert(constraintStates(db), qt.DeepEquals, test.want)
		})
	}
}

// TestParse_DisabledConstraintBlock_FailurePath refuses a value that is no
// boolean in a constraint block.
func TestParse_DisabledConstraintBlock_FailurePath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), constraintBlockDocument(`    disabled = "yes"`), "schema.hcl")

	c.Assert(err, qt.ErrorMatches, `(?s).*disabled.*`)
	c.Assert(db, qt.IsNil)
}
