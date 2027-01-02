package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// An ASSUME constraint is written among the constraints of a document and
// becomes one of its table's assumptions.
func TestParse_AssumeConstraint_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := yamlschema.Parse(t.Context(), yamlext.None(), []byte(`tables:
  events:
    columns:
      v: {type: Int32}
    constraints:
      positive: {type: assume, check: v > 0}
      small: {type: CHECK, check: v < 100}
`))

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Assumptions, qt.DeepEquals, []schemaext.TableAssumption{{Name: "positive", Expression: "v > 0"}})
	c.Assert(db.Constraints, qt.HasLen, 1)
	c.Assert(db.Constraints[0].Name, qt.Equals, "small")
}

func TestParse_AssumeConstraint_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, constraint, want string }{
		{"no check", "{type: ASSUME}", `.*ASSUME constraint "positive" needs a condition.*`},
		{"columns", "{type: ASSUME, check: v > 0, columns: [v]}", `.*constraint "positive" of type ASSUME takes a name, a table and a check alone.*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := yamlschema.Parse(t.Context(), yamlext.None(), []byte("tables:\n  events:\n    columns:\n      v: {type: Int32}\n    constraints:\n      positive: "+test.constraint+"\n"))
			c.Assert(err, qt.ErrorMatches, `(?s)`+test.want)
		})
	}
}
