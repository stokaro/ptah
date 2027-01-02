package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// An ASSUME constraint is declared as any constraint of a table is, and becomes
// one of the table's assumptions. None is left among the common constraints,
// which every target compares.
func TestParseSource_AssumeConstraint_HappyPath(t *testing.T) {
	c := qt.New(t)

	db := mustParseSource(c, "events.go", `package test

//ptah:schema:schema name="app" engine="Lazy(60)"
//ptah:schema:table name="events"
//ptah:schema:constraint name="positive" type="ASSUME" check="v > 0"
//ptah:schema:constraint name="small" type="CHECK" check="v < 100"
type Event struct {
	//ptah:schema:field name="v" type="Int32"
	V int32
}
`)
	schemamodel.Finalize(&db)

	c.Assert(db.Schemas, qt.HasLen, 1)
	c.Assert(db.Schemas[0].Engine, qt.Equals, "Lazy(60)")
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Assumptions, qt.DeepEquals, []schemaext.TableAssumption{{Name: "positive", Expression: "v > 0"}})
	c.Assert(db.Constraints, qt.HasLen, 1)
	c.Assert(db.Constraints[0].Name, qt.Equals, "small")
}

func TestParseSource_AssumeConstraint_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, attributes, want string }{
		{"no name", `type="ASSUME" check="v > 0"`, `.*an ASSUME constraint needs a name.*`},
		{"no check", `name="p" type="ASSUME"`, `.*ASSUME constraint "p" needs a condition.*`},
		{"a comment", `name="p" type="ASSUME" check="v > 0" comment="why"`, `.*ASSUME constraint "p" takes a name, a table and a check alone.*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := goschema.ParseSource(noOwners, "events.go", "package test\n\n//ptah:schema:table name=\"events\"\n//ptah:schema:constraint "+test.attributes+
				"\ntype Event struct {\n\t//ptah:schema:field name=\"v\" type=\"Int32\"\n\tV int32\n}\n")
			c.Assert(err, qt.ErrorMatches, `(?s)`+test.want)
		})
	}
}
