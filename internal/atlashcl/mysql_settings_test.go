package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
)

func TestMySQLHCLSettingsRoundTrip(t *testing.T) {
	c := qt.New(t)
	opts := atlashcl.Options{HCL: hclext.None(), Dialect: "mysql"}
	src := `schema "app" { collation="latin1_bin" }
table "t" {
 schema=schema.app
 collation="latin1_bin"
 column "n" {
  type=int
  collation="latin1_general_ci"
  default "df_t_n" { as=3 }
 }
 check "n_pos" {
  expr="n > 0"
  enforced=false
 }
}
procedure "p" {
 schema=schema.app
 arg "a" {
  type=varchar(20)
  mode=OUT
  charset="latin1"
 }
 data_access=MODIFIES_SQL_DATA
 as="SET a = 'x'"
}
function "f" {
 schema=schema.app
 return=int
 deterministic=true
 data_access="NO SQL"
 as="RETURN 1"
}
trigger "a" {
 on=table.t
 before { insert=true }
 for="ROW"
 as="SET NEW.n = 1"
}
trigger "b" {
 on=table.t
 before { insert=true }
 for="ROW"
 precedes="a"
 as="SET NEW.n = 2"
}`
	db, err := atlashcl.ParseWithOptions(c.Context(), []byte(src), "test.hcl", opts)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas[0].Collate, qt.Equals, "latin1_bin")
	c.Assert(db.Tables[0].Collate, qt.Equals, "latin1_bin")
	c.Assert(db.Fields[0].Collate, qt.Equals, "latin1_general_ci")
	c.Assert(db.Fields[0].DefaultConstraintName, qt.Equals, "df_t_n")
	c.Assert(db.Fields[0].Default, qt.Equals, "3")
	c.Assert(db.Constraints[0].NotEnforced, qt.IsTrue)
	c.Assert(db.Constraints[0].Disabled, qt.IsFalse)
	c.Assert(db.Functions[1].Parameters, qt.Equals, "out a varchar(20) character set latin1")
	c.Assert(db.Functions[0].Volatility, qt.Equals, "IMMUTABLE")
	out, err := atlashclrender.Render(db, atlashclrender.Options{HCL: hclext.None(), Dialect: "mysql"})
	c.Assert(err, qt.IsNil)
	c.Assert(string(out.Data), qt.Contains, "follows")
	c.Assert(string(out.Data), qt.Contains, "enforced = false")
	next, err := atlashcl.ParseWithOptions(c.Context(), out.Data, "copy.hcl", opts)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.Data))
	access := make(map[string]bool)
	for _, fn := range next.Functions {
		access[fn.DataAccess] = true
	}
	c.Assert(access, qt.DeepEquals, map[string]bool{"MODIFIES SQL DATA": true, "NO SQL": true})
	order := make(map[string]string)
	for _, tr := range next.Triggers {
		order[tr.Name] = tr.Follows
	}
	c.Assert(order, qt.DeepEquals, map[string]string{"a": "b", "b": ""})
}

func TestHCLRefusesLossyAttributes(t *testing.T) {
	tests := []struct{ name, src, why string }{
		{"grant", `permission {
 to=user["api@%"]
 for=table.t
 privileges=[SELECT]
}`, "api@%"},
		{"revoke", `revoke {
 from=user.api
 for=table.t
 privileges=[SELECT]
}`, "user.api"},
		{"membership", `role "r" { member_of=[role.a,user.api] }`, "user.api"},
		{"procedure default", `procedure "p" {
 arg "a" {
  type=int
  default=1
 }
 as="BEGIN END"
}`, "default"},
	}
	for _, test := range tests {
		for _, ignore := range []bool{false, true} {
			t.Run(test.name, func(t *testing.T) {
				c := qt.New(t)
				_, err := atlashcl.ParseWithOptions(c.Context(), []byte(test.src), "bad.hcl", atlashcl.Options{HCL: hclext.None(), Dialect: "postgres", IgnoreUnknownNames: ignore})
				c.Assert(err, qt.IsNotNil)
				c.Assert(err.Error(), qt.Contains, test.why)
				c.Assert(err.Error(), qt.Contains, "bad.hcl:")
			})
		}
	}
}

func TestHCLLongCheckName(t *testing.T) {
	c := qt.New(t)
	name := strings.Repeat("a", 59)
	db, err := atlashcl.ParseWithOptions(c.Context(), []byte(`table "`+name+`" {
 column "qty" { type=int }
 check { expr="qty > 0" }
 check { expr="qty < 9" }
}`), "long.hcl", atlashcl.Options{HCL: hclext.None(), Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(db.Constraints, qt.HasLen, 2)
	c.Assert(db.Constraints[0].Name, qt.HasLen, 63)
	c.Assert(db.Constraints[1].Name, qt.HasLen, 63)
	c.Assert(db.Constraints[0].Name, qt.Not(qt.Equals), db.Constraints[1].Name)
}
