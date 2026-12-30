package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

func TestPostgresUserLogin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		compat bool
	}{{"native", false}, {"compat", true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.ParseWithOptions(c.Context(), []byte(`
 variable "p" {
   type = string
   default = "value"
 }
 role "reader" {}
 user "app" {
   password = var.p
   member_of = [role.reader]
 }
 role "worker" {
   membership { role = user["app"] }
 }
 permission {
   privileges = [SELECT]
   for = table.books
   to = user.app
 }
 `), "schema.hcl", atlashcl.Options{Dialect: "postgres", IgnoreUnknownNames: tc.compat, HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Roles, qt.HasLen, 3)
			c.Assert(db.Roles[0].Login, qt.IsFalse)
			c.Assert(db.Roles[1].Login, qt.IsTrue)
			c.Assert(db.Roles[1].Password, qt.Equals, "value")
			c.Assert(db.Roles[1].MemberOf, qt.DeepEquals, []string{"reader"})
			c.Assert(db.Roles[2].MemberOf, qt.DeepEquals, []string{"app"})
			c.Assert(db.Grants[0].Role, qt.Equals, "app")
		})
	}
}
