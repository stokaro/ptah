package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

func TestSQLServerDatabaseUsers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		compat bool
	}{{"native", false}, {"compat", true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			opts := atlashcl.Options{Dialect: "sqlserver", IgnoreUnknownNames: tc.compat, HCL: builtintest.Runtime().HCL()}
			db, err := atlashcl.ParseWithOptions(c.Context(), []byte(`
role "reader" {}
user "app" {
 login_name = "service"
 member_of = [role.reader]
}
user "local" {}
`), "schema.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Roles, qt.HasLen, 3)
			c.Assert(db.Roles[1].DatabaseUser, qt.IsTrue)
			c.Assert(db.Roles[1].LoginName, qt.Equals, "service")
			c.Assert(db.Roles[1].MemberOf, qt.DeepEquals, []string{"reader"})
			stmts, err := builtin.GetOrderedCreateStatements(db, "sqlserver")
			c.Assert(err, qt.IsNil)
			sql := strings.Join(stmts, "\n")
			c.Assert(sql, qt.Contains, "CREATE USER [app] FOR LOGIN [service];")
			c.Assert(sql, qt.Contains, "CREATE USER [local] WITHOUT LOGIN;")
			c.Assert(sql, qt.Contains, "ALTER ROLE [reader] ADD MEMBER [app];")
			read, _, err := sqlschema.Read([]byte(sql), "sqlserver")
			c.Assert(err, qt.IsNil)
			c.Assert(read.Roles, qt.HasLen, 3)
			result, err := atlashclrender.Render(&read, atlashclrender.Options{Dialect: opts.Dialect, HCL: opts.HCL})
			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, `user "app"`)
			c.Assert(string(result.Data), qt.Contains, `login_name`)
			again, err := atlashcl.ParseWithOptions(c.Context(), result.Data, "schema.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(again.Roles, qt.HasLen, 3)
			c.Assert(again.Roles[0].LoginName, qt.Equals, "service")
			c.Assert(again.Roles[0].MemberOf, qt.DeepEquals, []string{"reader"})
		})
	}
}

func TestSQLServerDatabaseUserRequiresLoginIdentity(t *testing.T) {
	c := qt.New(t)
	_, err := atlashcl.ParseWithOptions(c.Context(), []byte(`user "svc" { login_name = "" }`), "schema.hcl", atlashcl.Options{Dialect: "sqlserver", HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.ErrorMatches, "(?s).*login_name requires.*")
	_, _, err = sqlschema.Read([]byte("CREATE USER [svc] WITH PASSWORD = 'ignored';"), "sqlserver")
	c.Assert(err, qt.ErrorMatches, "(?s).*WITHOUT LOGIN or FOR LOGIN.*")
}
