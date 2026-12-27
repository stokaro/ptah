//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// policyEntities declares the table t with no schema and a security policy
// named policy on it that calls function.
func policyEntities(policy, function string) string {
	return `package t

//ptah:schema:table name="t"
//ptah:schema:rls:policy name="` + policy + `" table="t" using="` + function + `(n)" dialects="sqlserver"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="n" type="INT"
	N int
}
`
}

// sqlServerPolicyBindings lists each security policy of the database at url
// with the table it binds and its predicate.
func sqlServerPolicyBindings(c *qt.C, url string) []string {
	c.Helper()
	return sqlServerColumnTexts(c, url, `
		SELECT CONCAT(OBJECT_SCHEMA_NAME(p.object_id), '.', p.name, ' -> ',
		              OBJECT_SCHEMA_NAME(sp.target_object_id), '.', OBJECT_NAME(sp.target_object_id), ' ', sp.predicate_definition)
		FROM sys.security_policies AS p JOIN sys.security_predicates AS sp ON sp.object_id = p.object_id ORDER BY 1`)
}

// TestSQLServerPolicyOnABareTableConvergesForALoginOutsideDboE2E applies a
// table and its security policy, both written without a schema, as a login
// whose default schema is app or sales. The server puts them there, so the
// second plan is empty, and a changed predicate function alters the held
// predicate. Compared in dbo, the policy is dropped and created on every run.
func TestSQLServerPolicyOnABareTableConvergesForALoginOutsideDboE2E(t *testing.T) {
	tests := []struct{ name, schema, policy, created, altered string }{
		{name: "a schema before dbo", schema: "app", policy: "p", created: "app.p -> app.t ([rls].[fn]([n]))", altered: "app.p -> app.t ([rls].[other]([n]))"},
		{name: "a schema after dbo", schema: "sales", policy: "p", created: "sales.p -> sales.t ([rls].[fn]([n]))", altered: "sales.p -> sales.t ([rls].[other]([n]))"},
		{name: "a policy with a schema", schema: "app", policy: "rls.p", created: "rls.p -> app.t ([rls].[fn]([n]))", altered: "rls.p -> app.t ([rls].[other]([n]))"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := sqlServerTableOf(c, "EXEC('CREATE SCHEMA rls')",
				"EXEC('CREATE FUNCTION rls.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0')",
				"EXEC('CREATE FUNCTION rls.other(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 1')")
			login := sqlServerSchemaLogin(c, admin, test.schema)
			first := sqlServerSources(c, "", policyEntities(test.policy, "rls.fn"))
			second := sqlServerSources(c, "", policyEntities(test.policy, "rls.other"))
			apply := func(sources []string) []string {
				return append([]string{"schema", "apply", "--db-url", login, "--schemas", test.schema + ",rls",
					"--exclude", "rls.*[type=function]", "--auto-approve"}, sources...)
			}

			created := runPtahIn(c, apply(first)...)
			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(sqlServerPolicyBindings(c, admin), qt.DeepEquals, []string{test.created})
			again := runPtahIn(c, apply(first)...)
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			altered := runPtahIn(c, apply(second)...)
			c.Assert(altered.ExitCode, qt.Equals, 0, historyComment(altered))
			c.Assert(altered.Stdout, qt.Not(qt.Contains), "DROP SECURITY POLICY")
			c.Assert(sqlServerPolicyBindings(c, admin), qt.DeepEquals, []string{test.altered})
		})
	}
}
