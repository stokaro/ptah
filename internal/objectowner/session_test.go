package objectowner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/objectowner"
)

// TestActsAsARole pins which statements bind the ones after them to one
// session.
func TestActsAsARole(t *testing.T) {
	for _, test := range []struct {
		name       string
		statements []string
		want       bool
	}{
		{name: "a plan that acts as an owner", statements: []string{"CREATE VIEW v AS SELECT 1", `SET ROLE "payroll"`, "RESET ROLE"}, want: true},
		{name: "lower case", statements: []string{"set role payroll"}, want: true},
		{name: "another setting", statements: []string{"SET search_path = app", "SET LOCAL lock_timeout = '1s'"}},
		{name: "a grant that names a role", statements: []string{"GRANT payroll TO deployer", "CREATE ROLE role"}},
		{name: "nothing"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(objectowner.ActsAsARole(test.statements), qt.Equals, test.want)
		})
	}
}
