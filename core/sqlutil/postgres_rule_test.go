package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

func TestSplitStatementsWithoutCommentsForDialect_PostgresRuleActions(t *testing.T) {
	for _, tc := range []struct {
		name string
		rule string
	}{
		{"also", "CREATE RULE r AS ON INSERT TO t DO ALSO (INSERT INTO l VALUES (1); INSERT INTO l VALUES (2))"},
		{"instead", "CREATE OR REPLACE RULE r AS ON INSERT TO t DO INSTEAD (DELETE FROM l; UPDATE l SET a=1;)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			got := sqlutil.SplitStatementsWithoutCommentsForDialect("SELECT 1; "+tc.rule+"; SELECT 2;", "postgres")
			c.Assert(got, qt.DeepEquals, []string{"SELECT 1", tc.rule, "SELECT 2"})
		})
	}
}
