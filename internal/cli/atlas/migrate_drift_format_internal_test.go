package atlas

// White-box testing required: the CLI takes a database URL and cannot accept a
// fixed reconciliation plan. SQLite cannot reuse index names across tables.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/migration/migrator"
)

func TestDriftCommandsUseIndexOwner(t *testing.T) {
	c := qt.New(t)
	sqlA := "CREATE INDEX `ix` ON `a` (`id`)"
	sqlB := "DROP INDEX `ix` ON `b`"
	doc := migrationsdrift.Document{
		Dialect: "mysql", Statements: []string{sqlB, sqlA},
		Check: migrator.DriftCheck{Findings: []migrator.DriftFinding{
			{Kind: "missing_index", Table: "a", Object: "a.ix"},
			{Kind: "extra_index", Table: "b", Object: "b.ix"},
		}},
	}
	c.Assert(driftCommands(doc), qt.DeepEquals, [][]string{{sqlA}, {sqlB}})
}
