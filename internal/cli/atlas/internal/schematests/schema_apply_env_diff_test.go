package schematests_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// keepWithoutA is the desired schema of [otherDialectSkipProject] without the
// table old and without the column keep.a: a plan holds a DROP TABLE and a
// DROP COLUMN.
const keepWithoutA = "CREATE TABLE keep (id INTEGER PRIMARY KEY);\n"

// An env's skip block replaces the top-level skip block, labels ignored, and an
// env diff block that writes no skip block keeps it. Each row is a project
// file measured with `schema apply --dry-run` on the community binary v1.4.0
// over the same SQLite database: it drops old exactly where wantOld is 0, and
// keep.a exactly where wantColumns is 1. A key-by-key merge of the two levels
// keeps the top-level drop_table = true under the env's skip block, and the
// labeled row is refused as a policy for another dialect.
func TestSchemaApplyEnvDiffBlockReplacesTheTopLevelSkipBlock(t *testing.T) {
	topDropTable := "diff {\n  skip {\n    drop_table = true\n  }\n}\n"
	tests := []struct {
		name        string
		top         string
		env         string
		wantOld     int
		wantColumns int
	}{
		{
			name: "an env skip block", top: topDropTable,
			env:     "  diff {\n    skip {\n      drop_column = true\n    }\n  }\n",
			wantOld: 0, wantColumns: 2,
		},
		{
			name: "an empty env skip block", top: topDropTable,
			env:     "  diff {\n    skip {\n    }\n  }\n",
			wantOld: 0, wantColumns: 1,
		},
		{
			name: "an env diff block with no skip block", top: topDropTable,
			env:     "  diff {\n  }\n",
			wantOld: 1, wantColumns: 1,
		},
		{
			name:    "a top-level block labeled for another dialect under an env skip block",
			top:     "diff \"clickhouse\" {\n  skip {\n    drop_table = true\n  }\n}\n",
			env:     "  diff {\n    skip {\n      drop_column = true\n    }\n  }\n",
			wantOld: 0, wantColumns: 2,
		},
		{
			name: "an env skip block labeled for the plan's dialect", top: topDropTable,
			env:     "  diff \"sqlite\" {\n    skip {\n      drop_column = true\n    }\n  }\n",
			wantOld: 0, wantColumns: 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			atlastest.AllowSchemaApplyWithoutDevURL(t)
			c := qt.New(t)
			dbPath := otherDialectSkipProject(c, test.top, test.env, keepWithoutA)

			_, stderr, err := atlastest.RunCompatStreams(c, "schema", "apply", "--env", "local", "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "old"), qt.Equals, test.wantOld)
			c.Assert(atlastest.SqliteQueryInt(c, dbPath, "SELECT count(*) FROM pragma_table_info('keep')"), qt.Equals, test.wantColumns)
		})
	}
}
