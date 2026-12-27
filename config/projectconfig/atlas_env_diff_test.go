package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/config/projectconfig"
)

// diffBlock is an unlabeled diff block holding body, indented by indent.
func diffBlock(indent, body string) string {
	return indent + "diff {\n" + body + indent + "}\n"
}

// labeledDiffBlock is a diff block labeled for dialect holding body, indented
// by indent.
func labeledDiffBlock(indent, dialect, body string) string {
	return indent + "diff \"" + dialect + "\" {\n" + body + indent + "}\n"
}

// skipBlock is a skip block setting each name to true, at the depth of a diff
// block indented by indent.
func skipBlock(indent string, names ...string) string {
	body := indent + "  skip {\n"
	for _, name := range names {
		body += indent + "    " + name + " = true\n"
	}
	return body + indent + "  }\n"
}

// concurrentCreateBlock is a concurrent_index block asking for a concurrent
// build, at the depth of a diff block indented by indent.
func concurrentCreateBlock(indent string) string {
	return indent + "  concurrent_index {\n" + indent + "    create = true\n" + indent + "  }\n"
}

// An env's diff block replaces the top-level diff policy the way the community
// binary v1.4.0 reads it. Each row is a project file measured there with
// `schema apply --dry-run` on SQLite, or on PostgreSQL for concurrent_index:
// an env skip block, empty or not, replaces every top-level skip block, labels
// ignored; an env diff block that writes no skip block keeps the top-level
// one; and any env diff block replaces the top-level concurrent_index block.
func TestParseAtlas_EnvDiffBlockReplacesTheTopLevelOne(t *testing.T) {
	set := projectconfig.ConfigBool{Value: true, Set: true}
	tests := []struct {
		name     string
		top      string
		env      string
		dialect  string
		wantSkip projectconfig.DiffSkipConfig
		wantCI   projectconfig.DiffConcurrentIndexConfig
	}{
		{
			name: "an env skip block", dialect: "sqlite",
			top: diffBlock("", skipBlock("", "drop_table")), env: diffBlock("  ", skipBlock("  ", "drop_column")),
			wantSkip: projectconfig.DiffSkipConfig{DropColumn: set},
		},
		{
			name: "an empty env skip block", dialect: "sqlite",
			top: diffBlock("", skipBlock("", "drop_table")), env: diffBlock("  ", skipBlock("  ")),
		},
		{
			name: "an env diff block with no skip block", dialect: "sqlite",
			top: diffBlock("", skipBlock("", "drop_table")), env: diffBlock("  ", ""),
			wantSkip: projectconfig.DiffSkipConfig{DropTable: set},
		},
		{
			name: "no env diff block", dialect: "sqlite",
			top:      diffBlock("", skipBlock("", "drop_table")),
			wantSkip: projectconfig.DiffSkipConfig{DropTable: set},
		},
		{
			name: "a top-level block labeled for the plan's dialect under an env skip block", dialect: "clickhouse",
			top: labeledDiffBlock("", "clickhouse", skipBlock("", "drop_table")), env: diffBlock("  ", skipBlock("  ", "drop_column")),
			wantSkip: projectconfig.DiffSkipConfig{DropColumn: set},
		},
		{
			name: "an env skip block labeled for the plan's dialect", dialect: "sqlite",
			top: diffBlock("", skipBlock("", "drop_table")), env: labeledDiffBlock("  ", "sqlite", skipBlock("  ", "drop_column")),
			wantSkip: projectconfig.DiffSkipConfig{DropColumn: set},
		},
		{
			name: "an empty env skip block labeled for another dialect", dialect: "sqlite",
			top: diffBlock("", skipBlock("", "drop_table")), env: labeledDiffBlock("  ", "clickhouse", skipBlock("  ")),
		},
		{
			name: "a top-level concurrent_index block under an env skip block", dialect: "postgres",
			top: diffBlock("", concurrentCreateBlock("")), env: diffBlock("  ", skipBlock("  ", "drop_column")),
			wantSkip: projectconfig.DiffSkipConfig{DropColumn: set},
		},
		{
			name: "a top-level concurrent_index block under an empty env diff block", dialect: "postgres",
			top: diffBlock("", concurrentCreateBlock("")), env: diffBlock("  ", ""),
		},
		{
			name: "a top-level concurrent_index block and no env diff block", dialect: "postgres",
			top:    diffBlock("", concurrentCreateBlock("")),
			wantCI: projectconfig.DiffConcurrentIndexConfig{Create: set},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := dialectDiffProject(c, test.top, test.env, projectconfig.AtlasLoadOptions{})

			c.Assert(err, qt.IsNil)
			policy := cfg.Diff.ForDialect(test.dialect)
			c.Assert(policy.Skip, qt.CmpEquals(cmpopts.EquateComparable(projectconfig.DiffSkipConfig{})), test.wantSkip)
			c.Assert(policy.ConcurrentIndex, qt.DeepEquals, test.wantCI)
		})
	}
}
