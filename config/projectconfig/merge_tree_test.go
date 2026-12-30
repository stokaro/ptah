package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func TestMergeTreeDiffPolicy(t *testing.T) {
	c := qt.New(t)
	cfg, err := dialectDiffProject(c, `diff "clickhouse" {
 cluster { name="{cluster}" }
 materialize_index=true
 }`, `diff "ch" {
 materialize_index=false
 }
 `, projectconfig.AtlasLoadOptions{})
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.IgnoredConstructs, qt.HasLen, 0)
	c.Assert(cfg.Diff.MergeTree.Cluster, qt.Equals, "{cluster}")
	c.Assert(cfg.Diff.MergeTree.MaterializeIndex, qt.Equals, projectconfig.ConfigBool{Set: true})
}

func TestMergeTreeDiffPolicy_FailurePath(t *testing.T) {
	for _, tc := range []struct{ name, dialect, policy string }{
		{"name", "clickhouse", `cluster { name="bad; name" }`},
		{"missing", "clickhouse", `cluster {}`},
		{"other", "postgres", `cluster { name="prod" }`},
		{"unknown attribute", "clickhouse", `cluster { timeout="1" }`},
		{"wrong type", "clickhouse", `materialize_index="always"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := dialectDiffProject(c, "diff \""+tc.dialect+"\" {\n"+tc.policy+"\n}\n", "", projectconfig.AtlasLoadOptions{})
			c.Assert(err, qt.IsNotNil)
		})
	}
}
