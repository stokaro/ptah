package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/schemacompare"
)

// The decoded concurrent_index drop value reaches the planning policy.
func TestProjectDiffPolicy_CarriesConcurrentIndexDrop(t *testing.T) {
	tests := []struct {
		name string
		drop projectconfig.ConfigBool
		want schemacompare.DiffPolicy
	}{
		{
			name: "drop requested",
			drop: projectconfig.ConfigBool{Value: true, Set: true},
			want: schemacompare.DiffPolicy{ConcurrentIndexDrop: true},
		},
		{name: "drop explicitly declined", drop: projectconfig.ConfigBool{Set: true}},
		{name: "drop unset"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			var cfg projectconfig.Config
			cfg.Diff.ConcurrentIndex.Drop = tt.drop

			got := atlasschema.ProjectDiffPolicy(cfg)

			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}

// The values each labeled diff block sets reach the planning policy by the name
// the project file gives them and by where it writes them, and a value a block
// does not set is absent, so a plan reads the unlabeled block's in its place.
// A dialect a labeled block lets a table be rebuilt on reaches it too.
func TestProjectDiffPolicy_CarriesTheLabeledPolicy(t *testing.T) {
	c := qt.New(t)
	var cfg projectconfig.Config
	cfg.Diff.Skip.DropColumn = projectconfig.ConfigBool{Value: true, Set: true}
	cfg.Diff.AllowRecreate = map[string]projectconfig.ConfigBool{
		"clickhouse": {Value: true, Set: true},
		"mysql":      {Set: true},
	}
	cfg.Diff.Dialects = map[string]projectconfig.DialectDiffConfig{
		"sqlite": {
			TopLevel: projectconfig.DialectDiffValues{Skip: projectconfig.DiffSkipConfig{DropTable: projectconfig.ConfigBool{Value: true, Set: true}}},
			Env: projectconfig.DialectDiffValues{
				Skip:            projectconfig.DiffSkipConfig{DropIndex: projectconfig.ConfigBool{Set: true}},
				ConcurrentIndex: projectconfig.DiffConcurrentIndexConfig{Create: projectconfig.ConfigBool{Value: true, Set: true}},
			},
			Blocks: []string{"concurrent_index", "skip"},
		},
	}

	got := atlasschema.ProjectDiffPolicy(cfg)

	c.Assert(got, qt.DeepEquals, schemacompare.DiffPolicy{
		SkipChangeKinds:      []planext.ChangeKind{planext.DropColumn},
		TableRebuildDialects: []string{"clickhouse"},
		Dialects: map[string]schemacompare.DialectDiffPolicy{
			"sqlite": {
				TopLevel: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): true},
				Env: schemacompare.DiffSettings{
					schemacompare.SkipSetting(planext.DropIndex): false, schemacompare.ConcurrentIndexCreateSetting: true,
				},
			},
		},
	})
}
