package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func TestPostgresDiffPolicyOverrides(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(`diff {
   not_null { lock_safe = true }
   materialized {
     lock_safe = true
     with_no_data = true
   }
 }
 diff "postgres" {
   materialized { with_no_data = false }
   not_null { lock_safe = false }
 }
 env "dev" {
 }`), "atlas.hcl", "dev")
	c.Assert(err, qt.IsNil)
	enabled := projectconfig.ConfigBool{Set: true, Value: true}
	disabled := projectconfig.ConfigBool{Set: true}
	c.Assert(cfg.Diff.ForDialect("postgres").Postgres, qt.Equals, projectconfig.PostgresDiff{
		MaterializedWithNoData: disabled, MaterializedLockSafe: enabled, NotNullLockSafe: disabled,
	})
	cfg, err = projectconfig.LoadPtahFile(writeOnlineAlterConfig(c, t, "diff:\n  materialized_lock_safe: true\n"), "")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Diff.Postgres.MaterializedLockSafe, qt.Equals, enabled)
}

func TestPostgresDiffPolicyInvalid(t *testing.T) {
	c := qt.New(t)
	_, err := projectconfig.ParseAtlas([]byte(`diff {
   not_null { lock_safe = 7 }
 }`), "atlas.hcl", "")
	c.Assert(err, qt.IsNotNil)
}
