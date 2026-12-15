package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// TestParseAtlas_MigrationDirFileSchemeInAnyCase reads a migration directory
// whose file scheme is written in upper and in mixed case as the directory it
// names, as a URL scheme is read without regard to case.
func TestParseAtlas_MigrationDirFileSchemeInAnyCase(t *testing.T) {
	for _, dir := range []string{"FILE://migrations", "File://migrations"} {
		t.Run(dir, func(t *testing.T) {
			c := qt.New(t)
			raw := []byte(`env "local" {
  url = "sqlite://local.db"
  migration {
    dir = "` + dir + `"
  }
}
`)

			cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Migration.Dir, qt.Equals, "migrations")
		})
	}
}
