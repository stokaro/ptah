package projectconfig_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/testutils"
)

func TestParseAtlas_LakebaseToken(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	// #nosec G204 -- The tool and input package are fixed. Only the test output directory varies.
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", filepath.Join(dir, "databricks"+testutils.ExecutableSuffix), "./testdata/lakebase")
	log, err := cmd.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", log))
	t.Setenv("PATH", dir)
	t.Setenv("TEST_LAKEBASE_PROFILE", "")
	t.Setenv("TEST_LAKEBASE_RESULT", "")
	const raw = `
data "databricks_lakebase_token" "db" {
 endpoint = "projects/shop/branches/main/endpoints/primary"
}
env "cloud" {
 url = urluserinfo("postgres://h/app", "alice",data.databricks_lakebase_token.db)
}
env "local" {
 url = "sqlite://app.db"
}
`
	parse := func(input, env string) (string, error) {
		cfg, err := projectconfig.ParseAtlasWithOptions([]byte(input), "atlas.hcl", projectconfig.AtlasLoadOptions{EnvName: env, Context: projectconfig.AllowConfiguredPrograms(t.Context())})
		return cfg.DatabaseURL, err
	}
	_, err = projectconfig.ParseAtlas([]byte(raw), "atlas.hcl", "cloud")
	c.Assert(err, qt.ErrorMatches, ".*runs databricks: .*without permission.*")
	url, err := parse(raw, "cloud")
	c.Assert(err, qt.IsNil)
	c.Assert(url, qt.Equals, "postgres://alice:demo%2Fa+b=@h/app")
	t.Run("named profile", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv("TEST_LAKEBASE_PROFILE", "production")
		got, err := parse(strings.Replace(raw, " endpoint =", " profile = \"production\"\n endpoint =", 1), "cloud")
		c.Assert(err, qt.IsNil)
		c.Assert(got, qt.Equals, url)
	})
	t.Run("masked", func(t *testing.T) {
		c := qt.New(t)
		_, err := parse(strings.Replace(raw, "env \"cloud\" {", "env \"cloud\" {\n dev = file(urlescape(data.databricks_lakebase_token.db))", 1), "cloud")
		c.Assert(err, qt.ErrorMatches, `(?s).*\(sensitive value\).*`)
		c.Assert(err.Error(), qt.Not(qt.Contains), "demo")
	})
	for _, result := range []string{"failure", "invalid"} {
		t.Run(result, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("TEST_LAKEBASE_RESULT", result)
			got, err := parse(raw, "local")
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, "sqlite://app.db")
			_, err = parse(raw, "cloud")
			c.Assert(err, qt.ErrorMatches, ".*Databricks CLI.*")
			c.Assert(err.Error(), qt.Not(qt.Contains), "private-diagnostic")
		})
	}
	_, err = parse(strings.Replace(raw, "projects/shop/branches/main/endpoints/primary", "--help", 1), "cloud")
	c.Assert(err, qt.ErrorMatches, ".*expected a Lakebase endpoint.*")
}
