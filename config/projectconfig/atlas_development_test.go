package projectconfig_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/devdocker"
)

type configuredRecorder struct {
	dockerRecorder
	command, volumes []string
	removals         int
}

func (r *configuredRecorder) StartConfigured(ctx context.Context, name, image, port string, env, command, volumes []string) (string, error) {
	r.command, r.volumes = command, volumes
	return r.Start(ctx, name, image, port, env)
}
func (r *configuredRecorder) Remove(context.Context, string) error { r.removals++; return nil }

func TestConfiguredContainer(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "extra.conf")
	c.Assert(os.WriteFile(cfgFile, []byte("max_connections = 40"), 0o600), qt.IsNil)
	cfg, err := parseDockerProject(c, dir, `docker "postgres" "dev" {
 image="postgres:17"
 command=["-c","max_locks_per_transaction=512"]
 init=["CREATE SCHEMA init;"]
 volumes=["extra.conf:/etc/extra.conf"]
 baseline="CREATE SCHEMA lookup;"
 }`, "docker.postgres.dev.url", projectconfig.AtlasLoadOptions{})
	c.Assert(err, qt.IsNil)
	runner := &configuredRecorder{}
	options := runner.options()
	options.Runner = runner
	_, release, err := devdocker.Resolve(t.Context(), cfg.DevURL, options)
	c.Assert(err, qt.IsNil)
	release()
	actual, err := filepath.EvalSymlinks(cfgFile)
	c.Assert(err, qt.IsNil)
	c.Assert(runner.command, qt.DeepEquals, []string{"-c", "max_locks_per_transaction=512"})
	c.Assert(runner.volumes, qt.DeepEquals, []string{actual + ":/etc/extra.conf:ro"})
	c.Assert(runner.baselines, qt.DeepEquals, []string{"CREATE SCHEMA init;", "CREATE SCHEMA lookup;"})
	c.Assert(runner.removals, qt.Equals, 1)
}
func TestContainerInitializationFailure(t *testing.T) {
	c := qt.New(t)
	cfg, err := parseDockerProject(c, t.TempDir(), `docker "postgres" "dev" {
 image="postgres:17"
 init="select missing"
 }`, "docker.postgres.dev.url", projectconfig.AtlasLoadOptions{})
	c.Assert(err, qt.IsNil)
	runner := &configuredRecorder{}
	options := runner.options()
	options.Runner = runner
	failed := errors.New("initialization error")
	options.RunBaseline = func(context.Context, string, string, string) error { return failed }
	_, _, err = devdocker.Resolve(t.Context(), cfg.DevURL, options)
	c.Assert(err, qt.ErrorIs, failed)
	c.Assert(runner.removals, qt.Equals, 1)
}

func TestExistingDevRefusals(t *testing.T) {
	for _, test := range []struct{ name, engine, url, want string }{
		{"engine", "mysql", "mysql://host/db", "mysql"},
		{"mismatch", "postgres", "mysql://host/db", "postgres"},
		{"fragment", "postgres", "postgres://host/db#other", "fragment"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := parseDockerProject(c, t.TempDir(), "dev \""+test.engine+"\" \"ci\" {\n url=\""+test.url+"\"\n baseline=\"CREATE SCHEMA ref;\"\n}", "dev."+test.engine+".ci.url", projectconfig.AtlasLoadOptions{})
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
		})
	}
}
