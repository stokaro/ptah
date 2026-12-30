package atlas

// White-box testing required: the command runner seam observes the exact
// DiffOptions assembled at the Cobra boundary without mutating package globals.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasmigrate"
)

func TestMigrateDiffCommand_RoutesDiagnosticsToCobraStderr(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	desiredPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(
		desiredPath,
		[]byte("CREATE TABLE desired (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	called := 0
	cmd := newAtlasMigrateDiffCommandWithRunner(func(
		_ context.Context,
		_ *dbschema.DatabaseConnection,
		opts atlasmigrate.DiffOptions,
	) (migrationwrite.DiffResult, error) {
		called++
		_, err := fmt.Fprint(opts.Diagnostics, "migrate diff diagnostic\n")
		return migrationwrite.DiffResult{Synced: true}, err
	})
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	cmd.SetArgs([]string{
		"--dev-url", "sqlite://" + filepath.Join(dir, "dev.db"),
		"--dir", "file://" + migrationsDir,
		"--to", "file://" + desiredPath,
		"diagnostics",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(called, qt.Equals, 1)
	c.Assert(stderr.String(), qt.Equals, "migrate diff diagnostic\n")
	c.Assert(stdout.String(), qt.Equals,
		"The migration directory is synced with the desired state, no changes to be made\n",
	)
}

func TestMigrateDiffCommand_ProjectLockTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want time.Duration
	}{
		{"from the project", nil, 250 * time.Millisecond},
		{"overridden", []string{"--lock-timeout", "500ms"}, 500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
			c.Assert(os.WriteFile("target.sql", []byte("CREATE TABLE a(id integer);\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("atlas.hcl", []byte("env \"local\" {\n dev=\"sqlite://dev?mode=memory\"\n migration {\n  dir=\"file://migrations\"\n  lock_timeout=\"250ms\"\n }\n}\n"), 0o600), qt.IsNil)
			var timeout time.Duration
			cmd := newAtlasMigrateDiffCommandWithRunner(func(_ context.Context, _ *dbschema.DatabaseConnection, opts atlasmigrate.DiffOptions) (migrationwrite.DiffResult, error) {
				timeout = opts.LockTimeout
				return migrationwrite.DiffResult{Synced: true}, nil
			})
			registerAtlasProjectFlags(cmd.Flags(), &atlasProjectFlagValues{})
			cmd.SetArgs(append([]string{"--env", "local", "--to", "file://target.sql", "probe"}, tc.args...))
			cmd.SetOut(&bytes.Buffer{})
			c.Assert(cmd.Execute(), qt.IsNil)
			c.Assert(timeout, qt.Equals, tc.want)
		})
	}
}
