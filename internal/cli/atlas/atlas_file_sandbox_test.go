// One of the three escape shapes here is a symbolic link, and creating one on
// Windows needs a privilege an ordinary CI account does not have.
//go:build !windows

package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
)

// The compat surface half of the atlas.hcl file() sandbox (stokaro/ptah#1042).
//
// `ptah-compat` is the surface a CI pipeline runs, and it builds the sandbox's
// filesystem in its own place -- internal/cli/atlas/project_config.go opens the config
// directory through pathguard, not through the loader in config/projectconfig.
// A fix proven only at the library would leave this branch unmeasured, which is
// how the same class of gap has shipped here before.
//
// The community binary reads all three of these and exits 0; that half is
// pinned by TestOracleReadsFilesOutsideTheAtlasHCLDirectory in
// config/projectconfig.

const compatOutsideMarker = "PTAH-1042-COMPAT-SECRET"

func TestCompatCommand_AtlasHCLFileSandbox(t *testing.T) {
	tests := []struct {
		name string
		// argument builds the file() operand the config will carry. It asserts
		// nothing: the escape shapes differ in how they are spelled, not in what
		// the command is expected to do with them.
		argument func(dir, outside string) (string, error)
		err      string
	}{
		{
			name:     "absolute path",
			argument: compatAbsoluteArgument,
			err:      `.*absolute paths are not supported: .*compat-secret\.txt: atlas\.hcl file\(\) and fileset\(\) read only inside the directory holding atlas\.hcl; pass a value from outside it through getenv\(\).*`,
		},
		{
			name:     "parent traversal",
			argument: compatTraversalArgument,
			err:      `.*path escapes atlas\.hcl directory: \.\./compat-secret\.txt: atlas\.hcl file\(\) and fileset\(\).*`,
		},
		{
			name:     "symbolic link out of the directory",
			argument: compatSymlinkArgument,
			err:      `.*path escapes atlas\.hcl directory: secret\.link: secret\.link is a symbolic link pointing outside it.*`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			base := t.TempDir()
			dir := filepath.Join(base, "project")
			c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
			outside := filepath.Join(base, "compat-secret.txt")
			c.Assert(os.WriteFile(outside, []byte(compatOutsideMarker), 0o600), qt.IsNil)
			argument, argumentErr := tt.argument(dir, outside)
			c.Assert(argumentErr, qt.IsNil)
			writeCompatSandboxConfig(c, dir, argument)
			t.Chdir(dir)

			cmd := atlas.NewCompatCommand("atlas")
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs([]string{"migrate", "status", "--env", "local"})

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, tt.err)
			c.Assert(err.Error(), qt.Not(qt.Contains), compatOutsideMarker)
			c.Assert(out.String(), qt.Not(qt.Contains), compatOutsideMarker)
		})
	}
}

// The control: the same command, the same shape, a file that lives inside the
// config directory. It reads, so the rows above measure where the path goes
// rather than whether `migrate status --env local` runs at all.
func TestCompatCommand_AtlasHCLFileReadsInsideTheConfigDirectory(t *testing.T) {
	c := qt.New(t)

	base := t.TempDir()
	dir := filepath.Join(base, "project")
	c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(base, "compat-secret.txt"), []byte(compatOutsideMarker), 0o600), qt.IsNil)
	dbPath := filepath.Join(dir, "sandbox.db")
	c.Assert(os.WriteFile(filepath.Join(dir, "url.txt"), []byte("sqlite://"+dbPath), 0o600), qt.IsNil)
	writeCompatSandboxConfig(c, dir, "url.txt")
	t.Chdir(dir)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "status", "--env", "local"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, "Migration Status: OK")
}

// The project file itself may not be a link out of its directory. An empty
// PTAH_ENV makes the command list the envs of the file before it selects one,
// which is a second way to read it.
func TestCompatCommand_ProjectFileLinkOutOfItsDirectory(t *testing.T) {
	for _, tt := range []struct {
		name string
		env  string
		args []string
	}{
		{name: "selected env", env: "local", args: []string{"migrate", "status"}},
		{name: "empty env variable", env: "", args: []string{"migrate", "status"}},
		{name: "empty env variable of a forwarding command", env: "", args: []string{"migrate", "down"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			base := t.TempDir()
			dir := filepath.Join(base, "project")
			c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(base, "shared.hcl"), []byte(compatOutsideMarker+" x\n"), 0o600), qt.IsNil)
			c.Assert(os.Symlink("../shared.hcl", filepath.Join(dir, "atlas.hcl")), qt.IsNil)
			t.Chdir(dir)
			t.Setenv("PTAH_ENV", tt.env)

			cmd := atlas.NewCompatCommand("atlas")
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(tt.args)

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches,
				`failed to read atlas config atlas\.hcl: atlas\.hcl is a symbolic link, and Ptah follows a link .*`)
			c.Assert(out.String(), qt.Not(qt.Contains), compatOutsideMarker)
		})
	}
}

// An empty PTAH_ENV beside such a link stops a command that does not use the
// project file only where the file behind the link declares an env, the one the
// variable could have been meant to name. Nothing of the file is printed.
func TestCompatCommand_EmptyEnvBesideAProjectFileLink(t *testing.T) {
	run := func(c *qt.C, target string) (string, error) {
		base := c.TempDir()
		dir := filepath.Join(base, "project")
		c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(base, "shared.hcl"), []byte(target), 0o600), qt.IsNil)
		c.Assert(os.Symlink("../shared.hcl", filepath.Join(dir, "atlas.hcl")), qt.IsNil)
		t.Chdir(dir)
		t.Setenv("PTAH_ENV", "")
		cmd := atlas.NewCompatCommand("atlas")
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs([]string{"schema", "inspect", "-u", "sqlite://y.db"})
		err := cmd.Execute()
		return out.String(), err
	}

	t.Run("no env", func(t *testing.T) {
		c := qt.New(t)
		out, err := run(c, "variable \"x\" {}\n")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, `schema "main"`)
	})
	t.Run("an env", func(t *testing.T) {
		c := qt.New(t)
		out, err := run(c, "env \"secret-name\" {}\n")
		c.Assert(err, qt.ErrorMatches, `failed to read atlas config atlas\.hcl: atlas\.hcl is a symbolic link, and .*`)
		c.Assert(out, qt.Not(qt.Contains), "secret-name")
	})
}

func writeCompatSandboxConfig(c *qt.C, dir, argument string) {
	c.Helper()

	body := "env \"local\" {\n  url = file(\"" + argument + "\")\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n"
	c.Assert(os.MkdirAll(filepath.Join(dir, "migrations"), 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(body), 0o600), qt.IsNil)
}

func compatAbsoluteArgument(_, outside string) (string, error) {
	return outside, nil
}

func compatTraversalArgument(_, outside string) (string, error) {
	return "../" + filepath.Base(outside), nil
}

func compatSymlinkArgument(dir, outside string) (string, error) {
	return "secret.link", os.Symlink(outside, filepath.Join(dir, "secret.link"))
}
