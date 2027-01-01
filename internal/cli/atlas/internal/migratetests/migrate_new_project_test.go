package migratetests_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/migration/migrationfile"
)

func TestMigrateNewWithAtlasProjectEnumIdentifiers(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	t.Chdir(root)
	c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join("migrations", "20260101000000_existing.sql"),
		[]byte("CREATE TABLE existing (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	initialSum, sumErr := atlascompat.ComputeSum(os.DirFS("migrations"), migrationfile.DirFormatAtlas)
	c.Assert(sumErr, qt.IsNil)
	c.Assert(
		os.WriteFile(
			filepath.Join("migrations", atlascompat.AtlasSumFileName),
			initialSum.Bytes(),
			0o600,
		),
		qt.IsNil,
	)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  migration {
    dir        = "file://migrations"
    format     = atlas
    exec_order = LINEAR_SKIP
    tx_mode    = "file"
  }
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs([]string{"migrate", "new", "manual_hotfix", "--env", "local"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(output.String(), qt.Equals, "")
	migrations, globErr := filepath.Glob(filepath.Join(root, "migrations", "*_manual_hotfix.sql"))
	c.Assert(globErr, qt.IsNil)
	c.Assert(migrations, qt.HasLen, 1)
	migrationSQL, readErr := os.ReadFile(migrations[0])
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(migrationSQL), qt.Equals, "")
	migrationDir := filepath.Join(root, "migrations")
	gotSum, readErr := os.ReadFile(filepath.Join(migrationDir, atlascompat.AtlasSumFileName))
	c.Assert(readErr, qt.IsNil)
	wantSum, sumErr := atlascompat.ComputeSum(os.DirFS(migrationDir), migrationfile.DirFormatAtlas)
	c.Assert(sumErr, qt.IsNil)
	c.Assert(string(gotSum), qt.Equals, string(wantSum.Bytes()))
}

// writeBareTxModeProject writes a directory and a project whose env names the
// transaction mode without quotes.
func writeBareTxModeProject(c *qt.C) {
	c.Helper()
	c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  migration {
    dir     = "file://migrations"
    tx_mode = none
  }
}
`), 0o600), qt.IsNil)
}

func TestCompatProjectBareTxMode_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	writeBareTxModeProject(c)

	out, err := atlastest.RunCompatOutput("migrate", "hash", "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
}

// The community binary declares no enum for the attribute and refuses the bare
// word, so the strict profile does too.
func TestCompatProjectBareTxMode_FailurePathUnderStrictCompat(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	writeBareTxModeProject(c)
	cmd := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"migrate", "hash", "--env", "local"})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `cannot evaluate atlas\.hcl "tx_mode" at atlas\.hcl:4: .*no variable named "none".*`)
}
