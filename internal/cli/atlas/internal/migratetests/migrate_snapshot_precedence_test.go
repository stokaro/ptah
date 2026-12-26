package migratetests_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// TestMigrateApplyResolvesBaselineBeforeConnecting refuses a --baseline no
// file of the directory spells with the pinned binary's line, and creates no
// database: the operand names a file, so it is resolved against the captured
// directory before the connection opens.
func TestMigrateApplyResolvesBaselineBeforeConnecting(t *testing.T) {
	c := qt.New(t)
	dir := filepath.Join(t.TempDir(), "migrations")
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "1_a.sql", "CREATE TABLE a (id INTEGER PRIMARY KEY);\n")
	atlastest.WriteAtlasApplyProjectSum(c, dir)
	dbPath := filepath.Join(t.TempDir(), "must-not-exist.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "apply",
		"--url", "sqlite://" + dbPath,
		"--dir", "file://" + dir,
		"--baseline", "invalid",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `baseline version "invalid" not found; .* the version "1"`)
	_, statErr := os.Stat(dbPath)
	c.Assert(statErr, qt.ErrorIs, fs.ErrNotExist)
}

// TestMigrateApplyRefusesTheDirectoryBeforeTheBaseline reports a directory the
// capture refuses before it reads --baseline against it. The pinned binary
// also refuses such a directory first, with a checksum error, and never
// reaches the baseline.
func TestMigrateApplyRefusesTheDirectoryBeforeTheBaseline(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "ATLAS.SUM"), []byte("metadata\n"), 0o600), qt.IsNil)
	dbPath := filepath.Join(dir, "must-not-exist.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "apply",
		"--url", "sqlite://" + dbPath,
		"--dir", "file://" + dir,
		"--baseline", "invalid",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `.*capture migration directory: migration metadata file "ATLAS.SUM" must use canonical name "atlas.sum"`)
	_, statErr := os.Stat(dbPath)
	c.Assert(statErr, qt.ErrorIs, fs.ErrNotExist)
}

// TestMigrateApplyReadsToVersionAfterCapturingNativeDirectory reads
// --to-version after the directory, as it reads --baseline: in a native Atlas
// directory a version is a string a file carries, so invalid can name
// invalid_x.sql and only the directory can refuse it.
func TestMigrateApplyReadsToVersionAfterCapturingNativeDirectory(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "ATLAS.SUM"), []byte("metadata\n"), 0o600), qt.IsNil)
	dbPath := filepath.Join(dir, "must-not-exist.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "apply",
		"--url", "sqlite://" + dbPath,
		"--dir", "file://" + dir,
		"--to-version", "invalid",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `.*capture migration directory: migration metadata file "ATLAS.SUM" must use canonical name "atlas.sum"`)
	_, statErr := os.Stat(dbPath)
	c.Assert(statErr, qt.ErrorIs, fs.ErrNotExist)
}

// TestMigrateStatusAnswersTheDirectoryBeforeTheDatabaseURL pins the measured
// order, which is the reverse of the one the cheaper check suggests.
//
// Requiring `database URL is required` here reads as "the cheaper check answers
// first". Measured on 2026-08-13, the pinned community binary v1.3.0 answers
// `atlas migrate status --dir atlas://remote` with no --url by rejecting the
// DIRECTORY -- `atlas remote directory is not supported by this release` -- so
// the URL does not outrank it there. This verb registers no required-flag check
// for the same reason (cell 9.14 of stokaro/ptah#1235: the binary has none, and
// opens an absent --url as the empty string).
//
// The directory refusal's own wording is a separate divergence and is not
// claimed here; what this pins is which of the two answers.
func TestMigrateStatusAnswersTheDirectoryBeforeTheDatabaseURL(t *testing.T) {
	c := qt.New(t)
	// With a namespace configured this reference would be resolved and pulled,
	// and the run would fail on the registry instead. The row states which run
	// it is rather than inheriting one.
	c.Setenv("PTAH_ATLAS_REGISTRY", "")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "status", "--dir", "atlas://remote"})

	err := cmd.Execute()

	// Still the DIRECTORY, which is what this pins. Its wording changed when
	// the reference became resolvable: what is left to refuse is the missing
	// namespace (stokaro/ptah#1210).
	c.Assert(err, qt.ErrorMatches, `atlas migrate status --dir: .*PTAH_ATLAS_REGISTRY.*`)
}

func TestMigrateLintValidatesDirectoryFormatBeforeDirectoryURL(t *testing.T) {
	c := qt.New(t)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	// --dev-url is supplied because it is now required, and the requirement is a
	// cobra-level one on the community binary too: measured there,
	// `migrate lint --dir-format custom --dir file://nope` with no --dev-url
	// answers `required flag(s) "dev-url" not set`, so the format complaint this
	// test is about only becomes reachable once the flag is present.
	cmd.SetArgs([]string{
		"migrate", "lint",
		"--dir", "atlas://remote",
		"--dir-format", "custom",
		"--dev-url", "sqlite://" + filepath.Join(t.TempDir(), "dev.db"),
	})

	err := cmd.Execute()

	// The format refusal wins over the directory URL, and it now prints the
	// community binary's own wording; the rejected value is still named. See
	// migrate_dir_format_error.go.
	c.Assert(err, qt.ErrorMatches, `unknown dir format "custom"`)
}

// TestMigrateSetCapturesTheDirectoryBeforeTheDatabaseURL pins the measured
// order, which is the reverse of what this test asserted before.
//
// Measured on 2026-08-13 against the same fixture -- a directory holding an
// uppercase ATLAS.SUM and nothing else -- the pinned community binary v1.3.0
// answers `migrate set 1 --dir file://<dir>` with no --url by refusing the
// DIRECTORY (`checksum mismatch`), not by requiring the flag. Ptah reaches the
// same ordering now that this verb's required-flag check is gone, because the
// binary has none: cell 9.14 of stokaro/ptah#1235 measures an absent --url here
// being opened as the empty string and answered
// `sql/sqlclient: missing driver`.
//
// The refusal Ptah prints for this directory is its own canonical-name
// diagnostic rather than the binary's `checksum mismatch`; that wording is a
// separate cell. What this pins is that the directory answers first.
func TestMigrateSetCapturesTheDirectoryBeforeTheDatabaseURL(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "ATLAS.SUM"), []byte("metadata\n"), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "set", "--dir", "file://" + dir, "1"})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches,
		`atlas migrate set --dir: capture migrations directory: migration metadata file "ATLAS.SUM" must use canonical name "atlas.sum"`)
}
