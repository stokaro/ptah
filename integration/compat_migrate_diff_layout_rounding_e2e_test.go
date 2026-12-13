//go:build integration

package integration_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// compatRoundingLayouts are the foreign layouts `migrate diff` writes and
// `migrate apply` reads through ?format=.
var compatRoundingLayouts = []string{"goose", "golang-migrate", "flyway", "dbmate", "liquibase"}

// diffLayoutVersions writes the migration of postgresRounding.before into a
// new directory of format and applies it to target, runs insert there, and
// writes the migration to postgresRounding.after. It answers the directory URL
// and the bytes of atlas.sum the second diff wrote.
func diffLayoutVersions(c *qt.C, target, format, insert string) (dirURL string, sum []byte) {
	c.Helper()
	dir := c.TempDir()
	dirURL = "file://" + filepath.ToSlash(dir) + "?format=" + format
	first := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "diff", "--dir", dirURL,
		"--to", sqlServerCompatSchemaFile(c, postgresRounding.before), "--dev-url", postgresScratch(c), "first")
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply", "--dir", dirURL, "--url", target)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	_, err := connectDevDialect(c, target).ExecContext(c.Context(), insert)
	c.Assert(err, qt.IsNil)
	time.Sleep(time.Second) // the version is a timestamp in seconds, and two files may not share one
	second := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "diff", "--dir", dirURL,
		"--to", sqlServerCompatSchemaFile(c, postgresRounding.after), "--dev-url", postgresScratch(c), "second")
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	sum, err = os.ReadFile(filepath.Join(dir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
	return dirURL, sum
}

// TestCompatMigrateApplyRefusesARoundingDiffedInAForeignLayout_FailurePath
// writes, in each foreign layout, the migration that puts numeric(8,3) under
// numeric(8,1) on PostgreSQL over a row holding 1.234, and applies it. The file
// carries the rounding check, so `migrate apply` refuses before the
// conversion and keeps the column. atlas.sum covers the file as written:
// `migrate hash` writes the same sum. Written without the check, the apply
// exited 0 and the value read 1.2 (stokaro/ptah#7501).
func TestCompatMigrateApplyRefusesARoundingDiffedInAForeignLayout_FailurePath(t *testing.T) {
	for _, format := range compatRoundingLayouts {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			target := postgresScratch(c)
			dirURL, sum := diffLayoutVersions(c, target, format, "INSERT INTO t VALUES (1, 1.234)")

			hashed := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "hash", "--dir", dirURL)
			rehashed, err := os.ReadFile(filepath.Join(dirPathOf(c, dirURL), "atlas.sum"))
			c.Assert(err, qt.IsNil)
			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply", "--dir", dirURL, "--url", target)

			c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))
			c.Assert(string(rehashed), qt.Equals, string(sum))
			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "pre-migration check public.t.n")
			c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "PTAH_ALLOW_VALUE_ROUNDING=1")
			c.Assert(postgresNType(c, target), qt.Equals, "numeric(8,3)")
		})
	}
}

// TestCompatMigrateApplyRunsARoundingDiffedInAForeignLayoutOverFittingValues_HappyPath
// is the control: over a row holding 1.200, which numeric(8,1) keeps, the
// check passes and the apply converts the column.
func TestCompatMigrateApplyRunsARoundingDiffedInAForeignLayoutOverFittingValues_HappyPath(t *testing.T) {
	for _, format := range compatRoundingLayouts {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			target := postgresScratch(c)
			dirURL, _ := diffLayoutVersions(c, target, format, "INSERT INTO t VALUES (1, 1.200)")

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply", "--dir", dirURL, "--url", target)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(postgresNType(c, target), qt.Equals, "numeric(8,1)")
		})
	}
}

// dirPathOf is the directory a file:// migration directory URL names.
func dirPathOf(c *qt.C, dirURL string) string {
	c.Helper()
	parsed, err := url.Parse(dirURL)
	c.Assert(err, qt.IsNil)
	return filepath.FromSlash(parsed.Path)
}
