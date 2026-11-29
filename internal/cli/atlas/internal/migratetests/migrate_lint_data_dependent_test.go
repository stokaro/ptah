package migratetests_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/internal/exitcode"
)

// lintAddedUniqueIndex lints a migration that adds a unique index over an
// existing column under policy, with comment on the line above it.
func lintAddedUniqueIndex(c *qt.C, policy atlascompatpolicy.Policy, comment string) (stdout string, code int) {
	c.Helper()
	dir := c.TB.TempDir()
	devDB := "sqlite://" + filepath.Join(c.TB.TempDir(), "dev.db")
	writeAtlasLintFile(c, dir, "1.sql", "CREATE TABLE t (id int, c int);\n")
	writeAtlasLintFile(c, dir, "2.sql", comment+"CREATE UNIQUE INDEX t_c ON t (c);\n")

	stdout, _, err := runAtlasMigrateLintUnder(policy, "migrate", "lint", "--dir", "file://"+dir, "--dev-url", devDB, "--latest", "1")

	return redactAtlasLintDurations(stdout), exitcode.Code(err, 0)
}

// The community binary v1.4.0 groups MF101 under the data_depend analyzer: it
// prints the finding under "data dependent changes detected", and
// `atlas:nolint data_depend` silences it. Filed under another analyzer, the
// finding is printed under "diagnostics detected" and the selector misses it.
func TestMigrateLint_UniqueIndexIsADataDependentChange_HappyPath(t *testing.T) {
	for name, policy := range map[string]atlascompatpolicy.Policy{
		"default": atlascompatpolicy.Full(),
		"strict":  atlascompatpolicy.StrictCE(),
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)

			stdout, code := lintAddedUniqueIndex(c, policy, "")

			c.Assert(code, qt.Equals, 0)
			c.Assert(stdout, qt.Contains, "-- data dependent changes detected:\n")
			c.Assert(stdout, qt.Contains, "https://atlasgo.io/lint/analyzers#MF101")
			c.Assert(stdout, qt.Not(qt.Contains), "-- diagnostics detected:")
		})
		t.Run(name+", atlas:nolint data_depend", func(t *testing.T) {
			c := qt.New(t)

			stdout, code := lintAddedUniqueIndex(c, policy, "-- atlas:nolint data_depend\n")

			c.Assert(code, qt.Equals, 0)
			c.Assert(stdout, qt.Contains, "no diagnostics found")
		})
	}
}
