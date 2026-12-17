package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
)

// TestAnalyze_FailurePath_NativeMigration refuses a pending migration of a
// native format by name: the gate's rules read SQL, so it cannot say whether
// the migration destroys data. A pending SQL version beside it is no excuse to
// let the native one through.
func TestAnalyze_FailurePath_NativeMigration(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"0000000001_init.up.sql":                  {Data: []byte("CREATE TABLE users (id INTEGER);\n")},
		"0000000001_init.down.sql":                {Data: []byte("DROP TABLE users;\n")},
		"0000000002_collections.up.docfix.json":   {Data: []byte(`{"units":[]}` + "\n")},
		"0000000002_collections.down.docfix.json": {Data: []byte(`{"units":[]}` + "\n")},
	}

	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys,
		migrationlintgate.Pending{Versions: []int64{1, 2}}, "sqlite", "")

	c.Assert(err, qt.ErrorMatches, `the data-safety gate reads SQL migrations and cannot judge a migration of a native format: `+
		`0000000002_collections\.up\.docfix\.json \(format "docfix\.json"\)`)
	var native *migrationlintgate.NativeMigrationsError
	c.Assert(err, qt.ErrorAs, &native)
	c.Assert(findings, qt.IsNil)
}

// TestAnalyze_HappyPath_NativeMigrationNotPending judges the pending SQL
// versions of a directory whose native migration is already applied.
func TestAnalyze_HappyPath_NativeMigrationNotPending(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"0000000001_collections.up.docfix.json":   {Data: []byte(`{"units":[]}` + "\n")},
		"0000000001_collections.down.docfix.json": {Data: []byte(`{"units":[]}` + "\n")},
		"0000000002_init.up.sql":                  {Data: []byte("CREATE TABLE users (id INTEGER);\n")},
		"0000000002_init.down.sql":                {Data: []byte("DROP TABLE users;\n")},
	}

	findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), fsys,
		migrationlintgate.Pending{Versions: []int64{2}}, "sqlite", "")

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 0)
}
