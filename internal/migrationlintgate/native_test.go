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

// nativeBesideSQL is a directory whose first migration is written in a
// native format and whose second is SQL.
func nativeBesideSQL() fstest.MapFS {
	return fstest.MapFS{
		"0000000001_collections.up.docfix.json":   {Data: []byte(`{"units":[]}` + "\n")},
		"0000000001_collections.down.docfix.json": {Data: []byte(`{"units":[]}` + "\n")},
		"0000000002_init.up.sql":                  {Data: []byte("CREATE TABLE users (id INTEGER);\n")},
		"0000000002_init.down.sql":                {Data: []byte("DROP TABLE users;\n")},
	}
}

// TestAnalyzePending_HappyPath_NativeMigrationNotPending judges the pending
// SQL versions of a directory whose native migration, of a format the engine
// declares, is already applied.
func TestAnalyzePending_HappyPath_NativeMigrationNotPending(t *testing.T) {
	c := qt.New(t)
	fsys := nativeBesideSQL()
	policy, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "sqlite")
	c.Assert(err, qt.IsNil)

	result, err := migrationlintgate.AnalyzePending(c.Context(), builtintest.Runtime(), fsys,
		migrationlintgate.Pending{Versions: []int64{2}}, policy.WithMigrationFormats([]string{"docfix.json"}), "")

	c.Assert(err, qt.IsNil)
	c.Assert(result.Findings, qt.HasLen, 0)
}

// TestAnalyzePending_FailurePath_AFormatTheEngineDoesNotDeclare refuses a
// directory holding a migration of a format the engine does not declare,
// though it is not pending: the apply refuses the directory for it.
func TestAnalyzePending_FailurePath_AFormatTheEngineDoesNotDeclare(t *testing.T) {
	c := qt.New(t)
	fsys := nativeBesideSQL()
	policy, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, "sqlite")
	c.Assert(err, qt.IsNil)

	result, err := migrationlintgate.AnalyzePending(c.Context(), builtintest.Runtime(), fsys,
		migrationlintgate.Pending{Versions: []int64{2}}, policy, "")

	c.Assert(err, qt.ErrorMatches, `lint reads SQL migrations and cannot judge a migration file of a native format, or a name that comes close to one: `+
		`0000000001_collections\.down\.docfix\.json, 0000000001_collections\.up\.docfix\.json`)
	c.Assert(result.Findings, qt.IsNil)
}
