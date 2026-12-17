package lint_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// An empty migration directory is nothing to analyze on the Atlas-compatible
// surface and a usage failure on the native one.
//
// Measured on the pinned Atlas community binary v1.3.0, 2026-08-08:
// `migrate lint --dir file://<empty> --dev-url … --latest 1` exits 0 and writes
// zero bytes to both streams. ptah-compat exited 1 with
// `no *.sql migration files found` (stokaro/ptah#1241, adjacent to item 7).
//
// The native profile keeps the refusal deliberately: `ptah migrations lint`
// names a directory to analyze, and reporting "no findings" for a directory
// with nothing in it reports success for work that never happened. Only the
// compatibility surface, whose verb runs in CI before the first migration
// exists, treats it as a no-op.

func TestAnalyzeFS_EmptyDirectoryHappyPathOnAtlasProfile(t *testing.T) {
	c := qt.New(t)

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fstest.MapFS{}, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(analysis.Files(), qt.HasLen, 0)
	c.Assert(analysis.Findings(), qt.HasLen, 0)
}

func TestAnalyzeFS_EmptyDirectoryFailurePathOnNativeProfile(t *testing.T) {
	c := qt.New(t)

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fstest.MapFS{}, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})

	c.Assert(err, qt.ErrorMatches, `no \*\.sql migration files found`)
	c.Assert(analysis.Files(), qt.HasLen, 0)
}

// TestAnalyzeFS_NativeFilesFailurePath refuses a directory that holds a
// migration of a native format, or a name that comes close to one, by their
// names, alone or beside SQL migrations: lint reads SQL and cannot judge them,
// and a run of a SQL engine refuses the directory for them. A leftover copy of
// a SQL migration is no such file.
func TestAnalyzeFS_NativeFilesFailurePath(t *testing.T) {
	for _, test := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{name: "native files alone", files: map[string]string{
			"0000000001_init.up.docfix.json":   "{}\n",
			"0000000001_init.down.docfix.json": "{}\n",
			"README.md":                        "not a migration\n",
		}, want: `0000000001_init\.down\.docfix\.json, 0000000001_init\.up\.docfix\.json`},
		{name: "a native file beside SQL", files: map[string]string{
			"0000000001_init.up.sql":         "CREATE TABLE t (id int);\n",
			"0000000001_init.down.sql":       "DROP TABLE t;\n",
			"0000000001_init.up.sql.orig":    "CREATE TABLE t (id bigint);\n",
			"0000000002_seed.up.docfix.json": "{}\n",
		}, want: `0000000002_seed\.up\.docfix\.json`},
		{name: "a near miss beside SQL", files: map[string]string{
			"0000000001_init.up.sql":   "CREATE TABLE t (id int);\n",
			"0000000001_init.down.sql": "DROP TABLE t;\n",
			"1_users.UP.json":          "{}\n",
		}, want: `1_users\.UP\.json`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(test.files), lint.Options{})

			c.Assert(err, qt.ErrorMatches, `lint reads SQL migrations and cannot judge a migration file of a native format, `+
				`or a name that comes close to one: `+test.want)
			c.Assert(analysis.Files(), qt.HasLen, 0)
		})
	}
}

// A directory that is NOT empty still reaches the analyzer on the Atlas
// profile, so the relaxation above cannot be widened into "the Atlas profile
// never fails".
func TestAnalyzeFS_NonEmptyDirectoryHappyPathOnAtlasProfile(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_drop.sql": "DROP TABLE users;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(analysis.Files(), qt.HasLen, 1)
	c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, []string{"destructive/drop-table"})
}
