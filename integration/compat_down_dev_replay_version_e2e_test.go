//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// devReplayVersionFiles is an Atlas directory holding a versioned migration and
// R__view.sql, whose version is R: a version that is not a number. The view
// carries a down section, so the rollback has a body to run.
var devReplayVersionFiles = map[string]string{
	"20260101000001_create.sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
	"R__view.sql":               "-- atlas:txtar\n\n-- migration.sql --\nCREATE VIEW v AS SELECT 1 AS one;\n\n-- down.sql --\nDROP VIEW v;\n",
}

// devReplayVersionEngines are the engines the rollback runs on, each with the
// queries that read the result back.
var devReplayVersionEngines = []struct {
	name        string
	target, dev func(c *qt.C) string
	// views counts the views named v the target holds.
	views string
	// versions lists the versions the target's revision table records.
	versions string
	// leftovers lists what the dev database holds once the run returns.
	leftovers string
}{
	{
		name:      "sqlite",
		target:    sqliteScratchURL,
		dev:       sqliteScratchURL,
		views:     "SELECT CAST(count(*) AS TEXT) FROM sqlite_master WHERE type = 'view' AND name = 'v'",
		versions:  "SELECT COALESCE(group_concat(version, ','), '') FROM (SELECT version FROM atlas_schema_revisions ORDER BY version)",
		leftovers: "SELECT COALESCE(group_concat(name, ','), '') FROM (SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name)",
	},
	{
		name:     "postgres",
		target:   noSearchPathScratchDatabase,
		dev:      noSearchPathScratchDatabase,
		views:    "SELECT count(*)::text FROM information_schema.views WHERE table_name = 'v'",
		versions: "SELECT COALESCE(string_agg(version, ',' ORDER BY version), '') FROM atlas_schema_revisions.atlas_schema_revisions",
		// A URL that pins no search_path places Atlas's revision table in a
		// schema of its own, so a schema the replay leaves behind is listed too.
		leftovers: "SELECT COALESCE(string_agg(name, ',' ORDER BY name), '') FROM (" +
			"SELECT nspname AS name FROM pg_namespace WHERE nspname NOT LIKE 'pg\\_%' " +
			"AND nspname NOT IN ('information_schema', 'public') " +
			"UNION ALL SELECT table_schema || '.' || table_name FROM information_schema.tables " +
			"WHERE table_schema NOT IN ('pg_catalog', 'information_schema')) AS held",
	},
}

// TestCompatDownDevReplayKeepsANonNumericVersionE2E rolls an Atlas directory
// holding R__view.sql back from version R with --dev-url. The dev replay
// records its history in Atlas's revision table, as the target run does, so it
// keeps the version R the target keeps; Ptah's table records numbers and
// refuses it, which refused the rollback. The run is repeated against the same
// dev database, which the first run has to leave empty, Atlas's revision table
// and the schema that holds it included.
func TestCompatDownDevReplayKeepsANonNumericVersionE2E(t *testing.T) {
	for _, engine := range devReplayVersionEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			_, dirURL := compatHashedDirectory(c, devReplayVersionFiles)
			target := engine.target(c)
			dev := engine.dev(c)
			options := compatNamedRepairOptions()

			for range 2 {
				applied := clirun.Run(c, clirun.Compat, options, "migrate", "apply", "--url", target, "--dir", dirURL)
				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
				c.Assert(heldColumns(c, target, engine.views), qt.Equals, "1")

				down := clirun.Run(c, clirun.Compat, options, "migrate", "down", "--url", target, "--dir", dirURL, "--dev-url", dev)

				c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", down.Stdout, down.Stderr))
				c.Assert(heldColumns(c, target, engine.views), qt.Equals, "0")
				c.Assert(heldColumns(c, target, engine.versions), qt.Equals, "20260101000001")
				c.Assert(heldColumns(c, dev, engine.leftovers), qt.Equals, "")
			}
		})
	}
}

// TestNativeDownShadowReplayKeepsANonNumericVersionE2E is the same rollback
// through the native binary with --revision-format atlas: the shadow database
// verification and the --plan derivation each replay the directory in the
// revision table layout the run names.
func TestNativeDownShadowReplayKeepsANonNumericVersionE2E(t *testing.T) {
	modes := []struct {
		name  string
		extra []string
	}{
		{name: "verified on the shadow database"},
		{name: "derived with --plan", extra: []string{"--plan"}},
	}
	for _, engine := range devReplayVersionEngines {
		for _, mode := range modes {
			t.Run(engine.name+" "+mode.name, func(t *testing.T) {
				c := qt.New(t)
				dir, _ := compatHashedDirectory(c, devReplayVersionFiles)
				target := engine.target(c)
				shadowDB := engine.dev(c)
				options := compatNamedRepairOptions()
				common := []string{"--db-url", target, "--migrations-dir", dir, "--dir-format", "atlas", "--revision-format", "atlas"}

				for range 2 {
					applied := clirun.Run(c, clirun.Ptah, options, slices.Concat([]string{"migrations", "up"}, common)...)
					c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
					c.Assert(heldColumns(c, target, engine.views), qt.Equals, "1")

					down := clirun.Run(c, clirun.Ptah, options, slices.Concat([]string{"migrations", "down"}, common,
						[]string{"--target", "20260101000001", "--shadow-db", shadowDB, "--confirm"}, mode.extra)...)

					c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", down.Stdout, down.Stderr))
					c.Assert(heldColumns(c, target, engine.views), qt.Equals, "0")
					c.Assert(heldColumns(c, target, engine.versions), qt.Equals, "20260101000001")
					c.Assert(heldColumns(c, shadowDB, engine.leftovers), qt.Equals, "")
				}
			})
		}
	}
}

// noSearchPathScratchDatabase is a scratch PostgreSQL database whose URL pins no
// search_path.
func noSearchPathScratchDatabase(c *qt.C) string {
	c.Helper()
	url, _ := scratchReplayDatabase(c)
	return searchPathURL(c, url, "")
}
