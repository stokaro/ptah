//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A ptah-compat run that keeps its revision table in a schema it was given,
// on --revisions-schema or as revisions_schema in atlas.hcl, names ptah
// commands that read the table there. Without --migrations-schema the ptah
// binary reads it where the default placement puts it, schema
// atlas_schema_revisions for a URL that pins no search_path, and finds no
// row. Each test runs the printed command verbatim and reads the table back
// from the schema the run was given.

// compatSchemaPlacement is how a ptah-compat run is told where its revision
// table goes: files are written into the project directory, and args select
// the database, the directory and the schema. In both, {url} is the database,
// {quotedURL} the database as an HCL string and {dir} the directory's URL.
// schema is where the table goes, and selection what a printed ptah command
// adds to read it there.
type compatSchemaPlacement struct {
	name      string
	files     map[string]string
	args      []string
	schema    string
	selection string
}

// compatNamedSchemaProject keeps the revision table in schema custom.
const compatNamedSchemaProject = `env "local" {
  url = {quotedURL}
  migration {
    dir              = "{dir}"
    revisions_schema = "custom"
  }
}
`

// compatNamedSchemaPlacements names schema custom on the flag and in the
// project file.
var compatNamedSchemaPlacements = []compatSchemaPlacement{
	{
		name:      "--revisions-schema",
		args:      []string{"--url", "{url}", "--dir", "{dir}", "--revisions-schema", "custom"},
		schema:    "custom",
		selection: " --migrations-schema custom",
	},
	{
		name:      "revisions_schema in atlas.hcl",
		files:     map[string]string{"atlas.hcl": compatNamedSchemaProject},
		args:      []string{"--env", "local"},
		schema:    "custom",
		selection: " --migrations-schema custom",
	},
}

// compatNamedSchemaRun is a scratch PostgreSQL database whose URL pins no
// search_path, a migration directory, and the project directory ptah-compat
// runs in.
type compatNamedSchemaRun struct {
	target, root, dir, dirURL string
	args                      []string
}

// newCompatNamedSchemaRun writes files into a new migration directory, hashes
// it, and writes the placement's project files.
func newCompatNamedSchemaRun(c *qt.C, placement compatSchemaPlacement, files map[string]string) compatNamedSchemaRun {
	c.Helper()
	target, _ := scratchReplayDatabase(c)
	target = searchPathURL(c, target, "")
	root := c.TempDir()
	dir := filepath.Join(root, "m")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	writeFiles(c, dir, files)
	dirURL := "file://" + filepath.ToSlash(dir)
	replacer := strings.NewReplacer("{url}", target, "{quotedURL}", strconv.Quote(target), "{dir}", dirURL)
	project := make(map[string]string, len(placement.files))
	for name, content := range placement.files {
		project[name] = replacer.Replace(content)
	}
	writeFiles(c, root, project)
	args := make([]string, 0, len(placement.args))
	for _, arg := range placement.args {
		args = append(args, replacer.Replace(arg))
	}
	rehashCompatDirectory(c, dirURL)
	return compatNamedSchemaRun{target: target, root: root, dir: dir, dirURL: dirURL, args: args}
}

// compat runs ptah-compat verb with the placement's arguments and then
// extra, in the project directory, with no PTAH_* variable but env.
func (r compatNamedSchemaRun) compat(c *qt.C, env, verb []string, extra ...string) clirun.Result {
	c.Helper()
	options := clirun.Options{Timeout: time.Minute, Dir: r.root, Env: append(clirun.WithoutPtahVariables(os.Environ()), env...)}
	return clirun.Run(c, clirun.Compat, options, slices.Concat(verb, r.args, extra)...)
}

// compatRepeatableEnv reads R__ files of an Atlas directory as repeatable.
var compatRepeatableEnv = []string{"PTAH_ATLAS_REPEATABLE_MIGRATIONS=1"}

// compatApply and compatDown are the verbs the tests run.
var (
	compatApply = []string{"migrate", "apply"}
	compatDown  = []string{"migrate", "down"}
)

// compatRevisionTableIn reads which schemas hold an Atlas revision table.
const compatRevisionTableIn = `SELECT COALESCE(string_agg(table_schema, ',' ORDER BY table_schema), '') ` +
	`FROM information_schema.tables WHERE table_name = 'atlas_schema_revisions'`

// TestCompatOrphanedRepeatableRepairInANamedSchemaE2E applies a directory
// whose repeatable migration failed and whose file is then gone. The repair
// the refusal names removes the row from the schema the run was given, and
// the next apply runs. --revisions-schema public is the recovery the refusal
// of a history stranded in public recommends.
func TestCompatOrphanedRepeatableRepairInANamedSchemaE2E(t *testing.T) {
	placements := append(slices.Clone(compatNamedSchemaPlacements), compatSchemaPlacement{
		name:      "--revisions-schema public",
		args:      []string{"--url", "{url}", "--dir", "{dir}", "--revisions-schema", "public"},
		schema:    "public",
		selection: " --migrations-schema public",
	})
	for _, placement := range placements {
		t.Run(placement.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{
				"1_notes.sql": "CREATE TABLE notes (id int);\n",
				"R__v1.sql":   "THIS IS NOT SQL;\n",
			})
			failed := run.compat(c, compatRepeatableEnv, compatApply)
			c.Assert(failed.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", failed.Stdout, failed.Stderr))
			c.Assert(os.Remove(filepath.Join(run.dir, "R__v1.sql")), qt.IsNil)
			rehashCompatDirectory(c, run.dirURL)
			refused := run.compat(c, compatRepeatableEnv, compatApply)
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Contains, "'ptah migrations repair --repeatable v1 --dir-format atlas "+
				"--revision-format atlas"+placement.selection+"'")

			repaired := runNamedPtah(c, run.target, run.dir, namedPtahArgs(c, refused.Stderr, ""))

			c.Assert(repaired, qt.Contains, "Removed the record of repeatable migration v1, state failed; "+
				"no file of the directory carries it; ")
			c.Assert(heldColumns(c, run.target, compatRevisionTableIn), qt.Equals, placement.schema)
			c.Assert(heldColumns(c, run.target, `SELECT count(*) FROM "`+placement.schema+
				`".atlas_schema_revisions_repeatable`), qt.Equals, "0")
			applied := run.compat(c, compatRepeatableEnv, compatApply)
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
		})
	}
}

// TestCompatResumeRepairInANamedSchemaE2E resumes a revision whose file
// changed after a run without a transaction failed in it. The repair the
// refusal names records the migration applied in the schema the run was
// given, after which ptah-compat has nothing left to apply.
func TestCompatResumeRepairInANamedSchemaE2E(t *testing.T) {
	for _, placement := range compatNamedSchemaPlacements {
		t.Run(placement.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{
				"20260101000001_notes.sql": "CREATE TABLE notes (id int);\n",
				"20260101000002_pets.sql": "-- atlas:txmode none\n\nCREATE TABLE pets (id int);\n" +
					"INSERT INTO missing VALUES (1);\n",
			})
			failed := run.compat(c, nil, compatApply)
			c.Assert(failed.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", failed.Stdout, failed.Stderr))
			writeFiles(c, run.dir, map[string]string{
				"20260101000002_pets.sql": "-- atlas:txmode none\n\nCREATE TABLE pets (id int);\n" +
					"CREATE TABLE missing (id int);\nINSERT INTO missing VALUES (1);\n",
			})
			rehashCompatDirectory(c, run.dirURL)
			refused := run.compat(c, nil, compatApply, "--allow-dirty")
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			args := namedPtahArgs(c, refused.Stderr, "")
			c.Assert(args, qt.DeepEquals, []string{
				"migrations", "repair", "--version", "20260101000002", "--force", "--revision-format", "atlas",
				"--migrations-schema", "custom",
			})

			runNamedPtah(c, run.target, run.dir, args)

			c.Assert(heldColumns(c, run.target, "SELECT applied || '/' || total || ':' || COALESCE(error, '') "+
				"FROM custom.atlas_schema_revisions WHERE version = '20260101000002'"), qt.Equals, "3/3:")
			applied := run.compat(c, nil, compatApply)
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "No migration files to execute")
		})
	}
}

// TestCompatRollbackHintInANamedSchemaE2E rolls back over the revision a
// stopped rollback left, on each path. The resume each prints, run as
// printed, finishes the rollback and removes the revision from the schema the
// run was given.
func TestCompatRollbackHintInANamedSchemaE2E(t *testing.T) {
	paths := []struct {
		name string
		args []string
	}{
		{name: "forwarded"},
		{name: "with --format", args: []string{"--format", compatDownFormat}},
	}
	for _, placement := range compatNamedSchemaPlacements {
		for _, path := range paths {
			t.Run(placement.name+", "+path.name, func(t *testing.T) {
				c := qt.New(t)
				run := newCompatNamedSchemaRun(c, placement, map[string]string{
					"1_pets.sql":      "CREATE TABLE pets (id int);\nCREATE TABLE toys (id int);\n",
					"1_pets.down.sql": "-- atlas:txmode none\n\nDROP TABLE toys;\nDROP TABLE missing;\n",
				})
				applied := run.compat(c, nil, compatApply)
				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
				stopped := run.compat(c, nil, compatDown)
				c.Assert(stopped.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", stopped.Stdout, stopped.Stderr))
				writeFiles(c, run.dir, map[string]string{
					"1_pets.down.sql": "-- atlas:txmode none\n\nDROP TABLE toys;\nDROP TABLE pets;\n",
				})
				rehashCompatDirectory(c, run.dirURL)
				refused := run.compat(c, nil, compatDown, path.args...)
				c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
				c.Assert(refused.Stderr, qt.Contains, "Run 'ptah migrations repair --version 1 --resume-from 2 "+
					"--revision-format atlas --migrations-schema custom' to run the remaining down statements")

				runNamedPtah(c, run.target, run.dir, namedPtahArgs(c, refused.Stderr, ""))

				c.Assert(heldColumns(c, run.target, compatRevisionTableIn), qt.Equals, "custom")
				c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM custom.atlas_schema_revisions"), qt.Equals, "0")
				c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM information_schema.tables "+
					"WHERE table_name IN ('pets', 'toys')"), qt.Equals, "0")
			})
		}
	}
}

// TestCompatRepeatableRollbackRepairInANamedSchemaE2E rolls back a database
// whose record of repeatable migrations ptah-compat wrote in the schema it was
// given. Once the view the repeatable migration created is dropped, the
// repair the refusal names, for the identity it names, removes the row
// although R__v1.sql is still in the directory, and the rollback runs. The
// next apply, over a schema holding nothing but the two empty bookkeeping
// tables, applies version 1 and runs R__v1.sql again. The default placement
// is the control: the record sits in schema atlas_schema_revisions there, and
// the commands name no schema.
func TestCompatRepeatableRollbackRepairInANamedSchemaE2E(t *testing.T) {
	placements := append(slices.Clone(compatNamedSchemaPlacements), compatSchemaPlacement{
		name:   "the default placement",
		args:   []string{"--url", "{url}", "--dir", "{dir}"},
		schema: "atlas_schema_revisions",
	})
	for _, placement := range placements {
		t.Run(placement.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{
				"1_notes.sql":      "CREATE TABLE notes (id int);\n",
				"1_notes.down.sql": "DROP TABLE notes;\n",
				"R__v1.sql":        "CREATE VIEW v_notes AS SELECT id FROM notes;\n",
			})
			applied := run.compat(c, compatRepeatableEnv, compatApply)
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
			refused := run.compat(c, nil, compatDown)
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Contains, "'ptah migrations repair --repeatable <identity> --force "+
				"--dir-format atlas --revision-format atlas"+placement.selection+"' and roll back again")
			_, err := connectDevDialect(c, run.target).ExecContext(c.Context(), "DROP VIEW v_notes")
			c.Assert(err, qt.IsNil)

			repaired := runNamedPtah(c, run.target, run.dir, namedPtahArgs(c, refused.Stderr, "v1"))

			c.Assert(repaired, qt.Contains, "Removed the record of repeatable migration v1, state applied; "+
				"its file is still in the directory, ")
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM "+placement.schema+
				".atlas_schema_revisions_repeatable"), qt.Equals, "0")
			rolledBack := run.compat(c, nil, compatDown)
			c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", rolledBack.Stdout, rolledBack.Stderr))
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM "+placement.schema+".atlas_schema_revisions"),
				qt.Equals, "0")
			c.Assert(heldColumns(c, run.target, "SELECT string_agg(table_name, ',' ORDER BY table_name) "+
				"FROM information_schema.tables WHERE table_schema = '"+placement.schema+"'"), qt.Equals,
				"atlas_schema_revisions,atlas_schema_revisions_repeatable")
			reapplied := run.compat(c, compatRepeatableEnv, compatApply)
			c.Assert(reapplied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", reapplied.Stdout, reapplied.Stderr))
			c.Assert(heldColumns(c, run.target, "SELECT string_agg(version, ',') FROM "+placement.schema+
				".atlas_schema_revisions"), qt.Equals, "1")
			c.Assert(heldColumns(c, run.target, "SELECT string_agg(identity || ':' || state, ',') "+
				"FROM "+placement.schema+".atlas_schema_revisions_repeatable"), qt.Equals, "v1:applied")
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM information_schema.views "+
				"WHERE table_name = 'v_notes'"), qt.Equals, "1")
		})
	}
}
