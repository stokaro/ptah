package schema_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/schemacompare"
)

// dialectDiffProject is a SQLite database holding t and old, a desired schema of
// t alone, and an atlas.hcl whose env "e" holds envDiff. The file's top level
// holds topDiff.
type dialectDiffProject struct {
	dbPath, schemaPath, configPath string
}

func newDialectDiffProject(c *qt.C, topDiff, envDiff string) dialectDiffProject {
	c.Helper()
	dir := c.TempDir()
	project := dialectDiffProject{dbPath: filepath.Join(dir, "target.db"), configPath: filepath.Join(dir, "atlas.hcl")}
	seedSQLite(c, project.dbPath, "CREATE TABLE t (id INTEGER PRIMARY KEY);\nCREATE TABLE old (id INTEGER);")
	project.schemaPath = writeSchemaSQLFile(c, dir, "schema.sql", "CREATE TABLE t (id INTEGER PRIMARY KEY);\n")
	c.Assert(os.WriteFile(project.configPath, []byte(topDiff+"env \"e\" {\n"+envDiff+"}\n"), 0o600), qt.IsNil)
	return project
}

// run runs a schema verb against the project, with args after the flags that
// name its files.
func (p dialectDiffProject) run(verb string, args ...string) (stdout, stderr string, err error) {
	var base []string
	switch verb {
	case "diff":
		base = []string{"diff", "--from", "sqlite://" + p.dbPath, "--to", "file://" + p.schemaPath}
	case "plan":
		base = []string{"plan", "--db-url", "sqlite://" + p.dbPath, "--schema-file", p.schemaPath, "--dry-run"}
	default:
		base = []string{verb, "--db-url", "sqlite://" + p.dbPath, "--schema-file", p.schemaPath, "--dry-run"}
	}
	base = append(base, "--config", p.configPath, "--env", "e")
	return runSchemaStreams(append(base, args...)...)
}

const (
	skipDropTableOfOld = "SKIP: DROP TABLE of old omitted by diff policy (skip: drop_table)"
	sqliteSkipBlock    = "diff \"sqlite\" {\n  skip {\n    drop_table = true\n  }\n}\n"
)

// A labeled skip block for the plan's dialect applies to each native verb that
// plans, at either level, and the env's block decides over the top level's. The
// last row writes no block: it is the control, which plans the drop.
func TestSchemaDialectDiffBlock_HappyPath(t *testing.T) {
	rows := []struct {
		name   string
		top    string
		env    string
		wantIn string
		lacks  []string
	}{
		{name: "top-level block", top: sqliteSkipBlock, wantIn: skipDropTableOfOld, lacks: []string{`DROP TABLE "old"`}},
		{name: "env block", env: sqliteSkipBlock, wantIn: skipDropTableOfOld, lacks: []string{`DROP TABLE "old"`}},
		{
			name:   "env block over an unlabeled one",
			env:    "diff {\n  skip {\n    drop_table = false\n  }\n}\n" + sqliteSkipBlock,
			wantIn: skipDropTableOfOld,
			lacks:  []string{`DROP TABLE "old"`},
		},
		{
			name:   "env block turns a top-level block off",
			top:    sqliteSkipBlock,
			env:    "diff \"sqlite\" {\n  skip {\n    drop_table = false\n  }\n}\n",
			wantIn: `DROP TABLE "old"`,
			lacks:  []string{"SKIP:"},
		},
		{name: "no block", wantIn: `DROP TABLE "old"`, lacks: []string{"SKIP:"}},
	}
	for _, verb := range []string{"apply", "plan", "diff"} {
		for _, row := range rows {
			t.Run(verb+" "+row.name, func(t *testing.T) {
				c := qt.New(t)
				project := newDialectDiffProject(c, row.top, row.env)

				stdout, stderr, err := project.run(verb)

				c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
				// `plan` prints a JSON document, where the quotes of a name are
				// escaped.
				output := strings.ReplaceAll(stdout+stderr, `\"`, `"`)
				c.Assert(output, qt.Contains, row.wantIn)
				for _, fragment := range row.lacks {
					c.Assert(output, qt.Not(qt.Contains), fragment)
				}
			})
		}
	}
}

// Apply keeps the table the labeled block forbids it to drop.
func TestSchemaDialectDiffBlockApply_HappyPath(t *testing.T) {
	c := qt.New(t)
	project := newDialectDiffProject(c, "", sqliteSkipBlock)

	stdout, _ := runSchemaSucceeding(c, "apply", "--db-url", "sqlite://"+project.dbPath,
		"--schema-file", project.schemaPath, "--config", project.configPath, "--env", "e", "--auto-approve")

	c.Assert(stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(sqliteCount(c, project.dbPath, "SELECT count(*) FROM sqlite_master WHERE name = 'old'"), qt.Equals, 1)
}

// A block for another dialect that changes nothing in the plan is reported as
// not applied.
func TestSchemaDialectDiffBlockNotApplied_HappyPath(t *testing.T) {
	for _, verb := range []string{"apply", "plan", "diff"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			project := newDialectDiffProject(c, "diff \"postgres\" {\n  skip {\n    drop_column = true\n  }\n}\n", "")

			stdout, stderr, err := project.run(verb)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stderr, qt.Contains, `the diff "postgres" block of the project file is not applied to this plan for "sqlite"`)
		})
	}
}

// A block for another dialect that would change the plan is refused, as it is
// on ptah-compat: the community binary would apply it here.
func TestSchemaDialectDiffBlockForAnotherDialect_FailurePath(t *testing.T) {
	for _, verb := range []string{"apply", "plan", "diff"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			project := newDialectDiffProject(c, "diff \"postgres\" {\n  skip {\n    drop_table = true\n  }\n}\n", "")

			_, _, err := project.run(verb)

			c.Assert(err, qt.ErrorIs, schemacompare.ErrDiffPolicyForAnotherDialect)
		})
	}
}
