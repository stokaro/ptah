//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsChangeASQLServerColumnUnderServerNamedChecks_HappyPath reads a
// table back as the document schema inspect writes, where each CHECK the
// server named is a check block of its own, widens n to bigint in it, and
// generates the migration.
//
// The up drops each CHECK on n and adds it back under the name Ptah gives its
// check block, numbered past every name the schema holds: two CHECKs on n
// take two names, and none takes t_n_check where another CHECK of the schema
// holds it or the document adds one under it. Under one name the up fails
// with error 2714. A CHECK over n and id comes back too. The next plan finds
// nothing to do, and the down adds each CHECK back unnamed, so the server
// names it as the change found it.
func TestMigrationsChangeASQLServerColumnUnderServerNamedChecks_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
		added string
		up    []string
		down  []string
	}{
		{
			name:  "two on one column",
			setup: []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), CHECK (n < 100))"},
			up:    []string{"t_check 0 0", "t_check_2 0 0"},
			down:  []string{"1 0 0 ([n]<(100))", "1 0 0 ([n]>(0))"},
		},
		{
			name:  "beside a CHECK named t_n_check on another column",
			setup: []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int, CONSTRAINT t_n_check CHECK (m > 0))"},
			up:    []string{"t_check 0 0", "t_n_check 0 0"},
			down:  []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name: "beside a CHECK named t_n_check on another table",
			setup: []string{
				"CREATE TABLE dbo.u (id int PRIMARY KEY, CONSTRAINT t_n_check CHECK (id > 0))",
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
			up:   []string{"t_check 0 0", "t_n_check 0 0"},
			down: []string{"0 0 0 ([id]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name:  "over two columns",
			setup: []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int, CHECK (n > id))"},
			up:    []string{"t_check 0 0"},
			down:  []string{"1 0 0 ([n]>[id])"},
		},
		{
			name:  "beside a new CHECK the document names t_n_check",
			setup: []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0))"},
			added: "  check \"t_n_check\" {\n    expr = \"([n]<(100))\"\n  }\n",
			up:    []string{"t_check 0 0", "t_n_check 0 0"},
			down:  []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "hcl")
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
			held := `column "n" {` + "\n" + `    type = sql("INT")`
			c.Assert(strings.Count(inspected.Stdout, held), qt.Equals, 1, qt.Commentf("%s", inspected.Stdout))
			widened := strings.Replace(inspected.Stdout, held, `column "n" {`+"\n"+`    type = sql("BIGINT")`, 1)
			widened = strings.Replace(widened, "  check {", test.added+"  check {", 1)
			dir := c.TempDir()
			base, document := filepath.Join(dir, "base.hcl"), filepath.Join(dir, "schema.hcl")
			c.Assert(os.WriteFile(base, []byte(inspected.Stdout), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(document, []byte(widened), 0o600), qt.IsNil)
			migrations := filepath.Join(dir, "migrations")
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
				"--schema-file", document, "--migrations-dir", migrations)
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", migrations,
				"--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, test.up)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")

			down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
				"--migrations-dir", migrations, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, test.down)
			restored := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", base)
			c.Assert(restored.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", restored.Stdout, restored.Stderr))
			c.Assert(restored.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestSchemaApplyKeepsUnnamedSQLServerChecksOnOneColumnApart_HappyPath reads
// a SQL file with an unnamed CHECK on n beside a second CHECK on n, or beside
// a CHECK named t_n_check. Ptah names the one written on n t_n_check, numbered
// past every name the table declares, and the other past it, so the file is
// synced against the database the same statement built and applies to an
// empty database. Under one name the plan drops one of the CHECKs the file
// declares, and the apply fails with error 2714 (stokaro/ptah#7382).
func TestSchemaApplyKeepsUnnamedSQLServerChecksOnOneColumnApart_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		applied   []string
	}{
		{
			name:      "two on one column",
			statement: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), CHECK (n < 100))",
			applied:   []string{"t_n_check 0 0", "t_n_check1 0 0"},
		},
		{
			name:      "beside a CHECK named t_n_check",
			statement: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int, CONSTRAINT t_n_check CHECK (m > 0))",
			applied:   []string{"t_n_check 0 0", "t_n_check1 0 0"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := sqlServerSchemaFile(c, test.statement+";\n")
			built := sqlServerTableOf(c, test.statement)
			empty := sqlServerTableOf(c)

			compared := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", built, "--to", document)
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", empty,
				"--schema-file", document, "--auto-approve")

			c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
			c.Assert(compared.Stdout, qt.Contains, "Schemas are synced")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerConstraintStates(c, empty), qt.DeepEquals, test.applied)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", empty, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestSchemaApplyChangesASQLServerColumnUnderACheckSpelledApart_HappyPath
// widens n under a CHECK the server named and stores as ([n]>=(1) AND
// [n]<=(5)), which the file writes as n BETWEEN 1 AND 5. The server pairs the
// two, though their spellings differ, so the plan adds the CHECK back as
// t_n_check, the one declaration left over that reads n. A declaration of
// another column, or one the plan adds, is not a candidate: counted in, two
// are left over, and the plan is refused. The next plan finds nothing to do.
func TestSchemaApplyChangesASQLServerColumnUnderACheckSpelledApart_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		setup    string
		document string
		applied  []string
	}{
		{
			name:     "beside a CHECK on another column",
			setup:    "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n BETWEEN 1 AND 5), m int CHECK (m > 0))",
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint CHECK (n BETWEEN 1 AND 5), m int CHECK (m > 0));\n",
			applied:  []string{"1 0 0 ([m]>(0))", "0 0 0 ([n]>=(1) AND [n]<=(5))"},
		},
		{
			name:     "beside a new CHECK on the same column",
			setup:    "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n BETWEEN 1 AND 5))",
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint CHECK (n BETWEEN 1 AND 5), CHECK (n < 50));\n",
			applied:  []string{"0 0 0 ([n]<(50))", "0 0 0 ([n]>=(1) AND [n]<=(5))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup)
			document := sqlServerSchemaFile(c, test.document)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "[t_n_check] CHECK (([n]>=(1) AND [n]<=(5)))")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, test.applied)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}
