//go:build integration

package integration_test

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlservername"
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
// [n]<=(5)), which the file writes as n BETWEEN 1 AND 5. The comparison asks
// the server how it stores the declaration and pairs the two, though their
// spellings differ, so the plan adds the CHECK back as t_n_check, the name of
// the declaration it is paired with. A CHECK on another column, or a new one
// on n, leaves the pairing as it is. The next plan finds nothing to do.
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

// sqlServerNamedCheckRows answers the table, the name and the definition of
// every CHECK in the database at url, as `table name definition` rows in
// table and name order.
func sqlServerNamedCheckRows(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(OBJECT_NAME(parent_object_id), ' ', name, ' ', definition)
		FROM sys.check_constraints ORDER BY OBJECT_NAME(parent_object_id), name`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var checks []string
	for rows.Next() {
		var check string
		c.Assert(rows.Scan(&check), qt.IsNil)
		checks = append(checks, check)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return checks
}

// sqlServerConstraintRows lists the keys, foreign keys, CHECKs and defaults
// of the database outside the migration history, as `<table>.<name> <kind>
// <columns, condition or column and value>`, sorted. A name the server chose
// differs from one database to the next and is written as `*`.
func sqlServerConstraintRows(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT row FROM (
			SELECT CONCAT(OBJECT_NAME(k.parent_object_id) COLLATE DATABASE_DEFAULT, '.',
				CASE WHEN k.is_system_named = 1 THEN N'*' ELSE k.name COLLATE DATABASE_DEFAULT END, ' ', k.type COLLATE DATABASE_DEFAULT, ' (',
				(SELECT STRING_AGG(c.name COLLATE DATABASE_DEFAULT, ',') WITHIN GROUP (ORDER BY ic.key_ordinal)
					FROM sys.index_columns ic JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
					WHERE ic.object_id = k.parent_object_id AND ic.index_id = k.unique_index_id), ')') AS row,
				OBJECT_NAME(k.parent_object_id) AS host
			FROM sys.key_constraints k
			UNION ALL
			SELECT CONCAT(OBJECT_NAME(f.parent_object_id) COLLATE DATABASE_DEFAULT, '.', f.name COLLATE DATABASE_DEFAULT, ' F -> ',
				OBJECT_NAME(f.referenced_object_id) COLLATE DATABASE_DEFAULT, ' (',
				(SELECT STRING_AGG(c.name COLLATE DATABASE_DEFAULT, ',') WITHIN GROUP (ORDER BY fc.constraint_column_id)
					FROM sys.foreign_key_columns fc JOIN sys.columns c ON c.object_id = fc.referenced_object_id AND c.column_id = fc.referenced_column_id
					WHERE fc.constraint_object_id = f.object_id), ')'),
				OBJECT_NAME(f.parent_object_id)
			FROM sys.foreign_keys f
			UNION ALL
			SELECT CONCAT(OBJECT_NAME(k.parent_object_id) COLLATE DATABASE_DEFAULT, '.',
				CASE WHEN k.is_system_named = 1 THEN N'*' ELSE k.name COLLATE DATABASE_DEFAULT END, ' C ', k.definition COLLATE DATABASE_DEFAULT),
				OBJECT_NAME(k.parent_object_id)
			FROM sys.check_constraints k
			UNION ALL
			SELECT CONCAT(OBJECT_NAME(d.parent_object_id) COLLATE DATABASE_DEFAULT, '.',
				CASE WHEN d.is_system_named = 1 THEN N'*' ELSE d.name COLLATE DATABASE_DEFAULT END, ' D ',
				COL_NAME(d.parent_object_id, d.parent_column_id) COLLATE DATABASE_DEFAULT, ' ', d.definition COLLATE DATABASE_DEFAULT),
				OBJECT_NAME(d.parent_object_id)
			FROM sys.default_constraints d
		) AS held
		WHERE host NOT LIKE N'schema[_]migrations%'
		ORDER BY row`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var held []string
	for rows.Next() {
		var row string
		c.Assert(rows.Scan(&row), qt.IsNil)
		held = append(held, row)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return held
}

// sqlServerMigrationRoundTrip builds a database with the held statements,
// generates the migration of the schema file document against it, applies the
// migration, and rolls it back. It asserts that each step succeeds and that
// the database is synced with document after the up and with the held
// statements after the down, and answers the CHECKs the up and the down leave,
// as [sqlServerNamedCheckRows] and [sqlServerCheckRows] write them.
func sqlServerMigrationRoundTrip(c *qt.C, held []string, document string) (up, down []string) {
	c.Helper()
	return sqlServerRoundTrip(c, held, document, sqlServerNamedCheckRows, sqlServerCheckRows)
}

// sqlServerRoundTrip is [sqlServerMigrationRoundTrip] reading the database
// after the up with readUp and after the down with readDown.
func sqlServerRoundTrip(c *qt.C, held []string, document string, readUp, readDown func(*qt.C, string) []string) (up, down []string) {
	c.Helper()
	return sqlServerRoundTripBack(c, held, document, strings.Join(held, ";\n")+";\n", readUp, readDown)
}

// sqlServerRoundTripBack is [sqlServerRoundTrip] comparing the rolled back
// database with the schema file restored rather than with held, for a held
// statement the SQL reader cannot read.
func sqlServerRoundTripBack(c *qt.C, held []string, document, restoredDocument string, readUp, readDown func(*qt.C, string) []string) (up, down []string) {
	c.Helper()
	database := sqlServerTableOf(c, held...)
	file := sqlServerSchemaFile(c, document)
	before := sqlServerSchemaFile(c, restoredDocument)
	migrations := filepath.Join(c.TempDir(), "migrations")
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", file, "--migrations-dir", migrations)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database,
		"--migrations-dir", migrations, "--allow-destructive")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	up = readUp(c, database)
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", file)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
	rolledBack := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rolledBack.Stdout, rolledBack.Stderr))
	down = readDown(c, database)
	restored := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", before)
	c.Assert(restored.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", restored.Stdout, restored.Stderr))
	c.Assert(restored.Stdout, qt.Contains, "Schemas are synced")
	return up, down
}

// TestMigrationsChangeASQLServerColumnUnderChecksTheServerRespells_HappyPath
// widens s under two CHECKs the server named, one written on s and one on the
// table, whose conditions differ only inside their string literals once the
// server has respelled one: it stores s IN ('x', 'a') as ([s]='a' OR
// [s]='x'), beside ([s]='A' OR [s]='X') on a case-sensitive collation, and s
// IN ('z', 'a b') as ([s]='a b' OR [s]='z'), beside ([s]='ab' OR [s]='z').
// The up adds each CHECK back under the name of the declaration the
// comparison paired it with, the next plan finds nothing to do, and the down
// adds both back unnamed. Paired by a rule that folds case or drops spaces,
// the two names swap and the next plan is not synced.
func TestMigrationsChangeASQLServerColumnUnderChecksTheServerRespells_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		document string
		up       []string
		down     []string
	}{
		{
			name:     "literals apart by case",
			held:     "CREATE TABLE t (id int PRIMARY KEY, s nvarchar(10) COLLATE Latin1_General_CS_AS NULL CHECK (s IN ('x', 'a')), CHECK (s = 'A' OR s = 'X'))",
			document: "CREATE TABLE t (id int PRIMARY KEY, s nvarchar(20) COLLATE Latin1_General_CS_AS NULL CHECK (s IN ('x', 'a')), CHECK (s = 'A' OR s = 'X'));\n",
			up:       []string{"t t_s_check ([s]='a' OR [s]='x')", "t t_s_check1 ([s]='A' OR [s]='X')"},
			down:     []string{"1 0 0 ([s]='a' OR [s]='x')", "1 0 0 ([s]='A' OR [s]='X')"},
		},
		{
			name:     "literals apart by a space",
			held:     "CREATE TABLE t (id int PRIMARY KEY, s nvarchar(10) NULL CHECK (s IN ('z', 'a b')), CHECK (s = 'ab' OR s = 'z'))",
			document: "CREATE TABLE t (id int PRIMARY KEY, s nvarchar(20) NULL CHECK (s IN ('z', 'a b')), CHECK (s = 'ab' OR s = 'z'));\n",
			up:       []string{"t t_s_check ([s]='a b' OR [s]='z')", "t t_s_check1 ([s]='ab' OR [s]='z')"},
			down:     []string{"1 0 0 ([s]='a b' OR [s]='z')", "1 0 0 ([s]='ab' OR [s]='z')"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerMigrationRoundTrip(c, []string{test.held}, test.document)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsNumberASQLServerColumnCheckPastTheSchema_HappyPath names a
// CHECK nobody named t_n_check, numbered past every name the schema holds,
// compared without case, for a table the file adds and for a column the file
// changes. SQL Server keeps constraint names per schema: numbered past the
// names of its own table, the CHECK on t takes the name u holds, the up fails
// with error 2714, and the comparison of a file that changes t refuses the two
// CHECKs as one name. Under the default collation T_N_CHECK and t_n_check are
// one name too, and the up fails with error 2714.
func TestMigrationsNumberASQLServerColumnCheckPastTheSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		up       []string
		down     []string
	}{
		{
			name: "a table the file adds",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check1 CHECK (m > 0))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check1 CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, m int, n int CHECK (n > 0), CONSTRAINT t_n_check CHECK (m > 0));\n",
			up:   []string{"t t_n_check ([m]>(0))", "t t_n_check2 ([n]>(0))", "u t_n_check1 ([m]>(0))"},
			down: []string{"0 0 0 ([m]>(0))"},
		},
		{
			name: "a name another table holds in another case",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			up:   []string{"t t_n_check1 ([n]>(0))", "u T_N_CHECK ([m]>(0))"},
			down: []string{"0 0 0 ([m]>(0))"},
		},
		{
			name: "a CHECK of the table beside a name another table holds in another case",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0));\n",
			up:   []string{"t t_n_check1 ([n]>(0))", "u T_N_CHECK ([m]>(0))"},
			down: []string{"0 0 0 ([m]>(0))"},
		},
		{
			name: "a column the file changes",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0))",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up:   []string{"t t_n_check1 ([n]>(0))", "u t_n_check ([m]>(0))"},
			down: []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerMigrationRoundTrip(c, test.held, test.document)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsNumberASQLServerColumnCheckPastASynonym_HappyPath names a
// CHECK nobody named on t.n past a synonym of its schema named t_n_check: for
// a table the file adds beside the synonym (zsyn1), and for a column the file
// changes beside the synonym the database holds (zsyn2). SQL Server keeps a
// synonym in sys.objects, in the namespace of the schema beside the
// constraints, so a CHECK named t_n_check fails with error 2714 and the
// column change is rolled back.
func TestMigrationsNumberASQLServerColumnCheckPastASynonym_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		up       []string
		down     []string
	}{
		{
			name: "zsyn1: a table the file adds beside a synonym it adds",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY)"},
			document: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
				"CREATE SYNONYM t_n_check FOR dbo.u;\n",
			up: []string{"t t_n_check1 ([n]>(0))"},
		},
		{
			name: "zsyn2: a column the file changes beside a synonym the database holds",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY)",
				"CREATE SYNONYM t_n_check FOR dbo.u",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n" +
				"CREATE SYNONYM t_n_check FOR dbo.u;\n",
			up:   []string{"t t_n_check1 ([n]>(0))"},
			down: []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerMigrationRoundTrip(c, test.held, test.document)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsNameASQLServerColumnCheckBesideASynonymOfAnotherSchema_HappyPath
// adds t with a CHECK nobody named on n beside a synonym s2.t_n_check, under a
// scope of both schemas. The synonym holds its name in the namespace of s2,
// not of dbo, so the CHECK takes t_n_check.
func TestMigrationsNameASQLServerColumnCheckBesideASynonymOfAnotherSchema_HappyPath(t *testing.T) {
	t.Setenv("PTAH_SCHEMAS", "dbo,s2")
	c := qt.New(t)
	document := "CREATE SCHEMA s2;\n" +
		"CREATE TABLE u (id int PRIMARY KEY);\n" +
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n" +
		"CREATE SYNONYM s2.t_n_check FOR dbo.u;\n"

	up, down := sqlServerMigrationRoundTrip(c, []string{"CREATE TABLE u (id int PRIMARY KEY)"}, document)

	c.Assert(up, qt.DeepEquals, []string{"t t_n_check ([n]>(0))"})
	c.Assert(down, qt.IsNil)
}

// TestMigrationsNumberASQLServerColumnCheckPastASecurityPolicy_HappyPath
// widens t.n under a CHECK the server named while the database holds a
// security policy named t_n_check that the file does not describe (zpol2).
// The SQL reader cannot describe a security policy, so the comparison keeps
// it, and the CHECK comes back past its name as t_n_check1. sys.objects
// holds the policy in the namespace of the schema: a CHECK named t_n_check
// fails with error 2714 and the column change is rolled back.
func TestMigrationsNumberASQLServerColumnCheckPastASecurityPolicy_HappyPath(t *testing.T) {
	c := qt.New(t)
	function := "CREATE FUNCTION dbo.fn_rls(@o int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @o = 1"
	held := []string{
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), owner int)",
		"INSERT INTO t VALUES (1, 5, 1)",
		function,
		"CREATE SECURITY POLICY t_n_check ADD FILTER PREDICATE dbo.fn_rls(owner) ON dbo.t WITH (STATE = ON)",
	}
	document := "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0), owner int);\n" + function + ";\n"
	restored := "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), owner int);\n" + function + ";\n"

	up, down := sqlServerRoundTripBack(c, held, document, restored, sqlServerNamedCheckRows, sqlServerCheckRows)

	c.Assert(up, qt.DeepEquals, []string{"t t_n_check1 ([n]>(0))"})
	c.Assert(down, qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
}

// TestMigrationsReleaseASQLServerNameHolderAheadOfTheCheck_HappyPath widens
// t.n under a CHECK the server named, which comes back as t_n_check, while the
// database holds an object named t_n_check in the namespace of dbo, and runs
// the migration through a whole cycle: up, down and up again.
//
// The source leaves out a synonym (zsyn4) or, written in Go, a security
// policy (zpol4), so the plan drops it. The up drops it ahead of the column
// change and the CHECK takes the plain name; the down drops the CHECK and
// creates the holder again. Counted as a holder the plan keeps, the CHECK is
// t_n_check1 and the next plan renames it; dropped with the other feature
// removals, after the column change, the holder still has the name when the
// CHECK is added, and the up fails with error 2714.
//
// The control keeps the synonym, so the CHECK takes t_n_check1 on each up.
func TestMigrationsReleaseASQLServerNameHolderAheadOfTheCheck_HappyPath(t *testing.T) {
	synonymHeld := []string{
		"CREATE TABLE u (id int PRIMARY KEY)",
		"CREATE SYNONYM t_n_check FOR dbo.u",
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
		"INSERT INTO t VALUES (1, 5)",
	}
	function := "CREATE FUNCTION dbo.fn_rls(@o int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @o = 1"
	tests := []struct {
		name        string
		held        []string
		desiredSQL  string
		desiredGo   string
		restoredSQL string
		restoredGo  string
		up          []string
		down        []string
		holders     []string
	}{
		{
			name: "zsyn4: a synonym the file leaves out",
			held: synonymHeld,
			desiredSQL: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			restoredSQL: strings.Join(synonymHeld, ";\n") + ";\n",
			up:          []string{"t t_n_check ([n]>(0))"},
			down:        []string{"1 0 0 ([n]>(0))"},
			holders:     []string{"SYNONYM dbo.t_n_check"},
		},
		{
			name: "zpol4: a security policy the Go source leaves out",
			held: []string{
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), owner int)",
				"INSERT INTO t VALUES (1, 5, 1)",
				function,
				"CREATE SECURITY POLICY t_n_check ADD FILTER PREDICATE dbo.fn_rls(owner) ON dbo.t WITH (STATE = ON)",
			},
			desiredGo:   sqlServerCheckedTable("BIGINT", ""),
			restoredSQL: function + ";\n",
			restoredGo:  sqlServerCheckedTable("INT", `//ptah:schema:rls:policy name="t_n_check" table="dbo.t" using="dbo.fn_rls(owner)" dialects="sqlserver"`),
			up:          []string{"t t_n_check ([n]>(0))"},
			down:        []string{"1 0 0 ([n]>(0))"},
			holders:     []string{"SECURITY_POLICY dbo.t_n_check"},
		},
		{
			name: "control: a synonym the file keeps",
			held: synonymHeld,
			desiredSQL: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n" +
				"CREATE SYNONYM t_n_check FOR dbo.u;\n",
			restoredSQL: strings.Join(synonymHeld, ";\n") + ";\n",
			up:          []string{"t t_n_check1 ([n]>(0))"},
			down:        []string{"1 0 0 ([n]>(0))"},
			holders:     []string{"SYNONYM dbo.t_n_check"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := sqlServerSources(c, test.desiredSQL, test.desiredGo)
			restored := sqlServerSources(c, test.restoredSQL, test.restoredGo)

			cycle := sqlServerMigrationCycle(c, test.held, desired, restored)

			c.Assert(cycle.up, qt.DeepEquals, test.up)
			c.Assert(cycle.down, qt.DeepEquals, test.down)
			c.Assert(cycle.holders, qt.DeepEquals, test.holders)
			c.Assert(cycle.again, qt.DeepEquals, test.up)
		})
	}
}

// TestMigrationsNumberASQLServerCheckPastASynonymTheSelectionHides_HappyPath
// changes t.n beside a synonym t_n_check that the run's selection hides from
// the comparison: one --exclude names (zexc), and one --include t leaves out
// (zinc). The plan changes nothing the selection hides, so the synonym stays
// and the CHECK passes over its name. Under t_n_check the up fails with error
// 2714 and the migration is left dirty.
func TestMigrationsNumberASQLServerCheckPastASynonymTheSelectionHides_HappyPath(t *testing.T) {
	held := []string{
		"CREATE TABLE u (id int PRIMARY KEY)",
		"CREATE SYNONYM t_n_check FOR dbo.u",
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
		"INSERT INTO t VALUES (1, 5)",
	}
	tests := []struct {
		name      string
		selection []string
	}{
		{name: "zexc: a synonym --exclude names", selection: []string{"--exclude", "t_n_check"}},
		{name: "zinc: a synonym --include leaves out", selection: []string{"--include", "t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := slices.Concat(sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n", ""), test.selection)
			restored := slices.Concat(sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n", ""), test.selection)

			cycle := sqlServerMigrationCycle(c, held, desired, restored)

			c.Assert(cycle.up, qt.DeepEquals, []string{"t t_n_check1 ([n]>(0))"})
			c.Assert(cycle.down, qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
			c.Assert(cycle.holders, qt.DeepEquals, []string{"SYNONYM dbo.t_n_check"})
			c.Assert(cycle.again, qt.DeepEquals, []string{"t t_n_check1 ([n]>(0))"})
		})
	}
}

// TestMigrationsNumberASQLServerCheckPastAnObjectTheSelectionHides_HappyPath
// changes t.n beside an object of another kind that holds t_n_check and that
// the run's selection hides, through a whole cycle: the CHECK of a table
// --exclude u hides (zxu; stokaro/ptah#7391), a view or a function --exclude
// t_n_check hides (zxv, zxf), and a view --include t leaves out (zxi;
// stokaro/ptah#7415). The plan changes nothing the selection hides, so the
// object stays and the CHECK takes t_n_check1. Under t_n_check the up fails
// with error 2714 and the migration is left dirty.
func TestMigrationsNumberASQLServerCheckPastAnObjectTheSelectionHides_HappyPath(t *testing.T) {
	keyed := "CREATE TABLE u (id int PRIMARY KEY)"
	checked := "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))"
	row := "INSERT INTO t VALUES (1, 5)"
	view := "CREATE VIEW t_n_check AS SELECT id FROM dbo.u"
	tests := []struct {
		name      string
		held      []string
		selection []string
		up        []string
		down      []string
	}{
		{
			name:      "zxu: the CHECK of a table --exclude names",
			held:      []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0))", checked, row},
			selection: []string{"--exclude", "u"},
			up:        []string{"t t_n_check1 ([n]>(0))", "u t_n_check ([m]>(0))"},
			down:      []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name: "zxv: a view --exclude names", held: []string{keyed, view, checked, row}, selection: []string{"--exclude", "t_n_check"},
			up: []string{"t t_n_check1 ([n]>(0))"}, down: []string{"1 0 0 ([n]>(0))"},
		},
		{
			name:      "zxf: a function --exclude names",
			held:      []string{keyed, "CREATE FUNCTION dbo.t_n_check() RETURNS int AS BEGIN RETURN 1 END", checked, row},
			selection: []string{"--exclude", "t_n_check"},
			up:        []string{"t t_n_check1 ([n]>(0))"}, down: []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "zxi: a view --include leaves out", held: []string{keyed, view, checked, row}, selection: []string{"--include", "t"},
			up: []string{"t t_n_check1 ([n]>(0))"}, down: []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n %s CHECK (n > 0));\n"
			desired := slices.Concat(sqlServerSources(c, fmt.Sprintf(declared, "bigint"), ""), test.selection)
			restored := slices.Concat(sqlServerSources(c, fmt.Sprintf(declared, "int"), ""), test.selection)

			cycle := sqlServerMigrationCycle(c, test.held, desired, restored)

			c.Assert(cycle.up, qt.DeepEquals, test.up)
			c.Assert(cycle.down, qt.DeepEquals, test.down)
			c.Assert(cycle.again, qt.DeepEquals, test.up)
		})
	}
}

// TestMigrationsNumberASQLServerCheckPastTheDefaultOfAnExcludedColumn_HappyPath
// keeps u while --exclude u.m hides the column whose DEFAULT holds the name
// t_n_check. The widened column's CHECK must take another name and leave the
// excluded DEFAULT in place.
func TestMigrationsNumberASQLServerCheckPastTheDefaultOfAnExcludedColumn_HappyPath(t *testing.T) {
	c := qt.New(t)
	const source = "CREATE TABLE u (id int PRIMARY KEY, m int);\nCREATE TABLE t (id int PRIMARY KEY, n %s CHECK (n > 0));\n"
	desired := append(sqlServerSources(c, fmt.Sprintf(source, "bigint"), ""), "--exclude", "u.m")
	restored := append(sqlServerSources(c, fmt.Sprintf(source, "int"), ""), "--exclude", "u.m")

	cycle := sqlServerMigrationCycle(c, []string{
		"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)",
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
	}, desired, restored)

	c.Assert(cycle.up, qt.DeepEquals, []string{"t t_n_check1 ([n]>(0))"})
	c.Assert(cycle.constraints, qt.Contains, "u.t_n_check D m ((0))")
	c.Assert(cycle.again, qt.DeepEquals, cycle.up)
}

// TestMigrationsNameASQLServerCheckPastAForeignKeyName_HappyPath adds t, whose
// column n_check references u, and fk_t with a CHECK nobody named on n, and
// runs the migration through a whole cycle (zfkc). The foreign key derives
// fk_t_n_check, the CHECK derives the same name, and SQL Server keeps
// constraint names per schema, so the CHECK takes fk_t_n_check1. The plan
// after each up is synced. Asked about under fk_t_n_check, a name the
// comparison gives it before it names the foreign keys, the CHECK on the
// server is never matched, and every later plan drops and adds it again.
func TestMigrationsNameASQLServerCheckPastAForeignKeyName_HappyPath(t *testing.T) {
	c := qt.New(t)
	held := "CREATE TABLE u (id int PRIMARY KEY);\n"
	desired := sqlServerSources(c, held+
		"CREATE TABLE t (id int PRIMARY KEY, n_check int REFERENCES u (id));\n"+
		"CREATE TABLE fk_t (id int PRIMARY KEY, n int CHECK (n > 0));\n", "")

	cycle := sqlServerMigrationCycle(c, []string{"CREATE TABLE u (id int PRIMARY KEY)"}, desired, sqlServerSources(c, held, ""))

	c.Assert(cycle.up, qt.DeepEquals, []string{"fk_t fk_t_n_check1 ([n]>(0))"})
	c.Assert(cycle.down, qt.IsNil)
	c.Assert(cycle.holders, qt.IsNil)
	c.Assert(cycle.again, qt.DeepEquals, cycle.up)
}

// TestMigrationsReclaimASQLServerNameAfterTheConstraintThatHoldsIt_HappyPath
// adds a table whose constraint takes the name of a synonym the file leaves
// out, and runs the migration through a whole cycle: a CHECK named nt_n_check
// (zsyn5), a CHECK nobody named, which derives nt_n_check (zsyn5u), and a
// foreign key nobody named on t.n_check, which derives fk_t_n_check (zfksd),
// a DEFAULT named df_x (zdf), and a primary key nobody named, which the
// render writes as nt_pkey (zsyn5p). The up drops the synonym ahead of the table, and the down creates
// it again after it drops the table. Created ahead of the table removals, the
// synonym meets the constraint that still holds its name, the down fails with
// error 2714, and the migration is left dirty.
//
// Where the file keeps the synonym, the constraint passes over its name: the
// CHECK takes nt_n_check1 (zsyn5k), the primary key nt_pkey1 (zpks), and the
// foreign key its name with a hashed suffix (zfks). Under the plain name each
// fails the up with error 2714. So does a key the plan adds to a table the
// database holds without one (zpka), and the down drops it as nt_pkey1: named
// for the rollback's declaration, nt_pkey, the drop names the synonym.
func TestMigrationsReclaimASQLServerNameAfterTheConstraintThatHoldsIt_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		synonym     string
		before      []string
		table       string
		keep        bool
		constraints []string
		holders     []string
	}{
		{
			name: "zsyn5: a CHECK named as the synonym", synonym: "nt_n_check",
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int CONSTRAINT nt_n_check CHECK (n > 0));\n",
			constraints: []string{"nt.nt_n_check C ([n]>(0))", "nt.nt_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_n_check"},
		},
		{
			name: "zsyn5u: a CHECK nobody named", synonym: "nt_n_check",
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			constraints: []string{"nt.nt_n_check C ([n]>(0))", "nt.nt_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_n_check"},
		},
		{
			name: "zfksd: a foreign key nobody named", synonym: "fk_t_n_check",
			table:       "CREATE TABLE t (id int PRIMARY KEY, n_check int REFERENCES u (id));\n",
			constraints: []string{"t.fk_t_n_check F -> u (id)", "t.t_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.fk_t_n_check"},
		},
		{
			name: "zdf: a DEFAULT named as the synonym", synonym: "df_x",
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int CONSTRAINT df_x DEFAULT 0);\n",
			constraints: []string{"nt.df_x D n ((0))", "nt.nt_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.df_x"},
		},
		{
			name: "zsyn5p: a primary key nobody named", synonym: "nt_pkey",
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int);\n",
			constraints: []string{"nt.nt_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_pkey"},
		},
		{
			name: "zpks: a primary key nobody named beside a synonym the file keeps", synonym: "nt_pkey", keep: true,
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int);\n",
			constraints: []string{"nt.nt_pkey1 PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_pkey"},
		},
		{
			name: "zpka: a primary key nobody named, added beside a synonym the file keeps", synonym: "nt_pkey", keep: true,
			before:      []string{"CREATE TABLE nt (id int NOT NULL, n int)"},
			table:       "CREATE TABLE nt (id int NOT NULL PRIMARY KEY, n int);\n",
			constraints: []string{"nt.nt_pkey1 PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_pkey"},
		},
		{
			name: "zfks: a foreign key nobody named beside a synonym the file keeps", synonym: "fk_t_n_check", keep: true,
			table:       "CREATE TABLE t (id int PRIMARY KEY, n_check int REFERENCES u (id));\n",
			constraints: []string{"t.fk_t_n_check_c4743e2c F -> u (id)", "t.t_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.fk_t_n_check"},
		},
		{
			name: "zsyn5k: a CHECK nobody named beside a synonym the file keeps", synonym: "nt_n_check", keep: true,
			table:       "CREATE TABLE nt (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			constraints: []string{"nt.nt_n_check1 C ([n]>(0))", "nt.nt_pkey PK (id)", "u.* PK (id)"},
			holders:     []string{"SYNONYM dbo.nt_n_check"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := append([]string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM " + test.synonym + " FOR dbo.u"}, test.before...)
			kept := map[bool]string{true: "CREATE SYNONYM " + test.synonym + " FOR dbo.u;\n"}[test.keep]
			desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+test.table+kept, "")

			cycle := sqlServerMigrationCycle(c, held, desired, sqlServerSources(c, strings.Join(held, ";\n")+";\n", ""))

			c.Assert(cycle.constraints, qt.DeepEquals, test.constraints)
			c.Assert(cycle.holders, qt.DeepEquals, test.holders)
			c.Assert(cycle.constraintsAgain, qt.DeepEquals, test.constraints)
		})
	}
}

// TestMigrationsCreateASQLServerSynonymAheadOfTheViewThatReadsIt_HappyPath
// runs a view over a synonym through a whole cycle. SQL Server resolves the
// names of a view when it creates it, so the synonym the view reads has to
// exist first; a synonym created in the dependent window, after the views,
// fails the view with error 208 and leaves the migration dirty. The up of a
// new view over a new synonym (zfwd) creates the synonym first, and so does
// the down of a view moved off a synonym the plan drops (zdep3c). Where the
// synonym is named t_n_check and the plan changes the type of n under its
// CHECK (zdep3), the down creates the synonym after the column change gives
// the CHECK back its server name and before the view. A synonym nt_pkey
// beside the drop of nt, whose key the server named, is created ahead of the
// view too (zsyn19): nothing holds nt_pkey, and waiting for the drop of nt,
// the synonym would come after the view, and the plan is refused.
func TestMigrationsCreateASQLServerSynonymAheadOfTheViewThatReadsIt_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		held    []string
		desired string
		holders []string
	}{
		{
			name:    "zfwd: the up of a new view over a new synonym",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
		},
		{
			name: "zdep3c: the down of a view moved off a synonym the plan drops",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u", "CREATE TABLE t (id int PRIMARY KEY)",
				"CREATE VIEW v AS SELECT id FROM dbo.s"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY);\nCREATE VIEW v AS SELECT id, 1 AS one FROM dbo.u;\n",
			holders: []string{"SYNONYM dbo.s"},
		},
		{
			name: "zdep3: the down of a view moved off a synonym that holds the name of a CHECK",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM t_n_check FOR dbo.u",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))", "INSERT INTO t VALUES (1, 5)",
				"CREATE VIEW v AS SELECT id FROM dbo.t_n_check"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n" +
				"CREATE VIEW v AS SELECT id, 1 AS one FROM dbo.u;\n",
			holders: []string{"SYNONYM dbo.t_n_check"},
		},
		{
			name:    "zsyn19: the up of a synonym named as the key of a dropped table, which the server named",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE nt (id int PRIMARY KEY)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM nt_pkey FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.nt_pkey;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			restored := sqlServerSources(c, strings.Join(slices.DeleteFunc(slices.Clone(test.held), isSQLServerInsert), ";\n")+";\n", "")

			cycle := sqlServerMigrationCycle(c, test.held, sqlServerSources(c, test.desired, ""), restored)

			c.Assert(cycle.holders, qt.DeepEquals, test.holders)
		})
	}
}

// isSQLServerInsert reports whether statement writes rows rather than
// declaring an object, so a schema file of the held objects leaves it out.
func isSQLServerInsert(statement string) bool {
	return strings.HasPrefix(statement, "INSERT ")
}

// sqlServerCheckedTable is a Go source of the table t with a CHECK nobody
// named on n, of type n, under the annotation above when it is not empty.
func sqlServerCheckedTable(n, above string) string {
	return "package models\n\n" + above + `
//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="n" type="` + n + `" check="n > 0"
	N int64
	//ptah:schema:field name="owner" type="INT"
	Owner int
}
`
}

// sqlServerSources writes a SQL schema file of sqlText and a Go entity
// directory of goText, each only when it is not empty, and answers the source
// flags of `migrations generate` that read them.
func sqlServerSources(c *qt.C, sqlText, goText string) []string {
	c.Helper()
	var flags []string
	if goText != "" {
		models := filepath.Join(c.TempDir(), "models")
		c.Assert(os.MkdirAll(models, 0o750), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(models, "models.go"), []byte(goText), 0o600), qt.IsNil)
		flags = append(flags, "--root-dir", models)
	}
	if sqlText != "" {
		flags = append(flags, "--schema-file", sqlServerSchemaFile(c, sqlText))
	}
	return flags
}

// sqlServerCycle is what a migration through a whole cycle leaves: the CHECKs
// after the first up, after the down and after the second up, the synonyms
// and security policies after the down, and every constraint after each up
// ([sqlServerConstraintRows]).
type sqlServerCycle struct {
	up, down, again, holders      []string
	constraints, constraintsAgain []string
}

// sqlServerMigrationCycle builds a database with the held statements and
// generates the migration of the desired source flags against it. It applies
// the migration, rolls it back to version 0, and generates and applies the
// migration again. It asserts that each step succeeds and that a migration
// generated after each up from desired, and after the down from restored,
// finds the schema synced.
//
// The second up generates its migration again rather than applying the first
// one twice: the first drops the CHECK under the name the server gave it, and
// the CHECK the down adds back takes another.
func sqlServerMigrationCycle(c *qt.C, held, desired, restored []string) sqlServerCycle {
	c.Helper()
	database := sqlServerTableOf(c, held...)
	migrations := sqlServerGeneratedMigration(c, database, desired)
	var cycle sqlServerCycle
	sqlServerMigrationsUp(c, database, migrations)
	cycle.up = sqlServerNamedCheckRows(c, database)
	cycle.constraints = sqlServerConstraintRows(c, database)
	sqlServerSyncedWith(c, database, desired)
	rolledBack := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rolledBack.Stdout, rolledBack.Stderr))
	cycle.down = sqlServerCheckRows(c, database)
	cycle.holders = sqlServerNameHolderRows(c, database)
	sqlServerSyncedWith(c, database, restored)
	sqlServerMigrationsUp(c, database, sqlServerGeneratedMigration(c, database, desired))
	cycle.again = sqlServerNamedCheckRows(c, database)
	cycle.constraintsAgain = sqlServerConstraintRows(c, database)
	sqlServerSyncedWith(c, database, desired)
	return cycle
}

// sqlServerGeneratedMigration generates the migration of the source flags
// against the database at url into a directory of its own, asserts that it
// succeeds, and answers the directory.
func sqlServerGeneratedMigration(c *qt.C, url string, sources []string) string {
	c.Helper()
	migrations := filepath.Join(c.TempDir(), "migrations")
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{},
		append([]string{"migrations", "generate", "--db-url", url, "--migrations-dir", migrations}, sources...)...,
	)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	return migrations
}

// sqlServerMigrationsUp applies the migrations directory to the database at
// url and asserts that it succeeds.
func sqlServerMigrationsUp(c *qt.C, url, migrations string) {
	c.Helper()
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", url,
		"--migrations-dir", migrations, "--allow-destructive")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
}

// sqlServerSyncedWith asserts that a migration generated against the
// database at url from the source flags finds the schema synced.
func sqlServerSyncedWith(c *qt.C, url string, sources []string) {
	c.Helper()
	again := clirun.Run(c, clirun.Ptah, clirun.Options{},
		append([]string{"migrations", "generate", "--db-url", url, "--migrations-dir", filepath.Join(c.TempDir(), "again")}, sources...)...,
	)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced with")
}

// sqlServerNameHolderRows answers the synonyms and security policies of the
// database at url, as `kind schema.name` rows in order.
func sqlServerNameHolderRows(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(type_desc COLLATE DATABASE_DEFAULT, ' ', SCHEMA_NAME(schema_id) COLLATE DATABASE_DEFAULT, '.', name COLLATE DATABASE_DEFAULT)
		FROM sys.objects WHERE type IN ('SN', 'SP') ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var holders []string
	for rows.Next() {
		var holder string
		c.Assert(rows.Scan(&holder), qt.IsNil)
		holders = append(holders, holder)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return holders
}

// TestMigrationsChangeASQLServerColumnUnderACheckNameAnotherTableGivesUp_HappyPath
// widens n under a CHECK the server named, which comes back as t_n_check,
// while u holds a constraint of that name that the file drops: a CHECK, in
// either case, a foreign key, or a unique constraint, alone or under a foreign
// key c.fk_c that the file drops too. SQL Server holds constraint names per
// schema, without regard to case under the default collation, so the up drops
// u's constraint ahead of the column change, after c.fk_c, the next plan
// finds nothing to do, and the down adds u's constraint back after its own
// column change has dropped t_n_check, then c.fk_c. Dropped with the
// removals, after the column change, u's constraint still holds the name when
// t's CHECK comes back: the ADD fails with error 2714 and the migration is
// left dirty. Dropped ahead without c.fk_c, the unique constraint is refused
// with error 3725.
func TestMigrationsChangeASQLServerColumnUnderACheckNameAnotherTableGivesUp_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		down     []string
	}{
		{
			name:     "a CHECK in the same case",
			held:     []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int);\n",
			down:     []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name:     "a CHECK in another case",
			held:     []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT T_N_CHECK CHECK (m > 0))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int);\n",
			down:     []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name:     "a foreign key",
			held:     []string{"CREATE TABLE p (id int PRIMARY KEY)", "CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check FOREIGN KEY (m) REFERENCES p (id))"},
			document: "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE u (id int PRIMARY KEY, m int);\n",
			down:     []string{"1 0 0 ([n]>(0))"},
		},
		{
			name:     "a unique constraint",
			held:     []string{"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check UNIQUE (m))"},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int);\n",
			down:     []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "a unique constraint under a foreign key the file drops",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check UNIQUE (m))",
				"CREATE TABLE c (id int PRIMARY KEY, u_m int, CONSTRAINT fk_c FOREIGN KEY (u_m) REFERENCES u (m))",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int);\nCREATE TABLE c (id int PRIMARY KEY, u_m int);\n",
			down:     []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := slices.Concat(test.held, []string{"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))", "INSERT INTO t VALUES (1, 5)"})

			up, down := sqlServerMigrationRoundTrip(c, held, test.document+"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n")

			c.Assert(up, qt.DeepEquals, []string{"t t_n_check ([n]>(0))"})
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsChangeASQLServerColumnBesideADefaultOfTheCheckName_HappyPath
// widens n under a CHECK the server named, which comes back as t_n_check,
// where a default holds that name and the file drops the default or gives it
// another name, on another table or on t. The plan drops or renames a default
// with the column changes, ahead of the CHECKs that come back, so the up adds
// t_n_check, the next plan finds nothing to do, and the down adds the default
// back under t_n_check after its own column change has dropped the CHECK.
func TestMigrationsChangeASQLServerColumnBesideADefaultOfTheCheckName_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		up       []string
		down     []string
	}{
		{
			name: "a default of another table the file drops",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int);\nCREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up:       []string{"t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.* PK (id)"},
			down:     []string{"t.* C ([n]>(0))", "t.* PK (id)", "u.* PK (id)", "u.t_n_check D m ((0))"},
		},
		{
			name: "a default of another table the file renames",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT T_N_CHECK DEFAULT 0)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT u_m_df DEFAULT 0);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up:   []string{"t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.* PK (id)", "u.u_m_df D m ((0))"},
			down: []string{"t.* C ([n]>(0))", "t.* PK (id)", "u.* PK (id)", "u.T_N_CHECK D m ((0))"},
		},
		{
			name: "a default of the table the file drops",
			held: []string{
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), m int CONSTRAINT t_n_check DEFAULT 0)",
				"INSERT INTO t VALUES (1, 5, 0)",
			},
			document: "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0), m int);\n",
			up:       []string{"t.* PK (id)", "t.t_n_check C ([n]>(0))"},
			down:     []string{"t.* C ([n]>(0))", "t.* PK (id)", "t.t_n_check D m ((0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerRoundTrip(c, test.held, test.document, sqlServerConstraintRows, sqlServerConstraintRows)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestSchemaApplyRefusesASQLServerCheckNameHeldPastTheColumnChange_FailurePath
// widens n under a CHECK the server named, which comes back as t_n_check,
// where another constraint holds that name past the column change. Either the
// plan drops it only after the change -- a unique constraint of t that the
// file drops, or a CHECK of a table the file drops, whose rollback would
// create u with its CHECK before its own column change frees the name -- or
// the name stays: a key or a default of a table the file does not change,
// which the file declares without a name and so keeps under the name the
// database holds, or a key the file drops and adds back under its name. The
// plan is refused before any statement runs, naming the holder and a remedy
// that works for it, and the database keeps its CHECKs and n its type.
// Planned, the ADD fails with error 2714.
func TestSchemaApplyRefusesASQLServerCheckNameHeldPastTheColumnChange_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		want     string
		checks   []string
	}{
		{
			name: "a unique constraint of the table",
			held: []string{
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), CONSTRAINT t_n_check UNIQUE (id))",
			},
			document: "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:     `which UNIQUE constraint "t_n_check" of table "t" holds until after the column change; ` + dropFirst,
			checks:   []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "a CHECK of a table the file drops",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int, CONSTRAINT t_n_check CHECK (m > 0))",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
			document: "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:     `which CHECK constraint "t_n_check" of table "u" holds until after the column change; ` + dropFirst,
			checks:   []string{"0 0 0 ([m]>(0))", "1 0 0 ([n]>(0))"},
		},
		{
			name: "a primary key of a table the file keeps",
			held: []string{
				"CREATE TABLE u (id int CONSTRAINT t_n_check PRIMARY KEY)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:     `which PRIMARY KEY constraint "t_n_check" of table "u" holds past the column change; ` + renameFirst,
			checks:   []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "a unique constraint of a table the file keeps",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check UNIQUE)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int UNIQUE);\nCREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:     `which UNIQUE constraint "t_n_check" of table "u" holds past the column change; ` + renameFirst,
			checks:   []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "a default of a table the file keeps",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
			document: "CREATE TABLE u (id int PRIMARY KEY, m int DEFAULT 0);\nCREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:     `which DEFAULT constraint "t_n_check" of table "u" holds past the column change; ` + renameFirst,
			checks:   []string{"1 0 0 ([n]>(0))"},
		},
		{
			name: "a primary key the file adds back under its name",
			held: []string{
				"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT t_n_check PRIMARY KEY (id))",
				"CREATE TABLE c1 (id int PRIMARY KEY, u_id int CONSTRAINT fk1 REFERENCES u (id))",
				"CREATE TABLE c2 (id int PRIMARY KEY, u_id int CONSTRAINT fk2 REFERENCES u (id))",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
			document: "CREATE TABLE u (id int NOT NULL, k int NOT NULL PRIMARY KEY);\n" +
				"CREATE TABLE c1 (id int PRIMARY KEY, u_id int);\n" +
				"CREATE TABLE c2 (id int PRIMARY KEY, u_id int CONSTRAINT fk2 REFERENCES u (k));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			want:   `which PRIMARY KEY constraint "t_n_check" of table "u" holds past the column change; ` + renameFirst,
			checks: []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.held...)
			document := sqlServerSchemaFile(c, test.document)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, `it comes back as "t_n_check", `+test.want)
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, test.checks)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
		})
	}
}

// TestMigrationsReleaseASQLServerViewAheadOfTheCheckTakingItsName_HappyPath
// widens t.n under a CHECK nobody named, which comes back as t_n_check, while
// the file drops the view t_n_check, and runs the migration through a whole
// cycle (zdv). The up drops the view ahead of the column change and the CHECK
// takes the plain name; the down drops the CHECK with its column change and
// creates the view after it; a plan after each step finds nothing to do.
// Dropped with the other views, after the column change, the view still holds
// the name when the CHECK comes back, and the up fails with error 2714
// (stokaro/ptah#7415).
func TestMigrationsReleaseASQLServerViewAheadOfTheCheckTakingItsName_HappyPath(t *testing.T) {
	c := qt.New(t)
	held := []string{
		"CREATE TABLE u (id int PRIMARY KEY)",
		"CREATE VIEW t_n_check AS SELECT id FROM dbo.u",
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
		"INSERT INTO t VALUES (1, 5)",
	}
	desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n", "")
	restored := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE VIEW t_n_check AS SELECT id FROM dbo.u;\n"+
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n", "")

	cycle := sqlServerMigrationCycle(c, held, desired, restored)

	c.Assert(cycle.up, qt.DeepEquals, []string{"t t_n_check ([n]>(0))"})
	c.Assert(cycle.down, qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
	c.Assert(cycle.again, qt.DeepEquals, []string{"t t_n_check ([n]>(0))"})
}

// TestMigrationsRefuseASQLServerCheckNameAnObjectTheFileDropsHolds_FailurePath
// widens t.n under a CHECK nobody named, which comes back as t_n_check, while
// the file drops a table (zdt) or a function (zdf) of that name. The plan
// drops those after the column change and is not reordered to drop first, so
// it is refused before anything runs, naming the derived name and the holder,
// and the database keeps the int column and both objects. Planned, the up
// fails with error 2714, and the down creates the table before it drops the
// CHECK (stokaro/ptah#7415). The control names the CHECK t_n_positive in the
// file, so it comes back under that name and the up drops the table after the
// column change (zdn).
func TestMigrationsRefuseASQLServerCheckNameAnObjectTheFileDropsHolds_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		holder    string
		want      string
		namespace string
	}{
		{
			name: "zdt: a table", holder: "CREATE TABLE t_n_check (id int PRIMARY KEY)", want: `table "dbo.t_n_check" holds that name`,
			namespace: "t U,t_n_check U,u U",
		},
		{
			name: "zdf: a function", holder: "CREATE FUNCTION dbo.t_n_check() RETURNS int AS BEGIN RETURN 1 END",
			want: `function "dbo.t_n_check" holds that name`, namespace: "t U,t_n_check FN,u U",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c,
				"CREATE TABLE u (id int PRIMARY KEY)", test.holder,
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))", "INSERT INTO t VALUES (1, 5)")
			desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n", "")

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{},
				append([]string{"migrations", "generate", "--db-url", database, "--migrations-dir", filepath.Join(c.TempDir(), "m")}, desired...)...)

			c.Assert(generated.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(generated.Stderr, qt.Contains, `the CHECK on table "t" comes back after the change of its column under "t_n_check", `+
				`the name Ptah derives for it, because the declaration names none, and `+test.want)
			c.Assert(generated.Stderr, qt.Contains, "declare a name for the CHECK, or make the change in two migrations")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
			c.Assert(sqlServerNamespaceRows(c, database), qt.Matches, `CK__t__n__[0-9A-F]+ C,`+test.namespace)
		})
	}
	t.Run("zdn: control: a CHECK the file names", func(t *testing.T) {
		c := qt.New(t)
		database := sqlServerTableOf(c,
			"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE t_n_check (id int PRIMARY KEY)",
			"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))", "INSERT INTO t VALUES (1, 5)")
		desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
			"CREATE TABLE t (id int PRIMARY KEY, n bigint CONSTRAINT t_n_positive CHECK (n > 0));\n", "")

		sqlServerMigrationsUp(c, database, sqlServerGeneratedMigration(c, database, desired))

		c.Assert(sqlServerNamedCheckRows(c, database), qt.DeepEquals, []string{"t t_n_positive ([n]>(0))"})
		c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
		sqlServerSyncedWith(c, database, desired)
	})
}

// The remedies a refusal of a CHECK name held past a column change gives: a
// holder the plan drops after the change frees the name when it goes first,
// and one whose name stays frees it only under another name.
const (
	dropFirst   = "give the CHECK a name no constraint in the schema holds, or drop that constraint in a change of its own first"
	renameFirst = "give the CHECK a name no constraint in the schema holds, in the same change, " +
		"or give that constraint another name in a change of its own first"
)

// TestSchemaApplyRefusesASQLServerCheckBesideAKeptDefaultOfItsName_FailurePath
// adds a CHECK nobody named on t.n, which derives t_n_check, while u.m holds
// a DEFAULT named t_n_check that the file declares without a name and so
// keeps: on the table t holds, and on a table t the file adds. A named
// DEFAULT is a constraint of its own in the schema's name space, so the plan
// is refused before any statement runs, naming the DEFAULT and its table, and
// the database keeps no CHECK. Planned, the ADD fails with error 2714
// (r7397).
func TestSchemaApplyRefusesASQLServerCheckBesideAKeptDefaultOfItsName_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		held []string
	}{
		{
			name: "a CHECK added to a table the database holds",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)", "CREATE TABLE t (id int PRIMARY KEY, n int)"},
		},
		{
			name: "a CHECK of a table the file adds",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.held...)
			document := sqlServerSchemaFile(c, "CREATE TABLE u (id int PRIMARY KEY, m int DEFAULT 0);\n"+
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n")

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, "the plan creates constraint dbo.t_n_check on dbo.t, and the database keeps "+
				"default constraint dbo.t_n_check on dbo.u, which are one name")
			c.Assert(sqlServerCheckRows(c, database), qt.IsNil)
		})
	}
}

// TestSchemaApplyCreatesASQLServerTableBesideAKeptNamedDefault_HappyPath
// creates a new table beside a DEFAULT the database keeps under a different
// name. Sharing the same schema with the DEFAULT leaves the new table and
// its key free to take their names.
func TestSchemaApplyCreatesASQLServerTableBesideAKeptNamedDefault_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE u (id int CONSTRAINT pk_u PRIMARY KEY, m int CONSTRAINT df_x DEFAULT 0)")
	document := sqlServerSchemaFile(c, "CREATE TABLE u (id int CONSTRAINT pk_u PRIMARY KEY, m int DEFAULT 0);\n"+
		"CREATE TABLE t (id int CONSTRAINT pk_t PRIMARY KEY);\n")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	constraints := sqlServerConstraintRows(c, database)
	c.Assert(constraints, qt.Contains, "t.pk_t PK (id)")
	c.Assert(constraints, qt.Contains, "u.df_x D m ((0))")
}

// TestSchemaInspectDescribesASQLServerCheckBesideANamedOne_HappyPath reads a
// database holding a CHECK the server named beside one the author named
// t_check back as the document schema inspect writes, and plans the document
// against the database it came from. The reader numbers the unlabeled check
// block past every name the schema declares, so the plan finds nothing to do.
// Named after its table alone, the block repeats t_check, and the document
// is refused as declaring one constraint twice (stokaro/ptah#7385).
func TestSchemaInspectDescribesASQLServerCheckBesideANamedOne_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
	}{
		{
			name:  "on the same table",
			setup: []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int, CONSTRAINT t_check CHECK (m > 0))"},
		},
		{
			name: "on another table",
			setup: []string{
				"CREATE TABLE dbo.u (id int PRIMARY KEY, m int, CONSTRAINT t_check CHECK (m > 0))",
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0))",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "hcl")
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
			document := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(document, []byte(inspected.Stdout), 0o600), qt.IsNil)

			compared := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)

			c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
			c.Assert(compared.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestSchemaRenderNamesASQLServerKeyPastASynonym_HappyPath renders a file
// that declares nt, whose primary key nobody named, beside a synonym nt_pkey,
// and runs the render on an empty database. The key takes nt_pkey1, the name
// a plan of the same file gives it, so the render runs and the next plan finds
// the database synced. Rendered as nt_pkey, the CREATE SYNONYM fails with
// error 2714.
func TestSchemaRenderNamesASQLServerKeyPastASynonym_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE SYNONYM nt_pkey FOR dbo.u;\n"+
		"CREATE TABLE nt (id int NOT NULL PRIMARY KEY, n int);\n", "")
	database := sqlServerTableOf(c)

	rendered := clirun.Run(c, clirun.Ptah, clirun.Options{}, append([]string{"schema", "render", "--dialect", "sqlserver"}, desired...)...)
	c.Assert(rendered.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", rendered.Stderr))
	conn := connectDevDialect(c, database)
	for _, batch := range sqlServerBatches(rendered.Stdout) {
		_, err := conn.ExecContext(c.Context(), batch)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", batch))
	}

	c.Assert(sqlServerConstraintRows(c, database), qt.DeepEquals, []string{"nt.nt_pkey1 PK (id)", "u.u_pkey PK (id)"})
	c.Assert(sqlServerNameHolderRows(c, database), qt.DeepEquals, []string{"SYNONYM dbo.nt_pkey"})
	sqlServerSyncedWith(c, database, desired)
}

// TestSchemaRenderNamesALongSQLServerKeyPastASynonym_HappyPath renders, and
// then plans, a table whose 128-character name fills the limit with the
// hashed key name, beside a synonym that holds that name. The key takes the
// numbered name cut to 128 characters, which the server accepts. With the
// number appended, the render wrote a 129-character name, which the server
// refuses with error 103 (stokaro/ptah#7464).
func TestSchemaRenderNamesALongSQLServerKeyPastASynonym_HappyPath(t *testing.T) {
	c := qt.New(t)
	table := strings.Repeat("k", 128)
	desired := sqlServerSources(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE SYNONYM ["+sqlservername.PrimaryKey(table)+"] FOR dbo.u;\n"+
		"CREATE TABLE ["+table+"] (id int NOT NULL PRIMARY KEY, n int);\n", "")
	rendered := clirun.Run(c, clirun.Ptah, clirun.Options{}, append([]string{"schema", "render", "--dialect", "sqlserver"}, desired...)...)
	c.Assert(rendered.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", rendered.Stderr))
	database := sqlServerTableOf(c)
	conn := connectDevDialect(c, database)
	for _, batch := range sqlServerBatches(rendered.Stdout) {
		_, err := conn.ExecContext(c.Context(), batch)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", batch))
	}
	planned := sqlServerTableOf(c)
	sqlServerMigrationsUp(c, planned, sqlServerGeneratedMigration(c, planned, desired))

	want := []string{table + "." + sqlservername.NumberedPrimaryKey(table, 1) + " PK (id)", "u.u_pkey PK (id)"}
	c.Assert(sqlServerConstraintRows(c, database), qt.DeepEquals, want)
	c.Assert(sqlServerConstraintRows(c, planned), qt.DeepEquals, want)
	sqlServerSyncedWith(c, database, desired)
}

// sqlServerNamespaceRows answers the tables, views, synonyms, sequences,
// scalar functions and CHECKs of the database at url as `name type` rows
// joined by commas, in name order. They share one namespace of a schema. The tables the migrations
// record their runs in are left out.
func sqlServerNamespaceRows(c *qt.C, url string) string {
	c.Helper()
	return readCaseOnlyFact(c, url, `SELECT ISNULL(STRING_AGG(CONCAT(name, N' ', RTRIM(type)) COLLATE Latin1_General_BIN, N',')
			WITHIN GROUP (ORDER BY name COLLATE Latin1_General_BIN), N'')
		FROM sys.objects WHERE is_ms_shipped = 0 AND type IN ('U', 'V', 'SN', 'SO', 'FN', 'C')
			AND name NOT LIKE N'ptah[_]%' AND name NOT LIKE N'schema[_]migrations%'`)
}

// TestMigrationsGiveASQLServerNameToAnotherKindOfObject_HappyPath runs a
// migration that gives a name one object of a schema holds to an object of
// another kind, through a whole cycle. SQL Server keeps tables, views,
// synonyms and constraints in one namespace of a schema, so the up removes
// the holder before it creates the new object, and the down does the same the
// other way round. A table s replaced with a synonym s (zts) and a synonym
// replaced with a table (zst) each fail with error 2714 when the create runs
// first, and so does a view, a sequence or a function replaced with a synonym
// or the other way round (k1 to k6); CREATE OR ALTER FUNCTION beside the
// synonym fails too. A CHECK s whose name a synonym that a new view reads
// takes (zck), and a synonym t_n_check that a view reads whose name a CHECK
// takes (zckr), need the CHECK dropped ahead of the views: the view resolves
// the synonym when it is created, and the synonym exists only once the CHECK
// is gone, and so does a CHECK over a column the plan widens, which goes once
// (zckt). A foreign key goes ahead of the views the same way, in the up and in
// the down (zfk, zfkr; stokaro/ptah#7462). A view S that a synonym s a new view reads replaces is dropped ahead
// of the views under a case-insensitive collation (zvs): dropped with the
// other views, it held the name until after the view that reads the
// synonym, and the plan was refused although that order exists
// (stokaro/ptah#7472). Under Latin1_General_CS_AS a table S and a synonym s
// are two names, so a synonym s that a new view reads goes ahead of the view
// while the plan drops S (cs1); read as one name, the plan is refused.
func TestMigrationsGiveASQLServerNameToAnotherKindOfObject_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		collation string
		held      []string
		desired   string
		up        string
		down      string
	}{
		{
			name:    "k1: a view s replaced with a synonym s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE VIEW s AS SELECT id FROM dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\n",
			up:      "s SN,u U",
			down:    "s V,u U",
		},
		{
			name:    "k2: a synonym s replaced with a view s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE VIEW s AS SELECT id FROM dbo.u;\n",
			up:      "s V,u U",
			down:    "s SN,u U",
		},
		{
			name:    "k3: a sequence s replaced with a synonym s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SEQUENCE s AS bigint START WITH 1"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\n",
			up:      "s SN,u U",
			down:    "s SO,u U",
		},
		{
			name:    "k4: a synonym s replaced with a sequence s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SEQUENCE s AS bigint START WITH 1;\n",
			up:      "s SO,u U",
			down:    "s SN,u U",
		},
		{
			name:    "k5: a function s replaced with a synonym s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE FUNCTION dbo.s() RETURNS int AS BEGIN RETURN 1 END"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\n",
			up:      "s SN,u U",
			down:    "s FN,u U",
		},
		{
			name:    "k6: a synonym s replaced with a function s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE FUNCTION dbo.s() RETURNS int AS BEGIN RETURN 1 END;\n",
			up:      "s FN,u U",
			down:    "s SN,u U",
		},
		{
			name:      "cs1: a synonym s a new view reads beside a table S the plan drops, case-sensitive",
			collation: "Latin1_General_CS_AS",
			held:      []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE S (id int)"},
			desired:   "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:        "s SN,u U,v V",
			down:      "S U,u U",
		},
		{
			name:    "zvs: a view S dropped for a synonym s a new view reads, case-insensitive",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE VIEW S AS SELECT id FROM dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:      "s SN,u U,v V",
			down:    "S V,u U",
		},
		{
			name: "zckt: a CHECK s over a widened column whose name a synonym a new view reads takes",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE t (id int PRIMARY KEY, n int CONSTRAINT s CHECK (n > 0))"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n bigint);\n" +
				"CREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:   "s SN,t U,u U,v V",
			down: "s C,t U,u U",
		},
		{
			name: "zfk: a foreign key s whose name a synonym a new view reads takes",
			held: []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE t (id int PRIMARY KEY, uid int CONSTRAINT s REFERENCES u (id))"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, uid int);\n" +
				"CREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:   "s SN,t U,u U,v V",
			down: "t U,u U",
		},
		{
			name:      "cs2: t releases a foreign key name while T is dropped, case-sensitive",
			collation: "Latin1_General_CS_AS",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE T (id int)",
				"CREATE TABLE t (id int PRIMARY KEY, uid int CONSTRAINT s REFERENCES u (id))",
			},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, uid int);\n" +
				"CREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:   "s SN,t U,u U,v V",
			down: "T U,t U,u U",
		},
		{
			name: "zfkr: a synonym a view reads whose name a foreign key takes",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u",
				"CREATE TABLE t (id int PRIMARY KEY, uid int)", "CREATE VIEW v AS SELECT id FROM dbo.s",
			},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, uid int CONSTRAINT s REFERENCES u (id));\n",
			up:      "t U,u U",
			down:    "s SN,t U,u U,v V",
		},
		{
			name:    "zts: a table s replaced with a synonym s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE s (id int PRIMARY KEY)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\n",
			up:      "s SN,u U",
			down:    "s U,u U",
		},
		{
			name:    "zst: a synonym s replaced with a table s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM s FOR dbo.u"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE s (id int PRIMARY KEY);\n",
			up:      "s U,u U",
			down:    "s SN,u U",
		},
		{
			name:    "zck: a CHECK s whose name a synonym a new view reads takes",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE t (id int PRIMARY KEY, n int CONSTRAINT s CHECK (n > 0))"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n int);\nCREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			up:      "s SN,t U,u U,v V",
			down:    "s C,t U,u U",
		},
		{
			name: "zckr: a synonym a view reads whose name a CHECK takes",
			held: []string{
				"CREATE TABLE u (id int PRIMARY KEY)", "CREATE SYNONYM t_n_check FOR dbo.u",
				"CREATE TABLE t (id int PRIMARY KEY, n int)", "CREATE VIEW v AS SELECT id FROM dbo.t_n_check",
			},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			up:      "t U,t_n_check C,u U",
			down:    "t U,t_n_check SN,u U,v V",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerDatabaseHolding(c, cmp.Or(test.collation, "SQL_Latin1_General_CP1_CI_AS"), test.held...)
			desired := sqlServerSources(c, test.desired, "")
			migrations := sqlServerGeneratedMigration(c, database, desired)

			sqlServerMigrationsUp(c, database, migrations)
			up := sqlServerNamespaceRows(c, database)
			sqlServerSyncedWith(c, database, desired)
			rolledBack := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
				"--migrations-dir", migrations, "--target", "0", "--confirm")
			c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rolledBack.Stdout, rolledBack.Stderr))

			c.Assert(up, qt.Equals, test.up)
			c.Assert(sqlServerNamespaceRows(c, database), qt.Equals, test.down)
			sqlServerSyncedWith(c, database, sqlServerSources(c, strings.Join(test.held, ";\n")+";\n", ""))
		})
	}
}

// TestMigrationsRefuseASQLServerSynonymAViewReadsWhileItsNameIsHeld_FailurePath
// creates a synonym that a new view v reads while the plan drops what holds
// its name: a table s (r24), or a table t whose DEFAULT is named DF_X, beside
// a synonym df_x under a case-insensitive collation. The view has to follow
// the synonym, and the synonym the drop of the table, which runs after the
// views, so no order exists. The generate refuses, names the view, says to
// make the change in two steps, and writes nothing. Unless the server is asked about the
// name of the DEFAULT, DF_X and df_x are not known to be one name, and the up
// fails with error 2714.
func TestMigrationsRefuseASQLServerSynonymAViewReadsWhileItsNameIsHeld_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		held    []string
		desired string
		synonym string
		rows    string
	}{
		{
			name:    "r24: a table s",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE s (id int)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM s FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.s;\n",
			synonym: "dbo.s",
			rows:    "s U,u U",
		},
		{
			name:    "a DEFAULT DF_X of a table the plan drops",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY)", "CREATE TABLE t (id int PRIMARY KEY, m int CONSTRAINT DF_X DEFAULT 0)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY);\nCREATE SYNONYM df_x FOR dbo.u;\nCREATE VIEW v AS SELECT id FROM dbo.df_x;\n",
			synonym: "dbo.df_x",
			rows:    "t U,u U",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerDatabaseHolding(c, "SQL_Latin1_General_CP1_CI_AS", test.held...)
			migrations := filepath.Join(c.TempDir(), "migrations")

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, append([]string{"migrations", "generate", "--db-url", database, "--migrations-dir", migrations},
				sqlServerSources(c, test.desired, "")...)...)

			c.Assert(generated.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s", generated.Stdout))
			c.Assert(generated.Stderr, qt.Contains, "the plan creates synonym "+test.synonym+", which view dbo.v reads, but frees its name only after view dbo.v is in place, "+
				"so no order creates synonym "+test.synonym+" before its reader; make the change in two steps, two migrations or two applies, "+
				"the first removing what holds the name and the second creating synonym "+test.synonym)
			c.Assert(generated.Stderr, qt.Not(qt.Contains), "feature step")
			c.Assert(sqlServerNamespaceRows(c, database), qt.Equals, test.rows)
			_, err := os.Stat(migrations)
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// TestMigrationsHandASQLServerDefaultNameToACheck_HappyPath runs a migration
// in which a DEFAULT and a CHECK trade a name, through a whole cycle: the
// default t_n_check of u.m is dropped or changed and a CHECK nobody named on
// t.n takes t_n_check, or the default of u.m takes the name x of a CHECK of u
// the declaration drops. SQL Server keeps constraints and defaults in one
// namespace of a schema, so each direction frees the name before it takes it
// again. The rollback that adds the default t_n_check back while the CHECK
// stands fails with error 2714, and so does the rename of df_m to x while the
// CHECK x stands (stokaro/ptah#7467). The rows read the defaults too.
func TestMigrationsHandASQLServerDefaultNameToACheck_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		held    []string
		desired string
		up      string
		down    string
	}{
		{
			name:    "the default dropped",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)", "CREATE TABLE t (id int PRIMARY KEY, n int)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY, m int);\nCREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			up:      "t U,t_n_check C,u U",
			down:    "t U,t_n_check D,u U",
		},
		{
			name:    "the default changed to one nobody named",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT t_n_check DEFAULT 0)", "CREATE TABLE t (id int PRIMARY KEY, n int)"},
			desired: "CREATE TABLE u (id int PRIMARY KEY, m int DEFAULT 1);\nCREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			up:      "t U,t_n_check C,u U",
			down:    "t U,t_n_check D,u U",
		},
		{
			name:    "the default renamed to the name of a CHECK the plan drops",
			held:    []string{"CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT df_m DEFAULT 0, CONSTRAINT x CHECK (m > 0))"},
			desired: "CREATE TABLE u (id int PRIMARY KEY, m int CONSTRAINT x DEFAULT 0);\n",
			up:      "u U,x D",
			down:    "df_m D,u U,x C",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerDatabaseHolding(c, "SQL_Latin1_General_CP1_CI_AS", test.held...)
			desired := sqlServerSources(c, test.desired, "")
			migrations := sqlServerGeneratedMigration(c, database, desired)
			rows := func() string {
				return readCaseOnlyFact(c, database, `SELECT ISNULL(STRING_AGG(CONCAT(name, N' ', RTRIM(type)) COLLATE Latin1_General_BIN, N',')
						WITHIN GROUP (ORDER BY name COLLATE Latin1_General_BIN), N'')
					FROM sys.objects WHERE is_ms_shipped = 0 AND type IN ('U', 'C', 'D')
						AND name NOT LIKE N'ptah[_]%' AND name NOT LIKE N'schema[_]migrations%' AND name NOT LIKE N'DF[_][_]%'`)
			}

			sqlServerMigrationsUp(c, database, migrations)
			up := rows()
			sqlServerSyncedWith(c, database, desired)
			rolledBack := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
				"--migrations-dir", migrations, "--target", "0", "--confirm")
			c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rolledBack.Stdout, rolledBack.Stderr))

			c.Assert(up, qt.Equals, test.up)
			c.Assert(rows(), qt.Equals, test.down)
			sqlServerSyncedWith(c, database, sqlServerSources(c, strings.Join(test.held, ";\n")+";\n", ""))
		})
	}
}
