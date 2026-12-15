//go:build integration

package integration_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// postgresSchemaCensus lists every constraint and every column of the user
// schemas of the database at url, each as its table, its name and its
// definition or type, so a migration that was rolled back leaves it equal.
func postgresSchemaCensus(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT conrelid::regclass::text || '.' || conname || ' ' || pg_get_constraintdef(oid)
		FROM pg_constraint
		WHERE connamespace NOT IN ('pg_catalog'::regnamespace, 'information_schema'::regnamespace) AND conrelid <> 0
		UNION ALL
		SELECT table_schema || '.' || table_name || '.' || column_name || ' ' || data_type
		FROM information_schema.columns
		WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
		ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var census []string
	for rows.Next() {
		var line string
		c.Assert(rows.Scan(&line), qt.IsNil)
		census = append(census, line)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return census
}

// postgresSearchPathTrap is a table t whose CHECK ck the tests drop and add
// back, a second table t in the schema s1 for the add-back to land on, and
// functions that move search_path to s1 for the rest of the transaction.
const postgresSearchPathTrap = "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\n" +
	"CREATE FUNCTION f_sp(int) RETURNS boolean LANGUAGE sql AS $$SELECT set_config('search_path', 's1', true) IS NOT NULL$$;\n" +
	"CREATE FUNCTION f_sp(numeric) RETURNS boolean LANGUAGE sql AS $$SELECT set_config('search_path', 's1', true) IS NOT NULL$$;\n" +
	"CREATE FUNCTION f_eq(int, int) RETURNS boolean LANGUAGE sql AS $$SELECT set_config('search_path', 's1', true) IS NOT NULL$$;\n" +
	"CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = f_eq);\n" +
	"CREATE FUNCTION f_vol() RETURNS int LANGUAGE sql VOLATILE AS $$SELECT length(set_config('search_path', 's1', true))$$;\n" +
	"CREATE DOMAIN d_sp AS int DEFAULT f_vol();\n" +
	"CREATE TABLE t (id int PRIMARY KEY, n int, CONSTRAINT ck CHECK (n > 0));\n"

// TestMigrationsRollBackAPostgresAddBackThatLandsElsewhere_FailurePath
// applies files that drop the CHECK ck from t, run one statement the apply
// gate allows between a drop and its add-back, and add ck back. Each
// statement runs a function that moves search_path to s1, with no call in
// its text: VALIDATE CONSTRAINT runs a NOT VALID CHECK that calls it, a CHECK
// added with a user operator runs the operator's function, a column of a
// domain whose default calls it runs the default for every row, and a type
// change runs again every CHECK on the column, here one that calls f_sp. So
// the add-back lands on s1.t. The gate cannot see this and lets the file
// through; migrations up reads ck again before the commit, finds it on
// another table, rolls the file back and names where ck went. Without the
// check each run exits 0 and ck lands on s1.t.
func TestMigrationsRollBackAPostgresAddBackThatLandsElsewhere_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{
			name: "a VALIDATE CONSTRAINT of a CHECK that calls a function",
			init: postgresSearchPathTrap + "INSERT INTO t VALUES (1, 1);\nALTER TABLE t ADD CONSTRAINT ck2 CHECK (f_sp(n)) NOT VALID;\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t VALIDATE CONSTRAINT ck2;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "a CHECK added with a user operator",
			init: postgresSearchPathTrap + "INSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ADD CONSTRAINT ck3 CHECK (n === n);\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "a column of a domain whose default calls a function",
			init: postgresSearchPathTrap + "INSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ADD COLUMN v d_sp;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "a type change under a CHECK that calls a function",
			init: postgresSearchPathTrap + "ALTER TABLE t ADD CONSTRAINT ck_f CHECK (f_sp(n::numeric));\nINSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ALTER COLUMN n TYPE bigint;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := postgresScratchDevURL(c, "ptah_add_back_check")
			dir := addBackDirectory(c, database, "", test.init, test.change)
			before := postgresSchemaCensus(c, database)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "migration 2 drops constraint ck on public.t and adds it back")
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "public.t does not hold it, and ck is on s1.t")
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "--allow-destructive")
			c.Assert(postgresSchemaCensus(c, database), qt.DeepEquals, before)
		})
	}
}

// TestMigrationsApplyAPostgresPlannerAddBack_HappyPath applies the shape a
// planner writes around a type change: drop the CHECK, change the column,
// add the CHECK back. Nothing between them runs user code, so the check
// before the commit finds ck on t with its definition and the file applies.
func TestMigrationsApplyAPostgresPlannerAddBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_add_back_check")
	dir := addBackDirectory(c, database, "", postgresSearchPathTrap+"INSERT INTO t VALUES (1, 1);\n",
		"ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ALTER COLUMN n TYPE bigint;\nALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	census := postgresSchemaCensus(c, database)
	c.Assert(census, qt.Contains, "t.ck CHECK ((n > 0))")
	c.Assert(census, qt.Contains, "public.t.n bigint")
}

// sqlServerTableSwap is a database DDL trigger that, on the first ALTER TABLE
// of dbo.t, renames t to t_old and creates another t under the name.
const sqlServerTableSwap = `CREATE TRIGGER tr_swap ON DATABASE FOR ALTER_TABLE AS
BEGIN
	SET NOCOUNT ON;
	IF EVENTDATA().value('(/EVENT_INSTANCE/ObjectName)[1]', 'sysname') = N't' AND OBJECT_ID(N'dbo.t_old') IS NULL
	BEGIN
		EXEC sp_rename N'dbo.t', N't_old';
		CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NULL);
	END
END`

// TestMigrationsRollBackASQLServerAddBackOnAReplacedTable_FailurePath applies
// a file that drops the CHECK ck_n from t and adds it back, under a database
// DDL trigger that renames t to t_old and creates another t when the drop
// runs. The add-back lands on the new, empty t, and t_old keeps the rows
// without ck_n. The gate reads the file and the starting state, which agree,
// and lets it through; migrations up reads ck_n again by the object_id of
// the table it was dropped from, finds it elsewhere, rolls the file back,
// trigger's work included, and names both tables. Without the check the run
// exits 0.
func TestMigrationsRollBackASQLServerAddBackOnAReplacedTable_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerTableSwap)
	dir := addBackDirectory(c, database, "",
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 0));\nINSERT INTO dbo.t VALUES (1, 1);\n",
		"ALTER TABLE t DROP CONSTRAINT ck_n;\nALTER TABLE t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\n")
	before := sqlServerConstraintCensus(c, database)

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
	c.Assert(up.Stdout+up.Stderr, qt.Contains,
		"migration 2 drops constraint ck_n on dbo.t and adds it back, but after its statements the table it was dropped from is now dbo.t_old and does not hold it, and ck_n is on dbo.t")
	c.Assert(sqlServerConstraintCensus(c, database), qt.DeepEquals, before)
}

// TestMigrationsApplyASQLServerPlannerAddBack_HappyPath applies the shape a
// SQL Server plan writes around a type change, which the server refuses
// under a CHECK on the column: drop the CHECK, change the column, add the
// CHECK back. The check before the commit finds ck_n on the same object_id
// with its definition, and the file applies.
func TestMigrationsApplyASQLServerPlannerAddBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	dir := addBackDirectory(c, database, "",
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 0));\nINSERT INTO dbo.t VALUES (1, 1);\n",
		"ALTER TABLE t DROP CONSTRAINT ck_n;\nALTER TABLE t ALTER COLUMN n bigint NULL;\nALTER TABLE t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerConstraintCensus(c, database), qt.Contains, "dbo.t.ck_n C  ([n]>(0)) 0")
}

// TestMigrationsRefuseAPostgresAddBackOutsideATransaction_FailurePath applies
// the planner's shape in a file that runs outside a transaction. The check
// before the commit cannot roll such a file back, so the exemption does not
// hold: migrations up refuses the file before any statement of it runs and
// points to --allow-destructive.
func TestMigrationsRefuseAPostgresAddBackOutsideATransaction_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_add_back_check")
	dir := addBackDirectory(c, database, "", postgresCheckedTable+"INSERT INTO t VALUES (1, 1);\n",
		"-- atlas:txmode none\n\nALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ALTER COLUMN n TYPE bigint;\nALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n")
	before := postgresSchemaCensus(c, database)

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
	c.Assert(up.Stdout+up.Stderr, qt.Contains,
		"migration 2 drops constraint ck on public.t and adds it back; a statement between them may run code that moves the add-back to another table")
	c.Assert(postgresSchemaCensus(c, database), qt.DeepEquals, before)
}

// TestMigrationsRefuseAFileOwnedPostgresAddBackWithoutDirtyHistory_FailurePath
// checks that refusing an add-back in a migration that owns its transaction
// leaves both the schema and the revision rows intact.
func TestMigrationsRefuseAFileOwnedPostgresAddBackWithoutDirtyHistory_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_file_add_back")
	conn := connectDevDialect(c, database)
	files := fstest.MapFS{
		"0000000001_init.up.sql":   {Data: []byte(postgresCheckedTable)},
		"0000000001_init.down.sql": {Data: []byte("DROP TABLE t;\n")},
		"0000000002_change.up.sql": {Data: []byte("BEGIN;\nALTER TABLE t DROP CONSTRAINT ck;\n" +
			"ALTER TABLE t ALTER COLUMN n TYPE bigint;\nALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\nCOMMIT;\n")},
		"0000000002_change.down.sql": {Data: []byte("ALTER TABLE t ALTER COLUMN n TYPE integer;\n")},
	}
	m, err := migrator.NewFSMigrator(conn, files, migrator.WithOwnTransactions())
	c.Assert(err, qt.IsNil)
	c.Assert(m.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{Amount: 1}), qt.IsNil)
	schema := postgresSchemaCensus(c, database)
	revisions, err := m.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)

	err = m.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{
		AddedBack: func(version int64) []migrator.AddedBackConstraint {
			c.Assert(version, qt.Equals, int64(2))
			return []migrator.AddedBackConstraint{{Schema: "public", Table: "t", Name: "ck"}}
		},
	})
	c.Assert(err, qt.ErrorMatches, `.*migration 2 drops constraint ck on public\.t and adds it back.*does not run in on postgres.*`)
	c.Assert(postgresSchemaCensus(c, database), qt.DeepEquals, schema)
	gotRevisions, err := m.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(gotRevisions, qt.CmpEquals(cmpopts.IgnoreUnexported(migrator.MigrationRevision{})), revisions)
}

// TestMigrationsApplyAMySQLFamilyAddBackWithoutACheck_HappyPath applies, on
// MySQL and MariaDB, a file that drops a constraint with DROP CONSTRAINT,
// which the gate blocks on, changes its table and adds the constraint back as
// it was declared. No statement the gate allows in between can run a stored
// function on either engine, so the exemption holds without a transaction
// that rolls DDL back, and the file applies with the constraint on its table.
// MariaDB reports the key's actions as RESTRICT and both engines report the
// CHECK's column in backticks, so each row also pins that the gate reads
// those spellings as the declaration.
func TestMigrationsApplyAMySQLFamilyAddBackWithoutACheck_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		constraint string
		declared   string
	}{
		{name: "a MySQL foreign key", engine: dbtarget.MySQLAdmin, constraint: "fk_ch", declared: "FOREIGN KEY (p_id) REFERENCES p (id)"},
		{name: "a MySQL CHECK", engine: dbtarget.MySQLAdmin, constraint: "ck_ch", declared: "CHECK (p_id > 0)"},
		{name: "a MariaDB foreign key", engine: dbtarget.MariaDBAdmin, constraint: "fk_ch", declared: "FOREIGN KEY (p_id) REFERENCES p (id)"},
		{name: "a MariaDB CHECK", engine: dbtarget.MariaDBAdmin, constraint: "ck_ch", declared: "CHECK (p_id > 0)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, database := newMySQLFamilyScratch(c, test.engine).database(c, "addback")
			added := "CONSTRAINT " + test.constraint + " " + test.declared
			dir := addBackDirectory(c, database, "",
				"CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE ch (id int PRIMARY KEY, p_id int, "+added+");\n",
				"ALTER TABLE ch DROP CONSTRAINT "+test.constraint+";\nALTER TABLE ch ADD COLUMN note int;\n"+
					"ALTER TABLE ch ADD "+added+";\n")

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			var held int
			c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS "+
					"WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = 'ch' AND CONSTRAINT_NAME = ?",
				test.constraint,
			).Scan(&held), qt.IsNil)
			c.Assert(held, qt.Equals, 1)
		})
	}
}
