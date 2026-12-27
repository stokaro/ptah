package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

const (
	// openRoutine is a procedure whose body is more than the block it holds,
	// so a declaration after it may be part of the body.
	openRoutine = "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n"

	routineEndRefusal = `cannot tell where the routine body ends: CREATE can be part of the body or stand after it, ` +
		`and no GO line follows\. SQL Server reads it as part of the body; write GO where the body ends`
)

// routineSession connects to a SQL Server that records what it is sent.
func routineSession(c *qt.C) (*dbschema.DatabaseConnection, *metadataSession) {
	c.Helper()
	return bodySession(c, "sqlserver")
}

func bodySession(c *qt.C, dialect string) (*dbschema.DatabaseConnection, *metadataSession) {
	c.Helper()
	session := &metadataSession{dialect: dialect}
	ctx, err := dbschema.WithNativeConnections(c.Context(), map[string]dbschema.NativeRegistration{
		"routines": {Target: dialect, Connector: session},
	})
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, "routines://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	return conn, session
}

func routineFiles(files map[string]string) fstest.MapFS {
	fsys := make(fstest.MapFS, len(files))
	for name, text := range files {
		fsys[name] = &fstest.MapFile{Data: []byte(text)}
	}
	return fsys
}

// A migration that leaves untold where a routine's body ends is refused before
// any statement of the run, the statements of the files before it included, in
// every transaction mode.
func TestMigrateUp_RoutineBodyEnd_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		mode migrator.MigrationTxMode
	}{
		{name: "one transaction for a file", mode: migrator.MigrationTxModeFile},
		{name: "one transaction for the run", mode: migrator.MigrationTxModeAll},
		{name: "no transaction", mode: migrator.MigrationTxModeNone},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, session := routineSession(c)
			mig, err := migrator.NewFSMigrator(conn, routineFiles(map[string]string{
				"0000000001_first.up.sql":    "CREATE TABLE first (id int);\n",
				"0000000001_first.down.sql":  "DROP TABLE first;\n",
				"0000000002_second.up.sql":   "SELECT 1;\nGO\n" + openRoutine + "CREATE TABLE after_it (a int);\n",
				"0000000002_second.down.sql": "DROP PROCEDURE p;\n",
			}))
			c.Assert(err, qt.IsNil)

			err = mig.WithoutMigrationLock().WithTransactionMode(test.mode).MigrateUp(c.Context())

			c.Assert(err, qt.ErrorMatches, `(?s).*migration 2 cannot run up on sqlserver: 0000000002_second\.up\.sql: line 4, column 1: `+routineEndRefusal)
			c.Assert(session.statements, qt.Equals, 0)
			c.Assert(session.history, qt.HasLen, 0)
		})
	}
}

// A rollback that leaves the end untold is refused before it runs, and the
// version stays recorded.
func TestMigrateDown_RoutineBodyEnd_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn, session := routineSession(c)
	mig, err := migrator.NewFSMigrator(conn, routineFiles(map[string]string{
		"0000000001_step.up.sql":   "DROP TABLE after_it;\n",
		"0000000001_step.down.sql": openRoutine + "CREATE TABLE after_it (a int);\n",
	}))
	c.Assert(err, qt.IsNil)
	mig = mig.WithoutMigrationLock().WithTransactionMode(migrator.MigrationTxModeNone)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	sent := session.statements

	err = mig.MigrateDown(c.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*migration 1 cannot run down on sqlserver: 0000000001_step\.down\.sql: line 2, column 1: `+routineEndRefusal)
	c.Assert(session.statements, qt.Equals, sent)
	c.Assert(session.history, qt.HasLen, 1)
}

// One GO line states either reading, and the run sends the statements it names.
func TestMigrateUp_RoutineBodyEnd_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		up   string
		want int
	}{
		{name: "GO before the table", up: openRoutine + "GO\nCREATE TABLE after_it (a int);\n", want: 2},
		{name: "GO after the table", up: openRoutine + "CREATE TABLE after_it (a int);\nGO\n", want: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, session := routineSession(c)
			mig, err := migrator.NewFSMigrator(conn, routineFiles(map[string]string{
				"0000000001_step.up.sql":   test.up,
				"0000000001_step.down.sql": "DROP PROCEDURE p;\n",
			}))
			c.Assert(err, qt.IsNil)

			err = mig.WithoutMigrationLock().WithTransactionMode(migrator.MigrationTxModeNone).MigrateUp(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(session.statements, qt.Equals, test.want)
			c.Assert(session.history, qt.HasLen, 1)
		})
	}
}

// A replay on a dev database refuses the file too, before its first statement.
func TestReplay_RoutineBodyEnd_FailurePath(t *testing.T) {
	provider, err := migrator.NewFSMigrationProvider(routineFiles(map[string]string{
		"0000000001_step.up.sql":   "-- +ptah no_transaction\n" + openRoutine + "CREATE TABLE after_it (a int);\n",
		"0000000001_step.down.sql": "DROP PROCEDURE p;\n",
	}))
	qt.New(t).Assert(err, qt.IsNil)

	t.Run("a run", func(t *testing.T) {
		c := qt.New(t)
		conn, session := routineSession(c)

		_, err := migrator.ReplayUpRun(c.Context(), conn, migrator.MigrationTxModeNone, provider.Migrations())

		c.Assert(err, qt.ErrorMatches, `(?s).*0000000001_step\.up\.sql: line 3, column 1: `+routineEndRefusal)
		c.Assert(session.statements, qt.Equals, 0)
	})
	t.Run("applied history", func(t *testing.T) {
		c := qt.New(t)
		conn, session := routineSession(c)

		err := provider.Migrations()[0].UpForReplay(c.Context(), conn)

		c.Assert(err, qt.ErrorMatches, `(?s).*0000000001_step\.up\.sql: line 3, column 1: `+routineEndRefusal)
		c.Assert(session.statements, qt.Equals, 0)
	})
	t.Run("a migration built from text", func(t *testing.T) {
		c := qt.New(t)
		conn, session := routineSession(c)
		migration := migrator.CreateMigrationFromSQL(1, "step", openRoutine+"CREATE TABLE after_it (a int);\n", "")

		err := migration.Up(c.Context(), conn)

		c.Assert(err, qt.ErrorMatches, `(?s).*line 2, column 1: `+routineEndRefusal)
		c.Assert(session.statements, qt.Equals, 0)
	})
}

// A repeatable migration is asked with the versioned ones, before any
// statement of the run.
func TestRepeatableUp_BodyMisread_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{
			name:    "a routine whose end is untold",
			body:    openRoutine + "CREATE TABLE after_it (a int);\n",
			wantErr: `repeatable migration R__p\.sql: line 2, column 1: ` + routineEndRefusal,
		},
		{
			name:    "a comment that no */ closes",
			body:    "/* load logs/*.csv */\nSELECT 1;\n",
			wantErr: `repeatable migration R__p\.sql: the script ends inside a block comment that begins at line 1, column 1: .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			owner := newRecordSession(1 << 20)
			owner.dialect = "sqlserver"
			ctx, err := dbschema.WithNativeConnections(c.Context(), map[string]dbschema.NativeRegistration{
				"metadata": {Target: "sqlserver", Connector: owner},
			})
			c.Assert(err, qt.IsNil)
			conn, err := dbschema.ConnectToDatabase(ctx, "metadata://database")
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
			mig, err := migrator.NewFSMigrator(conn, repeatableFiles(map[string]string{"R__p.sql": test.body}), migrator.WithRepeatableMigrations())
			c.Assert(err, qt.IsNil)

			err = mig.WithTransactionMode(migrator.MigrationTxModeNone).WithoutMigrationLock().MigrateUp(c.Context())

			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.wantErr)
			c.Assert(owner.statements, qt.Equals, 0)
			c.Assert(owner.record.claims, qt.Equals, 0)
		})
	}
}

func TestMigrateUp_PostgresRefusesCopyFromStdinBeforeExecution(t *testing.T) {
	c := qt.New(t)
	conn, session := bodySession(c, "postgres")
	mig, err := migrator.NewFSMigrator(conn, routineFiles(map[string]string{
		"0000000001_dump.up.sql":   "CREATE TABLE t(id int);\n-- rows\ncopy public.t (id) from /* input */ stdin;\n1\n2\n\\.\n",
		"0000000001_dump.down.sql": "DROP TABLE t;\n",
	}))
	c.Assert(err, qt.IsNil)
	err = mig.WithoutMigrationLock().WithTransactionMode(migrator.MigrationTxModeNone).MigrateUp(c.Context())
	c.Assert(err, qt.ErrorMatches, "(?s).*0000000001_dump[.]up[.]sql.*statement 2.*COPY.*FROM STDIN.*pg_dump --inserts.*")
	c.Assert(session.statements, qt.Equals, 0)
	c.Assert(session.history, qt.HasLen, 0)
}

func TestMigrateUp_PostgresCopyOtherSources(t *testing.T) {
	c := qt.New(t)
	conn, session := bodySession(c, "postgres")
	mig, err := migrator.NewFSMigrator(conn, routineFiles(map[string]string{
		"0000000001_copy.up.sql":   "SELECT 'COPY t FROM STDIN'; COPY t FROM 'stdin'; COPY (SELECT * FROM stdin) TO '/tmp/output';",
		"0000000001_copy.down.sql": "SELECT 1;",
	}))
	c.Assert(err, qt.IsNil)
	err = mig.WithoutMigrationLock().WithTransactionMode(migrator.MigrationTxModeNone).MigrateUp(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(session.statements, qt.Equals, 3)
}
