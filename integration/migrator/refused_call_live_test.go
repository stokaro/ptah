//go:build integration

package migrator_test

import (
	"cmp"
	"context"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// A CALL, an EXEC and a block can commit a part of their work and then fail, so
// a retry does not repeat one that failed. A mistake in the statement itself is
// another matter: the server finds it before it runs anything, and the user
// corrects the file or the database and runs `up --allow-dirty`.

// procedureFixture is what the statements of a test call: load_rows writes the
// amount it is given, and a statement that repeats it is seen in the total.
var procedureFixture = map[string][]string{
	"postgres": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows(a INTEGER) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ledger VALUES (a); COMMIT; END $$",
	},
	"cockroachdb": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows(a INTEGER) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ledger VALUES (a); COMMIT; END $$",
	},
	"yugabytedb": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows(a INTEGER) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ledger VALUES (a); COMMIT; END $$",
	},
	"mysql": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows(a INTEGER) INSERT INTO ledger VALUES (a)",
	},
	"mariadb": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows(a INTEGER) INSERT INTO ledger VALUES (a)",
	},
	"sqlserver": {
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE load_rows @a INTEGER AS INSERT INTO ledger VALUES (@a)",
		"CREATE PROCEDURE no_rows @a INTEGER = 0 AS INSERT INTO ledger VALUES (@a)",
	},
	"oracle": {
		"CREATE TABLE ledger (amount INTEGER)",
	},
}

// fileWith is a migration without a transaction whose second statement is
// statement.
func fileWith(statement string) fstest.MapFS {
	return oneStatementMigration("-- +ptah no_transaction\nINSERT INTO ledger VALUES (1);\n", statement+"\n")
}

func TestMigrateUpRetriesARefusedCallLive(t *testing.T) {
	tests := []struct {
		name      string
		engine    repeatableEngine
		statement string
		corrected string
	}{
		{name: "a missing procedure", engine: repeatablePostgres, statement: "CALL load_row(10);", corrected: "CALL load_rows(10);"},
		{name: "a missing schema", engine: repeatablePostgres, statement: "CALL nosuch.load_rows(10);", corrected: "CALL load_rows(10);"},
		{name: "too few arguments", engine: repeatablePostgres, statement: "CALL load_rows();", corrected: "CALL load_rows(10);"},
		{name: "a value of another type", engine: repeatablePostgres, statement: "CALL load_rows('x');", corrected: "CALL load_rows('10');"},
		{name: "a column", engine: repeatablePostgres, statement: "CALL load_rows(ten);", corrected: "CALL load_rows(10);"},
		{name: "a syntax error", engine: repeatablePostgres, statement: "CALL load_rows(10 10);", corrected: "CALL load_rows(10);"},
		{
			name: "a block that does not parse", engine: repeatablePostgres,
			statement: "DO $$ BEGIN CALL load_rows(10); COMIT; END $$;", corrected: "DO $$ BEGIN CALL load_rows(10); COMMIT; END $$;",
		},
		{name: "a missing procedure", engine: repeatableCockroachDB, statement: "CALL load_row(10);", corrected: "CALL load_rows(10);"},
		{name: "a missing schema", engine: repeatableCockroachDB, statement: "CALL nosuch.load_rows(10);", corrected: "CALL load_rows(10);"},
		{name: "too few arguments", engine: repeatableCockroachDB, statement: "CALL load_rows();", corrected: "CALL load_rows(10);"},
		{name: "a missing procedure", engine: repeatableYugabyteDB, statement: "CALL load_row(10);", corrected: "CALL load_rows(10);"},
		{name: "a value of another type", engine: repeatableYugabyteDB, statement: "CALL load_rows('x');", corrected: "CALL load_rows('10');"},
		{name: "a missing procedure", engine: repeatableMySQL, statement: "CALL load_row(10);", corrected: "CALL load_rows(10);"},
		{name: "too few arguments", engine: repeatableMySQL, statement: "CALL load_rows();", corrected: "CALL load_rows(10);"},
		{name: "a missing database", engine: repeatableMySQL, statement: "CALL nosuch.load_rows(10);", corrected: "CALL load_rows(10);"},
		{name: "a missing procedure", engine: repeatableMariaDB, statement: "CALL load_row(10);", corrected: "CALL load_rows(10);"},
		{name: "too few arguments", engine: repeatableMariaDB, statement: "CALL load_rows();", corrected: "CALL load_rows(10);"},
		{name: "a missing database", engine: repeatableMariaDB, statement: "CALL nosuch.load_rows(10);", corrected: "CALL load_rows(10);"},
		{name: "a missing procedure", engine: repeatableSQLServer, statement: "EXEC load_row 10;", corrected: "EXEC load_rows 10;"},
		{name: "a missing database", engine: repeatableSQLServer, statement: "EXEC nosuch.dbo.load_rows 10;", corrected: "EXEC load_rows 10;"},
		{name: "too few arguments", engine: repeatableSQLServer, statement: "EXEC load_rows;", corrected: "EXEC load_rows 10;"},
		{name: "too many arguments", engine: repeatableSQLServer, statement: "EXEC load_rows 10, 10;", corrected: "EXEC load_rows 10;"},
		{name: "an unknown parameter", engine: repeatableSQLServer, statement: "EXEC no_rows @b = 10;", corrected: "EXEC no_rows @a = 10;"},
		{name: "a value of another type", engine: repeatableSQLServer, statement: "EXEC load_rows 'x';", corrected: "EXEC load_rows '10';"},
		{name: "too few arguments with a schema", engine: repeatableSQLServer, statement: "EXEC dbo.load_rows;", corrected: "EXEC dbo.load_rows 10;"},
		{
			name: "a block that does not parse", engine: repeatableSQLServer,
			statement: "BEGIN INSERT INTO ledger VALUES (4); INSERT INTO ledger VALUS (6); END;",
			corrected: "BEGIN INSERT INTO ledger VALUES (4); INSERT INTO ledger VALUES (6); END;",
		},
		{
			name: "rows of a missing procedure", engine: repeatableSQLServer,
			statement: "INSERT INTO ledger EXEC ten_rows;", corrected: "INSERT INTO ledger EXEC('SELECT 10');",
		},
		{name: "a missing procedure", engine: repeatableOracle, statement: "CALL load_row(10);", corrected: "INSERT INTO ledger VALUES (10);"},
		{
			name: "a block that does not compile", engine: repeatableOracle,
			statement: "BEGIN\n  INSERT INTO ledger VALUES (10);\n  EXECUTE IMMEDIATE 'CREATE TABLE made (id INTEGER)';\n  load_row(10);\nEND;\n/",
			corrected: "BEGIN\n  INSERT INTO ledger VALUES (10);\n  EXECUTE IMMEDIATE 'CREATE TABLE made (id INTEGER)';\nEND;\n/",
		},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.engine.name+"/"+test.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				r.exec(c, procedureFixture[test.engine.name]...)
				failed := r.migrator(c, fileWith(test.statement)).WithRevisionTableFormat(format)
				c.Assert(failed.MigrateUp(c.Context()), qt.IsNotNil)
				revisions, err := failed.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].Dirty, qt.IsTrue)
				c.Assert(failed.RevisionMayHaveCommittedPart(revisions[0]), qt.IsFalse, qt.Commentf("%s", revisions[0].Error))

				err = r.migrator(c, fileWith(test.corrected)).WithRevisionTableFormat(format).
					MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

				c.Assert(err, qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
			})
		}
	}
}

// callerAccount is an account that may do everything a migration needs except
// call load_rows. {user}, {password} and {db} stand for its names.
type callerAccount struct {
	engine repeatableEngine
	create []string
	allow  string
	drop   []string
}

var callerAccounts = []callerAccount{
	{
		engine: repeatablePostgres,
		create: []string{
			"CREATE ROLE {user} LOGIN PASSWORD '{password}'", "GRANT ALL ON SCHEMA public TO {user}",
			"GRANT ALL ON ledger TO {user}", "REVOKE EXECUTE ON PROCEDURE load_rows(INTEGER) FROM PUBLIC",
		},
		allow: "GRANT EXECUTE ON PROCEDURE load_rows(INTEGER) TO {user}",
		drop:  []string{"DROP OWNED BY {user}", "DROP ROLE {user}"},
	},
	{
		engine: repeatableYugabyteDB,
		create: []string{
			"CREATE ROLE {user} LOGIN PASSWORD '{password}'", "GRANT ALL ON SCHEMA public TO {user}",
			"GRANT ALL ON ledger TO {user}", "REVOKE EXECUTE ON PROCEDURE load_rows(INTEGER) FROM PUBLIC",
		},
		allow: "GRANT EXECUTE ON PROCEDURE load_rows(INTEGER) TO {user}",
		drop:  []string{"DROP OWNED BY {user}", "DROP ROLE {user}"},
	},
	{
		engine: repeatableCockroachDB,
		create: []string{
			"CREATE USER {user}", "GRANT ALL ON SCHEMA public TO {user}",
			"GRANT ALL ON TABLE ledger TO {user}", "REVOKE EXECUTE ON PROCEDURE load_rows(INTEGER) FROM PUBLIC",
		},
		allow: "GRANT EXECUTE ON PROCEDURE load_rows(INTEGER) TO {user}",
		drop:  []string{"DROP OWNED BY {user}", "DROP USER {user}"},
	},
	{
		engine: repeatableMySQL,
		create: []string{
			"CREATE USER '{user}'@'%' IDENTIFIED BY '{password}'",
			"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON {db}.* TO '{user}'@'%'",
		},
		allow: "GRANT EXECUTE ON {db}.* TO '{user}'@'%'",
		drop:  []string{"DROP USER '{user}'@'%'"},
	},
	{
		engine: repeatableMariaDB,
		create: []string{
			"CREATE USER '{user}'@'%' IDENTIFIED BY '{password}'",
			"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON {db}.* TO '{user}'@'%'",
		},
		allow: "GRANT EXECUTE ON {db}.* TO '{user}'@'%'",
		drop:  []string{"DROP USER '{user}'@'%'"},
	},
	{
		engine: repeatableSQLServer,
		create: []string{
			"CREATE LOGIN {user} WITH PASSWORD = '{password}'", "CREATE USER {user} FOR LOGIN {user}",
			"ALTER ROLE db_datareader ADD MEMBER {user}", "ALTER ROLE db_datawriter ADD MEMBER {user}",
			"ALTER ROLE db_ddladmin ADD MEMBER {user}",
		},
		allow: "GRANT EXECUTE ON load_rows TO {user}",
		drop:  []string{"DROP USER {user}", "DROP LOGIN {user}"},
	},
}

// The server checks the permission on a procedure before it enters it, so the
// same file runs again once the permission is granted.
func TestMigrateUpRetriesACallWithoutPermissionLive(t *testing.T) {
	calls := map[string]string{"sqlserver": "EXEC load_rows 10;"}
	for _, account := range callerAccounts {
		t.Run(account.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, account.engine)
			r.exec(c, procedureFixture[account.engine.name]...)
			id := strconv.FormatInt(time.Now().UnixNano(), 36)
			user, password := "ptah_rt_caller_"+id, "Load_Rows_"+id
			spell := strings.NewReplacer("{user}", user, "{password}", password, "{db}", r.conn.Info().Schema).Replace
			c.Cleanup(func() {
				for _, statement := range account.drop {
					_, err := r.conn.ExecContext(context.Background(), spell(statement))
					c.Check(err, qt.IsNil)
				}
			})
			for _, statement := range account.create {
				r.exec(c, spell(statement))
			}
			caller := &repeatableEngineTarget{
				engine: r.engine,
				url:    regexp.MustCompile(`://[^@]*@`).ReplaceAllString(r.url, "://"+user+":"+password+"@"),
			}
			up := caller.migrator(c, fileWith(cmp.Or(calls[account.engine.name], "CALL load_rows(10);")))
			c.Assert(up.MigrateUp(c.Context()), qt.IsNotNil)
			revisions, err := up.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].Applied, qt.Equals, 1)
			c.Assert(up.RevisionMayHaveCommittedPart(revisions[0]), qt.IsFalse, qt.Commentf("%s", revisions[0].Error))
			r.exec(c, spell(account.allow))

			err = up.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.IsNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}

// The same answer from inside the procedure says nothing about the statements
// the procedure ran before it, so a retry does not repeat the call.
func TestMigrateUpDoesNotRepeatACallThatFailedInsideLive(t *testing.T) {
	tests := []struct {
		name      string
		engine    repeatableEngine
		setup     []string
		statement string
	}{
		{
			name: "a missing procedure", engine: repeatablePostgres,
			setup: []string{"CREATE PROCEDURE outer_rows() LANGUAGE plpgsql AS " +
				"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; CALL load_row(1); END $$"},
			statement: "CALL outer_rows();",
		},
		{
			name: "a syntax error", engine: repeatablePostgres,
			setup: []string{"CREATE PROCEDURE outer_rows() LANGUAGE plpgsql AS " +
				"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; EXECUTE 'SELEC 1'; END $$"},
			statement: "CALL outer_rows();",
		},
		{
			name: "a value of another type", engine: repeatableYugabyteDB,
			setup: []string{"CREATE PROCEDURE outer_rows() LANGUAGE plpgsql AS " +
				"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; CALL load_rows('x'); END $$"},
			statement: "CALL outer_rows();",
		},
		{
			name: "a division by zero", engine: repeatableCockroachDB,
			setup: []string{"CREATE PROCEDURE outer_rows(a INTEGER) LANGUAGE plpgsql AS " +
				"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO ledger VALUES (1/(a-a)); END $$"},
			statement: "CALL outer_rows(1);",
		},
		{
			name: "a missing procedure", engine: repeatableMySQL,
			setup:     []string{"CREATE PROCEDURE outer_rows() BEGIN INSERT INTO ledger VALUES (10); CALL load_row(1); END"},
			statement: "CALL outer_rows();",
		},
		{
			name: "too few arguments", engine: repeatableMySQL,
			setup:     []string{"CREATE PROCEDURE outer_rows() BEGIN INSERT INTO ledger VALUES (10); CALL load_rows(); END"},
			statement: "CALL outer_rows();",
		},
		{
			name: "a missing procedure", engine: repeatableMariaDB,
			setup:     []string{"CREATE PROCEDURE outer_rows() BEGIN INSERT INTO ledger VALUES (10); CALL load_row(1); END"},
			statement: "CALL outer_rows();",
		},
		{
			name: "a missing procedure", engine: repeatableSQLServer,
			setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC load_row 1; END"},
			statement: "EXEC outer_rows;",
		},
		{
			name: "too few arguments", engine: repeatableSQLServer,
			setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC load_rows; END"},
			statement: "EXEC outer_rows;",
		},
		{
			name: "too few arguments of the same name in another schema", engine: repeatableSQLServer,
			setup: []string{
				"CREATE SCHEMA etl", "CREATE PROCEDURE etl.outer_rows @a INTEGER AS SELECT 1",
				"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC etl.outer_rows; END",
			},
			statement: "EXEC dbo.outer_rows;",
		},
		{
			name: "a value for the same name in another schema", engine: repeatableSQLServer,
			setup: []string{
				"CREATE SCHEMA etl", "CREATE PROCEDURE etl.outer_rows @a INTEGER AS SELECT 1",
				"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC etl.outer_rows 'x'; END",
			},
			statement: "EXEC outer_rows;",
		},
		{
			name: "too few arguments of a name another account reads in its schema", engine: repeatableSQLServer,
			setup: []string{
				"CREATE USER etl_owner WITHOUT LOGIN WITH DEFAULT_SCHEMA = etl", "CREATE SCHEMA etl AUTHORIZATION etl_owner",
				"CREATE PROCEDURE etl.outer_rows @a INTEGER AS SELECT 1", "GRANT INSERT ON ledger TO etl_owner",
				"CREATE PROCEDURE outer_rows WITH EXECUTE AS 'etl_owner' AS BEGIN INSERT INTO ledger VALUES (10); EXEC outer_rows; END",
			},
			statement: "EXEC outer_rows;",
		},
		{
			name: "a syntax error", engine: repeatableSQLServer,
			setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC('SELEC 1 FROM'); END"},
			statement: "EXEC outer_rows;",
		},
		{
			name: "a syntax error in a trigger", engine: repeatableSQLServer,
			setup: []string{
				"CREATE TABLE watched (id INTEGER)",
				"CREATE TRIGGER watch ON watched AFTER INSERT AS EXEC('SELEC 1 FROM')",
			},
			statement: "BEGIN INSERT INTO ledger VALUES (10); INSERT INTO watched VALUES (1); END;",
		},
		{
			name: "rows of a procedure that fails later", engine: repeatableSQLServer,
			setup: []string{
				"CREATE TABLE got (amount INTEGER)",
				"CREATE PROCEDURE outer_rows AS BEGIN SELECT 1; INSERT INTO ledger VALUES (10); INSERT INTO missing VALUES (1); END",
			},
			statement: "INSERT INTO got EXEC outer_rows;",
		},
		{
			name: "a missing procedure", engine: repeatableOracle,
			statement: "BEGIN\n  INSERT INTO ledger VALUES (10);\n  EXECUTE IMMEDIATE 'CREATE TABLE made (id INTEGER)';\n  EXECUTE IMMEDIATE 'CALL load_row(1)';\nEND;\n/",
		},
		{
			name: "a table that exists", engine: repeatableOracle,
			statement: "BEGIN\n  INSERT INTO ledger VALUES (10);\n  EXECUTE IMMEDIATE 'CREATE TABLE ledger (amount INTEGER)';\nEND;\n/",
		},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.engine.name+"/"+test.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				r.exec(c, procedureFixture[test.engine.name]...)
				r.exec(c, test.setup...)
				mig := r.migrator(c, fileWith(test.statement)).WithRevisionTableFormat(format)
				failure := mig.MigrateUp(c.Context())
				c.Assert(failure, qt.IsNotNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(11), qt.Commentf("%v", failure))

				err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

				c.Assert(err, qt.ErrorMatches, `(?s).*statement 2 can commit part of its work before it fails, .*`+
					`--resume-from 2.* if the statement did its work.*`)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
			})
		}
	}
}

// A permission that a procedure lacks on another one of the same name says
// nothing about the rows the first one wrote.
func TestMigrateUpDoesNotRepeatACallDeniedInsideLive(t *testing.T) {
	for _, call := range []string{"EXEC dbo.outer_rows;", "EXEC outer_rows;"} {
		t.Run(call, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			id := strconv.FormatInt(time.Now().UnixNano(), 36)
			user, password := "ptah_rt_caller_"+id, "Load_Rows_"+id
			r.exec(c, procedureFixture["sqlserver"]...)
			r.exec(c, "CREATE USER etl_owner WITHOUT LOGIN", "CREATE SCHEMA etl AUTHORIZATION etl_owner",
				"CREATE PROCEDURE etl.outer_rows AS SELECT 1",
				"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); EXEC etl.outer_rows; END",
				"CREATE LOGIN "+user+" WITH PASSWORD = '"+password+"'", "CREATE USER "+user+" FOR LOGIN "+user,
				"ALTER ROLE db_datareader ADD MEMBER "+user, "ALTER ROLE db_datawriter ADD MEMBER "+user,
				"ALTER ROLE db_ddladmin ADD MEMBER "+user, "GRANT EXECUTE ON dbo.outer_rows TO "+user)
			c.Cleanup(func() {
				_, err := r.conn.ExecContext(context.Background(), "DROP USER "+user+"; DROP LOGIN "+user)
				c.Check(err, qt.IsNil)
			})
			caller := &repeatableEngineTarget{
				engine: r.engine,
				url:    regexp.MustCompile(`://[^@]*@`).ReplaceAllString(r.url, "://"+user+":"+password+"@"),
			}
			up := caller.migrator(c, fileWith(call))
			c.Assert(up.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*EXECUTE permission was denied .* schema 'etl'.*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))

			err := up.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.ErrorMatches, `(?s).*statement 2 can commit part of its work before it fails, .*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}

// The community binary and an older Ptah record a failed call with the server's
// error alone. Such a row does not say that the database kept nothing, so the
// statement decides, and the operator ends the row either way.
func TestMigrateUpAsksAboutARowWithoutANoteLive(t *testing.T) {
	const (
		noteless = "UPDATE {table} SET error = 'relation missing does not exist'"
		call     = "CALL outer_rows();"
	)
	fixture := []string{
		"CREATE TABLE ledger (amount INTEGER)",
		"CREATE PROCEDURE outer_rows() LANGUAGE plpgsql AS " +
			"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END $$",
	}
	tests := []struct {
		name  string
		from  int
		after []string
		total int64
	}{
		{name: "it kept a part, which the operator finished", from: 3, total: 111},
		{
			name: "it kept nothing", from: 2, total: 111,
			after: []string{"DELETE FROM ledger WHERE amount = 10", "CREATE TABLE missing (id INTEGER)"},
		},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, repeatablePostgres)
				r.exec(c, fixture...)
				mig := r.migrator(c, fileWith(call+"\nINSERT INTO ledger VALUES (100);")).WithRevisionTableFormat(format)
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
				table := map[migrator.RevisionTableFormat]string{
					migrator.RevisionTableFormatPtah:  "schema_migrations",
					migrator.RevisionTableFormatAtlas: "atlas_schema_revisions.atlas_schema_revisions",
				}[format]
				r.exec(c, strings.ReplaceAll(noteless, "{table}", table))
				c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
					`(?s).*statement 2 can commit part of its work before it fails, .*`)
				r.exec(c, test.after...)

				err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: test.from})

				c.Assert(err, qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, test.total)
			})
		}
	}
}

// A SQL Server procedure can end the transaction of the file that calls it. The
// rollback after its failure then reports no error and takes nothing back.
func TestMigrateUpRecordsAnEndedFileTransactionLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	r.exec(c, "CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END")
	mig := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", "EXEC outer_rows;\n"))
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))

	err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

	c.Assert(err, qt.ErrorMatches, `(?s).*cannot resume automatically: .*inspect the database.*`)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
}

// A rollback that failed in a call may have changed the schema, so a plain
// repair does not record the migration applied.
func TestRepairAsksAboutAPartlyCommittedRollbackLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatablePostgres)
	r.exec(c, "CREATE PROCEDURE undo_rows() LANGUAGE plpgsql AS "+
		"$$ BEGIN DROP TABLE ledger; COMMIT; INSERT INTO missing VALUES (1); END $$")
	mig := r.migrator(c, fstest.MapFS{
		"0000000001_rows.up.sql":   {Data: []byte("CREATE TABLE ledger (amount INTEGER);\n")},
		"0000000001_rows.down.sql": {Data: []byte("-- +ptah no_transaction\nCALL undo_rows();\n")},
	})
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(mig.MigrateDown(c.Context()), qt.IsNotNil)

	plain := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1})
	r.exec(c, "CREATE TABLE ledger (amount INTEGER)")
	forced := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true})

	c.Assert(plain, qt.ErrorMatches, `(?s).*down statement 1 of 1.*can commit part of its work before it fails.*--force.*`)
	c.Assert(forced, qt.IsNil)
}
