package mysql_test

import (
	"fmt"
	"io"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/mysql"
)

// label is a migration's version as the migrator prints it, whatever the verb.
type label string

func (l label) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, string(l)) }

// body is a migration of statements in the database app, whose record is
// app.schema_migrations.
func body(statements ...string) migratorext.WitnessBody {
	return migratorext.WitnessBody{
		Version: label("7"), Statements: statements,
		ControlsTransaction: func(statement string) bool { return statement == "COMMIT" },
		Record: migratorext.Table{
			ConnectionSchema: "app", Name: "schema_migrations", Qualified: "`schema_migrations`",
		},
	}
}

// Every refusal names the migration and the statement, and says what to do
// instead. The second statement is the one refused.
func TestWitness_RefuseBody_FailurePath(t *testing.T) {
	const prefix = "migration 7 cannot run tx-mode file statement 2 because "
	tests := []struct{ name, statement, want string }{
		{name: "the record", statement: "DELETE FROM app.schema_migrations",
			want: prefix + "it references Ptah's migration metadata table `schema_migrations`, which is reserved for " +
				"transaction-witness bookkeeping; choose another relation name"},
		{name: "an executable comment", statement: "/*!50001 SET autocommit = 0 */",
			want: prefix + "MySQL-family executable comments can bypass transaction-witness validation; use ordinary SQL or tx-mode none"},
		{name: "sql_mode", statement: "SET SESSION sql_mode = 'ANSI_QUOTES'",
			want: prefix + "changing sql_mode can make the MySQL-family server disagree with Ptah's prevalidated statement " +
				"boundaries; configure a stable session mode before migration or use tx-mode none"},
		{name: "another database", statement: "USE other",
			want: prefix + "it changes the target database; select the database in the connection URL so Ptah can verify its storage engines"},
		{name: "server state", statement: "SET GLOBAL max_connections = 200",
			want: prefix + "it changes state outside Ptah's migration transaction; use a session-scoped setting or tx-mode none"},
		{name: "a file", statement: "SELECT id INTO OUTFILE '/tmp/ids' FROM t",
			want: prefix + "it writes a file outside Ptah's migration transaction; use tx-mode none"},
		{name: "a call", statement: "CALL p()",
			want: prefix + "nested or dynamic SQL cannot be tied to Ptah's transaction witness; use direct SQL or tx-mode none"},
		{name: "a view", statement: "CREATE VIEW v AS SELECT 1",
			want: prefix + "it defines an indirect database writer that Ptah cannot validate before execution; use tx-mode none"},
		{name: "transaction control", statement: "COMMIT",
			want: prefix + "it controls transaction state; remove the transaction control and let Ptah manage the file transaction"},
		{name: "a copied definition", statement: "CREATE TABLE a LIKE b",
			want: prefix + "CREATE TABLE LIKE inherits a storage engine that Ptah cannot prove is InnoDB; declare the table " +
				"explicitly or use tx-mode none"},
		{name: "the default engine", statement: "CREATE TABLE a (id INT) ENGINE=DEFAULT",
			want: "migration 7 statement 2 selects storage engine DEFAULT, whose effective engine can differ from the verified " +
				"session default; select InnoDB explicitly or use tx-mode none"},
		{name: "another engine", statement: "CREATE TABLE a (id INT) ENGINE=MyISAM",
			want: "migration 7 statement 2 selects non-transactional storage engine MyISAM; tx-mode file requires InnoDB on " +
				"MySQL-family databases"},
	}
	for _, services := range []migratorext.Services{mysql.MySQL(), mysql.MariaDB()} {
		for _, test := range tests {
			t.Run(services.Dialects[0]+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				err := services.Witness.RefuseBody(body("INSERT INTO t VALUES (1)", test.statement))

				c.Assert(err, qt.IsNotNil)
				c.Assert(err.Error(), qt.Equals, test.want)
			})
		}
	}
}

// A body of ordinary statements on InnoDB tables is not refused, nor is a table
// of the record's name in another database.
func TestWitness_RefuseBody_HappyPath(t *testing.T) {
	c := qt.New(t)
	statements := body(
		"CREATE TABLE a (id INT PRIMARY KEY) ENGINE=InnoDB", "ALTER TABLE a ADD COLUMN b INT",
		"INSERT INTO a VALUES (1, 2)", "SET SESSION time_zone = '+00:00'", "DELETE FROM other.schema_migrations",
	)

	c.Assert(mysql.MySQL().Witness.RefuseBody(statements), qt.IsNil)
	c.Assert(mysql.MariaDB().Witness.RefuseBody(statements), qt.IsNil)
}
