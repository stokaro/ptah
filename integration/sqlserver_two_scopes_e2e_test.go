//go:build integration

package integration_test

import (
	"database/sql"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A SQL Server URL reads the default schema of its login, so two logins read
// two schemas. The read names the schema on every object, where a PostgreSQL
// read of one schema leaves it out. These tests compare databases read at two
// schemas, and databases read at the schemas a run names, apply the plan, and
// read the catalog and the rows back. schema_two_scopes_e2e_test.go holds the
// PostgreSQL family.

// sqlServerScopeObjects is one object of each kind a table can have, in the
// schema {s}.
var sqlServerScopeObjects = []string{
	"CREATE TABLE {s}.users (id int NOT NULL CONSTRAINT pk_users PRIMARY KEY, email nvarchar(100) NULL)",
	"CREATE TABLE {s}.notes (id int NOT NULL CONSTRAINT pk_notes PRIMARY KEY, user_id int NOT NULL CONSTRAINT fk_user REFERENCES {s}.users (id))",
	"CREATE INDEX ix_email ON {s}.users (email)",
	"CREATE TRIGGER {s}.trx ON {s}.users AFTER INSERT AS BEGIN SELECT 1; END",
	"INSERT INTO {s}.users VALUES (1, 'a'), (2, 'b')",
}

// inSchema is statements with {s} written as schema.
func inSchema(schema string, statements []string) []string {
	written := make([]string, 0, len(statements))
	for _, statement := range statements {
		written = append(written, strings.ReplaceAll(statement, "{s}", schema))
	}
	return written
}

// sqlServerScopeHeld is the tables, the indexes and the triggers a database
// holds, each with its schema, and the rows of the tables named in counted.
func sqlServerScopeHeld(c *qt.C, db *sql.DB, counted ...string) string {
	c.Helper()
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT STRING_AGG(name, ' ') WITHIN GROUP (ORDER BY name) FROM (
		SELECT CAST(OBJECT_SCHEMA_NAME(object_id) + '.' + name AS varchar(max)) AS name FROM sys.objects WHERE type IN ('U', 'TR') AND name NOT LIKE 'ptah[_]%'
		UNION ALL SELECT OBJECT_SCHEMA_NAME(object_id) + '.' + name FROM sys.indexes WHERE name LIKE 'ix[_]%' AND OBJECTPROPERTY(object_id, 'IsUserTable') = 1) held`).Scan(&held), qt.IsNil)
	for _, table := range counted {
		var rows string
		c.Assert(db.QueryRowContext(c.Context(), "SELECT CAST(COUNT(*) AS varchar) FROM "+table).Scan(&rows), qt.IsNil)
		held += " " + table + "=" + rows
	}
	return held
}

// TestSchemaApplyBetweenTwoSQLServerLoginsE2E applies what the login of schema
// b reads to what the login of schema a reads. The two hold the same objects,
// and the target holds a table b.orders of its own. Compared by the names the
// read writes, the plan creates b.users and drops a.users with its rows.
func TestSchemaApplyBetweenTwoSQLServerLoginsE2E(t *testing.T) {
	for _, binary := range twoScopesPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			targetAdmin, target := declaredSQLServerDatabase(c)
			desiredAdmin, desired := declaredSQLServerDatabase(c)
			targetURL, desiredURL := sqlServerSchemaLogin(c, targetAdmin, "a"), sqlServerSchemaLogin(c, desiredAdmin, "b")
			declaredSQLServerExec(c, target, inSchema("a", sqlServerScopeObjects)...)
			declaredSQLServerExec(c, target, "CREATE SCHEMA b", "CREATE TABLE b.orders (id int NOT NULL CONSTRAINT pk_orders PRIMARY KEY)", "INSERT INTO b.orders VALUES (1)")
			declaredSQLServerExec(c, desired, inSchema("b", sqlServerScopeObjects)...)
			held := sqlServerScopeHeld(c, target, "a.users", "b.orders")
			apply := func() clirun.Result {
				return clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
					binary.urlFlag, targetURL, "--to", desiredURL, "--auto-approve")
			}

			same := apply()
			c.Assert(same.ExitCode, qt.Equals, 0, historyComment(same))
			c.Assert(same.Stdout, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(held, qt.Equals, "a.ix_email a.notes a.trx a.users b.orders a.users=2 b.orders=1")
			c.Assert(sqlServerScopeHeld(c, target, "a.users", "b.orders"), qt.Equals, held)

			declaredSQLServerExec(c, desired, "CREATE TABLE b.tags (id int NOT NULL CONSTRAINT pk_tags PRIMARY KEY)", "DROP TRIGGER b.trx")
			changed := apply()
			c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
			c.Assert(sqlServerScopeHeld(c, target, "a.users", "b.orders"), qt.Equals, "a.ix_email a.notes a.tags a.users b.orders a.users=2 b.orders=1")
			settled := apply()
			c.Assert(settled.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(settled))
		})
	}
}

// TestSchemaApplyReadsADatabaseSourceAtTheNamedSchemasE2E applies one database
// to an equal one with --schemas. The URL of the source reads dbo. Read there
// alone, the source holds no object of app, and the plan drops app.users, which
// both databases hold.
func TestSchemaApplyReadsADatabaseSourceAtTheNamedSchemasE2E(t *testing.T) {
	schemas := []string{"app", "app,dbo", "dbo"}
	for _, binary := range respelledPrograms {
		for _, named := range schemas {
			t.Run(binary.name+"/"+named, func(t *testing.T) {
				c := qt.New(t)
				targetURL, target := declaredSQLServerDatabase(c)
				desiredURL, desired := declaredSQLServerDatabase(c)
				for _, db := range []*sql.DB{target, desired} {
					declaredSQLServerExec(c, db, "CREATE SCHEMA app", "CREATE TABLE dbo.z (id int NOT NULL CONSTRAINT pk_z PRIMARY KEY)")
					declaredSQLServerExec(c, db, inSchema("app", sqlServerScopeObjects)...)
				}
				held := sqlServerScopeHeld(c, target, "app.users")

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
					binary.urlFlag, targetURL, "--to", desiredURL, binary.schemas, named, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
				c.Assert(held, qt.Equals, "app.ix_email app.notes app.trx app.users dbo.z app.users=2")
				c.Assert(sqlServerScopeHeld(c, target, "app.users"), qt.Equals, held)
			})
		}
	}
}
