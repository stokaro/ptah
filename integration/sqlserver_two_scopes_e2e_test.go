//go:build integration

package integration_test

import (
	"database/sql"
	"slices"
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

// sqlServerScopeNames is what names the schema {s} itself: synonyms, one of
// them for a table of the schema, extended properties on the schema, a table
// and a column, and a security policy with its predicate function.
var sqlServerScopeNames = []string{
	"CREATE SYNONYM {s}.own FOR {s}.t",
	"CREATE SYNONYM {s}.ext FOR dbo.ext",
	"EXEC sp_addextendedproperty 'Team', 'core', 'SCHEMA', '{s}'",
	"EXEC sp_addextendedproperty 'Owner', 'x', 'SCHEMA', '{s}', 'TABLE', 't'",
	"EXEC sp_addextendedproperty 'Unit', 'y', 'SCHEMA', '{s}', 'TABLE', 't', 'COLUMN', 'id'",
	"CREATE FUNCTION {s}.fp(@id int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @id > 0",
	"CREATE SECURITY POLICY {s}.pol ADD FILTER PREDICATE {s}.fp(id) ON {s}.t WITH (STATE = ON)",
}

// sqlServerScopeNamesHeld is each synonym with its target, each extended
// property with what it is on, and each predicate with the table it secures,
// all with their schemas.
func sqlServerScopeNamesHeld(c *qt.C, db *sql.DB) []string {
	c.Helper()
	rows, err := db.QueryContext(c.Context(), `SELECT held FROM (
		SELECT CAST(SCHEMA_NAME(schema_id) + '.' + name + ' FOR ' + base_object_name AS varchar(400)) AS held FROM sys.synonyms
		UNION ALL SELECT 'property ' + CASE class WHEN 3 THEN SCHEMA_NAME(major_id) ELSE OBJECT_SCHEMA_NAME(major_id) + '.' + OBJECT_NAME(major_id) END
			+ COALESCE('.' + COL_NAME(major_id, NULLIF(minor_id, 0)), '') + ' ' + name FROM sys.extended_properties WHERE class IN (1, 3)
		UNION ALL SELECT 'policy ' + SCHEMA_NAME(p.schema_id) + '.' + p.name + ' ON ' + OBJECT_SCHEMA_NAME(s.target_object_id) + '.' + OBJECT_NAME(s.target_object_id)
			+ ' ' + s.predicate_definition FROM sys.security_policies p JOIN sys.security_predicates s ON s.object_id = p.object_id) held ORDER BY held`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var held []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		held = append(held, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return held
}

// TestSchemaApplyBetweenTwoSQLServerLoginsPlacesWhatNamesTheSchemaE2E applies
// what the login of schema b reads to the schema a of another login: to one that
// has none of it, and to one that has all of it. Renamed in the identity alone,
// each object is created in b, or the run ends in an internal error, and a
// predicate left on b.t leaves a.t open.
func TestSchemaApplyBetweenTwoSQLServerLoginsPlacesWhatNamesTheSchemaE2E(t *testing.T) {
	tables := []string{"CREATE TABLE {s}.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY)", "CREATE TABLE dbo.ext (id int NOT NULL)"}
	targets := []struct {
		name     string
		contents []string
	}{
		{name: "a target without them", contents: tables},
		{name: "a target that holds them", contents: append(slices.Clone(tables), sqlServerScopeNames...)},
	}
	for _, existing := range targets {
		t.Run(existing.name, func(t *testing.T) {
			c := qt.New(t)
			targetAdmin, target := declaredSQLServerDatabase(c)
			desiredAdmin, desired := declaredSQLServerDatabase(c)
			targetURL, desiredURL := sqlServerSchemaLogin(c, targetAdmin, "a"), sqlServerSchemaLogin(c, desiredAdmin, "b")
			declaredSQLServerExec(c, target, append([]string{"CREATE SCHEMA b", "CREATE TABLE b.t (id int NOT NULL)"}, inSchema("a", existing.contents)...)...)
			declaredSQLServerExec(c, desired, inSchema("b", append(slices.Clone(tables), sqlServerScopeNames...))...)
			args := []string{"schema", "apply", "--db-url", targetURL, "--to", desiredURL, "--auto-approve"}

			applied := runPtahIn(c, args...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			held := sqlServerScopeNamesHeld(c, target)
			again := runPtahIn(c, args...)

			c.Assert(held, qt.DeepEquals, []string{
				"a.ext FOR [dbo].[ext]", "a.own FOR [a].[t]", "policy a.pol ON a.t ([a].[fp]([id]))",
				"property a Team", "property a.t Owner", "property a.t.id Unit",
			})
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}
