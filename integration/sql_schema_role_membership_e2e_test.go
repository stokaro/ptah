//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlschema"
)

// TestApplySQLSchemaRoleMembershipE2E applies a SQL schema file that declares
// two roles and makes one a member of the other, in the spelling `ptah db
// read` prints for the engine. The first apply creates the roles and the
// membership, the server holds the membership, and the second apply plans
// nothing. Without the reading of `GRANT role TO member` the file is refused
// before anything is planned.
func TestApplySQLSchemaRoleMembershipE2E(t *testing.T) {
	rows := []struct {
		name   string
		engine dbtarget.Engine
		schema string
		held   string
	}{
		{
			name: "mysql", engine: dbtarget.MySQLAdmin,
			schema: "CREATE ROLE IF NOT EXISTS `GROUP`;\nCREATE ROLE IF NOT EXISTS `MEMBER`;\nGRANT `GROUP` TO `MEMBER`;\n" +
				"CREATE TABLE `items` (`id` int PRIMARY KEY);\n",
			held: "SELECT count(*) FROM mysql.role_edges WHERE FROM_USER = 'GROUP' AND TO_USER = 'MEMBER'",
		},
		{
			name: "postgres", engine: dbtarget.PostgreSQL,
			schema: "CREATE ROLE GROUP;\nCREATE ROLE MEMBER;\nGRANT GROUP TO MEMBER;\nCREATE TABLE items (id int PRIMARY KEY);\n",
			held: "SELECT count(*) FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid " +
				"JOIN pg_roles r ON r.oid = m.member WHERE g.rolname = 'GROUP' AND r.rolname = 'MEMBER'",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredDefaultDatabase(c, row.engine)
			suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			names := strings.NewReplacer("GROUP", "srmg"+suffix, "MEMBER", "srmm"+suffix)
			dropRolesAtCleanup(c, database, "srmg"+suffix, "srmm"+suffix)
			model := declaredModel{source: names.Replace(row.schema), file: "schema.sql", flag: "--schema-file"}

			created := applyModel(c, database, model)
			second := applyModel(c, database, model)

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(readInt(c, database, names.Replace(row.held)), qt.Equals, 1)
			c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
			c.Assert(second.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

// TestDBReadRoleMembershipReadsBackE2E reads a MySQL server that holds a
// membership between two roles with `ptah db read`, which prints it as
// `GRANT group TO member`, and reads that output back as a SQL schema: the
// member declares the membership. Without the reading of the statement the
// output of db read is refused at the GRANT. A PostgreSQL read prints no roles,
// so it has no such line.
func TestDBReadRoleMembershipReadsBackE2E(t *testing.T) {
	c := qt.New(t)
	database := declaredDefaultDatabase(c, dbtarget.MySQLAdmin)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
	group, member := "srbg"+suffix, "srbm"+suffix
	dropRolesAtCleanup(c, database, group, member)
	execOn(c, database, "CREATE ROLE "+group+", "+member, "GRANT "+group+" TO "+member)

	printed, err := runPtahNativeStdout("db", "read", "--db-url", database)

	c.Assert(err, qt.IsNil)
	c.Assert(printed, qt.Contains, "GRANT `"+group+"` TO `"+member+"`;")
	read, _, err := sqlschema.Read([]byte(printed), "mysql")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", printed))
	held := slices.IndexFunc(read.Roles, func(role schemamodel.Role) bool { return role.Name == member })
	c.Assert(held, qt.Not(qt.Equals), -1, qt.Commentf("%s", printed))
	c.Assert(read.Roles[held].MemberOf, qt.DeepEquals, []string{group})
}

// dropRolesAtCleanup drops roles on the server of database when the test ends,
// because a role is server-wide and outlives the database.
func dropRolesAtCleanup(c *qt.C, database string, roles ...string) {
	c.Helper()
	c.Cleanup(func() {
		conn, err := dbschema.ConnectToDatabase(context.Background(), database)
		c.Assert(err, qt.IsNil)
		defer dbschema.CloseAndWarn(conn)
		for _, role := range roles {
			_, err := conn.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
			c.Check(err, qt.IsNil)
		}
	})
}
