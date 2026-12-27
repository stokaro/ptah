//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// enumAccessQuery is the owner of the type st, its values, and whether it has
// privileges of its own.
const enumAccessQuery = `SELECT pg_get_userbyid(typowner) || ' ' || (SELECT string_agg(enumlabel, ',' ORDER BY enumsortorder) FROM pg_enum WHERE enumtypid = t.oid) || ' ' ||
	COALESCE((SELECT string_agg(CASE WHEN grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(grantee) END, ',' ORDER BY grantee) FROM aclexplode(typacl) WHERE grantee <> typowner), '-')
	FROM pg_type t WHERE typname = 'st'`

// enumAccessTables is what every database of this file holds beside the type.
const enumAccessTables = "CREATE TABLE t (id int PRIMARY KEY, s st);"

// enumRoles creates roles for a test and drops them when it ends. The names
// carry the time, since a role belongs to the server.
func enumRoles(c *qt.C, statements ...string) (admin, suffix string) {
	c.Helper()
	admin, suffix = dbtarget.URL(c, dbtarget.PostgreSQL), fmt.Sprint(time.Now().UnixNano())
	for _, statement := range statements {
		execOnDatabase(c, c.Context(), admin, fmt.Sprintf(statement, suffix))
	}
	return admin, suffix
}

// dropEnumRoles drops roles of a test, once the databases that name them are
// gone.
func dropEnumRoles(c *qt.C, admin string, roles ...string) {
	c.Helper()
	for _, role := range roles {
		execOnDatabase(c, context.Background(), admin, "DROP ROLE IF EXISTS "+role)
	}
}

// TestMigrationsRunOnAServerWithoutTheRolesOfAnEnumE2E generates a migration
// that creates an enum again from a database where the enum has an owner and a
// grant of its own, and runs it both ways on a database of a server that holds
// neither role. Each statement that names a role is left out there, and nothing
// else is: the type stays closed to every other role.
func TestMigrationsRunOnAServerWithoutTheRolesOfAnEnumE2E(t *testing.T) {
	c := qt.New(t)
	admin, suffix := enumRoles(c, "CREATE ROLE enum_owner_%s", "CREATE ROLE enum_web_%s")
	owner, web := "enum_owner_"+suffix, "enum_web_"+suffix
	c.Cleanup(func() { dropEnumRoles(c, admin, owner, web) })
	source := databaseBuiltFrom(c, heldEnum+enumAccessTables+"REVOKE USAGE ON TYPE st FROM PUBLIC; GRANT USAGE ON TYPE st TO "+web+"; ALTER TYPE st OWNER TO "+owner+";")
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	runPtahNative(c, "migrations", "generate", "--db-url", source, "--migrations-dir", dir, "--schema-file", writeSchemaSQL(c, declaredEnum+enumAccessTables), "--name", "enum")

	runPtahNative(c, "migrations", "up", "--db-url", source, "--migrations-dir", dir, "--allow-destructive")
	c.Assert(readStrings(c, source, enumAccessQuery), qt.DeepEquals, []string{owner + " a,b " + web})

	execOnDatabase(c, c.Context(), source, "DROP TABLE t", "DROP TYPE st")
	dropEnumRoles(c, admin, owner, web)
	target := databaseBuiltFrom(c, heldEnum+enumAccessTables)
	applier := readStrings(c, target, "SELECT current_user::text")[0]
	runPtahNative(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
	c.Assert(readStrings(c, target, enumAccessQuery), qt.DeepEquals, []string{applier + " a,b -"})
	c.Assert(readStrings(c, target, "SELECT (typacl IS NOT NULL)::text FROM pg_type WHERE typname = 'st'"), qt.DeepEquals, []string{"true"})
	runPtahNative(c, "migrations", "down", "--db-url", target, "--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(readStrings(c, target, enumAccessQuery), qt.DeepEquals, []string{applier + " a,b,c -"})
}

// TestSchemaApplyKeepsAnEnumItCannotGiveBackE2E removes a value from an enum of
// another role, as a role that may change the enum and may not give it back. The
// server asks for the right to set the owner and for the owner's CREATE on the
// schema. The plan says that the type stays with the role that ran it.
func TestSchemaApplyKeepsAnEnumItCannotGiveBackE2E(t *testing.T) {
	tests := []struct {
		name, membership, schema string
	}{
		{name: "an owner without CREATE on the schema", membership: "GRANT %[1]s TO %[2]s", schema: "GRANT USAGE ON SCHEMA public TO %[1]s"},
		{name: "a membership without SET", membership: "GRANT %[1]s TO %[2]s WITH SET FALSE, INHERIT TRUE", schema: "GRANT USAGE, CREATE ON SCHEMA public TO %[1]s"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin, suffix := enumRoles(c, "CREATE ROLE enum_owner_%s", "CREATE ROLE enum_applier_%s LOGIN PASSWORD 'applier'")
			owner, applier := "enum_owner_"+suffix, "enum_applier_"+suffix
			c.Cleanup(func() { dropEnumRoles(c, admin, applier, owner) })
			execOnDatabase(c, c.Context(), admin, fmt.Sprintf(test.membership, owner, applier))
			target := databaseBuiltFrom(c, heldEnum+enumAccessTables+"REVOKE CREATE ON SCHEMA public FROM PUBLIC; GRANT USAGE, CREATE ON SCHEMA public TO "+applier+"; "+fmt.Sprintf(test.schema, owner)+
				"; ALTER TABLE t OWNER TO "+applier+"; ALTER TYPE st OWNER TO "+owner+";")
			address, err := url.Parse(target)
			c.Assert(err, qt.IsNil)
			address.User = url.UserPassword(applier, "applier")

			out := runPtahNative(c, "schema", "apply", "--db-url", address.String(), "--schema-file", writeSchemaSQL(c, declaredEnum+enumAccessTables), "--auto-approve")

			c.Assert(out, qt.Contains, fmt.Sprintf("-- WARNING: enum public.st belongs to role %q, and the role that runs this plan may not give it back", owner))
			c.Assert(readStrings(c, target, enumAccessQuery), qt.DeepEquals, []string{applier + " a,b -"})
		})
	}
}
