//go:build integration

package integration_test

import (
	"database/sql"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// postgresSequencePrivileges lists, in order, the privileges role holds on the
// sequence s1, as its ACL reports them.
const postgresSequencePrivileges = `
	SELECT a.privilege_type FROM pg_class c
	CROSS JOIN LATERAL aclexplode(c.relacl) a
	JOIN pg_roles r ON r.oid = a.grantee
	WHERE c.relname = 's1' AND c.relkind = 'S' AND r.rolname = $1
	ORDER BY 1`

// oracleSequencePrivileges lists, in order, the privileges role holds on the
// sequence S1 of the schema the second argument names.
const oracleSequencePrivileges = `
	SELECT privilege FROM all_tab_privs
	WHERE grantee = :1 AND table_schema = :2 AND table_name = 'S1' AND type = 'SEQUENCE'
	ORDER BY privilege`

// What `ptah db read` writes for a grant on a sequence is read back as a grant
// on the sequence, as the read reports it. A plan against the database it came
// from is empty, an apply of the file without the grant revokes it, an apply of
// the whole file grants it back, and a last plan is empty.
func TestDBReadSequenceGrantsReadBackPostgresE2E(t *testing.T) {
	c := qt.New(t)
	server := newPostgresRevokeAllServer(c, "CREATE SEQUENCE s1")
	execRevokeAllSetup(c, server.catalog, server.role, "", "GRANT SELECT, UPDATE ON s1 TO {role}")
	held := []string{"SELECT", "UPDATE"}

	trip := roundTripGrants(c, server.url, `(?m)^GRANT [A-Z, ]+ ON SEQUENCE .*\n`, func() []string {
		return grantRows(c, server.catalog, postgresSequencePrivileges, server.role)
	})

	c.Assert(trip.before, qt.DeepEquals, held)
	c.Assert(trip.read.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.read.Stdout, trip.read.Stderr))
	c.Assert(trip.synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("read:\n%s\nstderr:\n%s", trip.read.Stdout, trip.synced.Stderr))
	c.Assert(trip.revoked.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.revoked.Stdout, trip.revoked.Stderr))
	c.Assert(trip.afterRevoke, qt.HasLen, 0)
	c.Assert(trip.granted.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.granted.Stdout, trip.granted.Stderr))
	c.Assert(trip.afterGrant, qt.DeepEquals, held)
	c.Assert(trip.resynced.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("stderr:\n%s", trip.resynced.Stderr))
}

// Oracle's GRANT names no object kind, so `ptah db read` writes a grant on a
// sequence as it writes one on a table. Read as a table grant, the file does
// not match the sequence grant the read reports: the plan grants the
// privileges and revokes them in the same run, and the role holds nothing on
// the sequence after the apply.
//
// The grant is SELECT and ALTER, which every Oracle line reports. KEEP
// SEQUENCE has its own tests, because the lines before 23 do not report it.
func TestDBReadSequenceGrantsReadBackOracleE2E(t *testing.T) {
	c := qt.New(t)
	server, account := newOracleSequenceGrantServer(c, "GRANT ALTER, SELECT ON s1 TO {role}")
	held := []string{"ALTER", "SELECT"}

	trip := roundTripGrants(c, server.url, `(?m)^GRANT [A-Z, ]+ ON [^ ]*S1 .*\n`, func() []string {
		return grantRows(c, server.catalog, oracleSequencePrivileges, server.role, account)
	})

	c.Assert(trip.before, qt.DeepEquals, held)
	c.Assert(trip.read.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.read.Stdout, trip.read.Stderr))
	c.Assert(trip.read.Stdout, qt.Matches, `(?s).*GRANT ALTER.* ON [^ ]*S1 .*`)
	c.Assert(trip.synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("read:\n%s\nstderr:\n%s", trip.read.Stdout, trip.synced.Stderr))
	c.Assert(trip.revoked.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.revoked.Stdout, trip.revoked.Stderr))
	c.Assert(trip.afterRevoke, qt.HasLen, 0)
	c.Assert(trip.granted.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", trip.granted.Stdout, trip.granted.Stderr))
	c.Assert(trip.granted.Stdout, qt.Not(qt.Matches), `(?s).*REVOKE .*`)
	c.Assert(trip.afterGrant, qt.DeepEquals, held)
	c.Assert(trip.resynced.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("stderr:\n%s", trip.resynced.Stderr))
}

// A grant on a sequence written by hand without SEQUENCE is a grant on the
// sequence: the apply grants it, the role holds it afterwards, and the next
// plan is empty.
func TestSchemaApplyPostgresGrantsOnASequenceByNameE2E(t *testing.T) {
	c := qt.New(t)
	server := newPostgresRevokeAllServer(c, "CREATE SEQUENCE s1")
	declared := strings.ReplaceAll("CREATE TABLE t1 (id int PRIMARY KEY, name text);\nCREATE SEQUENCE s1;\n"+
		"GRANT SELECT, UPDATE ON s1 TO {role};\n", "{role}", server.role)

	applied := applyReadBack(c, server.url, declared, "--auto-approve")
	held := grantRows(c, server.catalog, postgresSequencePrivileges, server.role)
	replanned := applyReadBack(c, server.url, declared, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(held, qt.DeepEquals, []string{"SELECT", "UPDATE"})
	c.Assert(replanned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("stderr:\n%s", replanned.Stderr))
}

// The same grant on Oracle, whose GRANT has no SEQUENCE to write.
func TestSchemaApplyOracleGrantsOnASequenceByNameE2E(t *testing.T) {
	c := qt.New(t)
	server, account := newOracleSequenceGrantServer(c)
	declared := strings.ReplaceAll("CREATE TABLE t1 (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50));\nCREATE SEQUENCE s1;\n"+
		"GRANT SELECT ON t1 TO {role};\nGRANT ALTER, SELECT ON s1 TO {role};\n", "{role}", server.role)

	applied := applyReadBack(c, server.url, declared, "--auto-approve")
	held := grantRows(c, server.catalog, oracleSequencePrivileges, server.role, account)
	replanned := applyReadBack(c, server.url, declared, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(held, qt.DeepEquals, []string{"ALTER", "SELECT"})
	c.Assert(replanned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("stdout:\n%s\nstderr:\n%s", replanned.Stdout, replanned.Stderr))
}

// A declared KEEP SEQUENCE grant converges on Oracle 23, whose catalog reports
// the privilege: the apply grants it beside SELECT, the read reports both, and
// the next plan is empty. The test asks for the 23 server by its engine, so
// the Oracle 19c leg does not select it.
func TestSchemaApplyOracle23KeepSequenceGrantConvergesE2E(t *testing.T) {
	c := qt.New(t)
	server, account := newOracleSequenceGrantServerOn(c, dbtarget.OracleAdmin23)
	declared := oracleKeepSequenceDeclaration(server.role)

	applied := applyReadBack(c, server.url, declared, "--auto-approve")
	held := grantRows(c, server.catalog, oracleSequencePrivileges, server.role, account)
	replanned := applyReadBack(c, server.url, declared, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(held, qt.DeepEquals, []string{"KEEP SEQUENCE", "SELECT"})
	c.Assert(replanned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("stdout:\n%s\nstderr:\n%s", replanned.Stdout, replanned.Stderr))
}

// Ptah refuses a declared KEEP SEQUENCE grant on exactly the lines whose
// catalog cannot report one. Before Oracle 23 no *_TAB_PRIVS view names the
// privilege, so the read would never see the grant and every plan would grant
// it again; the refusal comes before any statement runs, so the SELECT
// declared beside it is not granted either.
//
// Whether the line reports the privilege is read from TABLE_PRIVILEGE_MAP with
// SQL, which is where the views take the name from, and not from the
// capabilities Ptah resolves for the connection. A line resolved to the wrong
// preset therefore fails here in either direction. The test runs on every
// Oracle server the contour offers: on 23 on the contour's shards, where the
// map names KEEP SEQUENCE and the apply grants SELECT, and on 19c on its leg,
// where it does not and the apply is refused. Each assertion compares with the
// measured answer, so neither half is a branch.
func TestSchemaApplyOracleKeepSequenceGrantRefusalFollowsTheCatalogE2E(t *testing.T) {
	c := qt.New(t)
	server, account := newOracleSequenceGrantServer(c)
	reported := oracleCatalogNamesKeepSequence(c, server.catalog)

	applied := applyReadBack(c, server.url, oracleKeepSequenceDeclaration(server.role), "--auto-approve")
	held := grantRows(c, server.catalog, oracleSequencePrivileges, server.role, account)
	refusal := regexp.MustCompile(`oracle: GRANT KEEP SEQUENCE ON \S+ TO "` + server.role + `": this server's catalog ` +
		`does not report a KEEP SEQUENCE grant, because TABLE_PRIVILEGE_MAP names no such privilege before Oracle 23`)
	output := qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr)

	c.Assert(applied.ExitCode == 0, qt.Equals, reported, output)
	c.Assert(refusal.MatchString(applied.Stderr), qt.Equals, !reported, output)
	c.Assert(slices.Contains(held, "SELECT"), qt.Equals, reported, qt.Commentf("held: %v", held))
}

// oracleKeepSequenceDeclaration declares t1 and s1 with role holding SELECT on
// t1 and KEEP SEQUENCE and SELECT on s1.
func oracleKeepSequenceDeclaration(role string) string {
	return strings.ReplaceAll("CREATE TABLE t1 (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50));\nCREATE SEQUENCE s1;\n"+
		"GRANT SELECT ON t1 TO {role};\nGRANT KEEP SEQUENCE, SELECT ON s1 TO {role};\n", "{role}", role)
}

// oracleCatalogNamesKeepSequence reports whether TABLE_PRIVILEGE_MAP, which
// every *_TAB_PRIVS view joins for the privilege's name, names KEEP SEQUENCE.
// It answers from the server alone: 23 names it, 21 and 19c do not.
func oracleCatalogNamesKeepSequence(c *qt.C, catalog *sql.DB) bool {
	c.Helper()
	var named int
	err := catalog.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM table_privilege_map WHERE name = 'KEEP SEQUENCE'").Scan(&named)
	c.Assert(err, qt.IsNil)
	return named > 0
}

// newOracleSequenceGrantServer is [newOracleRevokeAllServer] with the role
// holding SELECT on t1 and the account owning the sequence s1, then runs held.
// The account is given CREATE SEQUENCE for it.
func newOracleSequenceGrantServer(c *qt.C, held ...string) (revokeAllServer, string) {
	c.Helper()
	return newOracleSequenceGrantServerOn(c, dbtarget.OracleAdmin, held...)
}

// newOracleSequenceGrantServerOn is [newOracleSequenceGrantServer] on the
// server the administrative engine admin names, which it names nowhere else.
func newOracleSequenceGrantServerOn(c *qt.C, admin dbtarget.Engine, held ...string) (revokeAllServer, string) {
	c.Helper()
	server, account := newOracleRevokeAllServerOn(c, admin, "GRANT SELECT ON t1 TO {role}")
	adminConn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, admin))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(adminConn) })
	execOracle(c.Context(), c, adminConn, "GRANT CREATE SEQUENCE TO "+account)
	execRevokeAllSetup(c, server.catalog, server.role, "", append([]string{"CREATE SEQUENCE s1"}, held...)...)
	return server, account
}
