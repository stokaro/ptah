//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestMigrationsDownKeepsAccessToARemovedTableRevokedE2E removes a table and a
// sequence whose access was revoked from the role default privileges give it
// to, and rolls back. The new objects start with that access, and the rollback
// takes it back.
func TestMigrationsDownKeepsAccessToARemovedTableRevokedE2E(t *testing.T) {
	c := qt.New(t)
	target := newHeldStateTarget(c, heldStateSchema("10")+`ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO {ro};
ALTER DEFAULT PRIVILEGES GRANT USAGE ON SEQUENCES TO {ro};
CREATE TABLE salaries (id serial PRIMARY KEY);
CREATE SEQUENCE ticket;
REVOKE ALL ON salaries, salaries_id_seq, ticket FROM {ro};
GRANT SELECT ON salaries TO {app};
`)
	mayUse := func() []string {
		return queryStrings(c, target.db, target.names.Replace(`SELECT r || ' ' || has_table_privilege(r, 'salaries', 'SELECT') || ' ' ||
	has_sequence_privilege(r, 'salaries_id_seq', 'USAGE') || ' ' || has_sequence_privilege(r, 'ticket', 'USAGE') FROM unnest(ARRAY['{ro}', '{app}']) r ORDER BY r = '{app}'`))
	}
	before := mayUse()

	target.upAndDown(c, heldStateSchema("10"))

	c.Assert(before, qt.DeepEquals, []string{target.names.Replace("{ro} false false false"), target.names.Replace("{app} true false false")})
	c.Assert(mayUse(), qt.DeepEquals, before)
}
