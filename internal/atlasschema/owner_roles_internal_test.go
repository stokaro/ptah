package atlasschema

// White-box testing required: refuseOwnerTransfers takes the writer through an
// unexported interface, and the exported path, CheckApplyStatements, reaches it
// only through a live connection's writer. The fake checker here is what lets
// an offline test see that plannedOwners hands each ownership statement the
// roles and memberships of the statements before it.

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/objectowner"
)

// fakeOwnerChecker answers that app may not give an object to rv_a, and that
// the server holds rv_a and nothing else a test asks about.
type fakeOwnerChecker struct{}

func (fakeOwnerChecker) OwnerTransfers(context.Context) (objectowner.Transfers, error) {
	return objectowner.Transfers{Connected: "app", Privilege: "SET", Refused: []string{"rv_a"}}, nil
}

func (fakeOwnerChecker) HeldRoles(_ context.Context, role, _ string) ([]string, error) {
	return map[string][]string{"rv_a": {"rv_a"}}[role], nil
}

func (fakeOwnerChecker) Relation(_ context.Context, _, _, _ string) (objectowner.Relation, error) {
	return objectowner.Relation{}, nil
}

// TestRefuseOwnerTransfers_HappyPath pins that an ownership statement is
// judged with the statements before it: a GRANT of the owner to the
// connection, and a chain through a role the plan creates.
func TestRefuseOwnerTransfers_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
	}{
		{name: "a grant of the owner", statements: []string{"GRANT rv_a TO app", `ALTER VIEW "v" OWNER TO "rv_a"`}},
		{name: "a chain through a role the plan creates",
			statements: []string{"CREATE USER fresh", "GRANT fresh TO app", "GRANT rv_a TO fresh", `ALTER VIEW "v" OWNER TO "rv_a"`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseOwnerTransfers(c.Context(), "postgres", fakeOwnerChecker{}, plannedOwners("postgres", test.statements))

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestRefuseOwnerTransfers_FailurePath pins that a statement after the
// ownership statement does not count, and that a REVOKE between the grant and
// the ownership statement takes the grant away.
func TestRefuseOwnerTransfers_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
	}{
		{name: "a grant after the statement", statements: []string{`ALTER VIEW "v" OWNER TO "rv_a"`, "GRANT rv_a TO app"}},
		{name: "a revoke after the grant", statements: []string{"GRANT rv_a TO app", "REVOKE rv_a FROM app", `ALTER VIEW "v" OWNER TO "rv_a"`}},
		{name: "a block after the grant", statements: []string{"GRANT rv_a TO app", "DO $$ BEGIN REVOKE rv_a FROM app; END $$", `ALTER VIEW "v" OWNER TO "rv_a"`}},
		{name: "a block before the grant", statements: []string{"SET ROLE other", "GRANT rv_a TO app", `ALTER VIEW "v" OWNER TO "rv_a"`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseOwnerTransfers(c.Context(), "postgres", fakeOwnerChecker{}, plannedOwners("postgres", test.statements))

			var refusal *OwnerTransferError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal.Role, qt.Equals, "rv_a")
		})
	}
}

// heldObjectChecker answers that app may give an object to any role, and that
// the server holds the object of each kind it is asked about in a schema where
// no role holds CREATE, except a publication, which has no schema. It records
// the kind and the name of each object it is asked about.
type heldObjectChecker struct{ kinds, names *[]string }

func (heldObjectChecker) OwnerTransfers(context.Context) (objectowner.Transfers, error) {
	return objectowner.Transfers{Connected: "app", Privilege: "SET", Refused: make([]string, 0)}, nil
}

func (heldObjectChecker) HeldRoles(_ context.Context, _, _ string) ([]string, error) {
	return nil, nil
}

func (h heldObjectChecker) Relation(_ context.Context, kind, written, _ string) (objectowner.Relation, error) {
	*h.kinds, *h.names = append(*h.kinds, kind), append(*h.names, written)
	if kind == "PUBLICATION" {
		return objectowner.Relation{Owner: "rv_b"}, nil
	}
	return objectowner.Relation{Owner: "rv_b", Schema: "public"}, nil
}

// TestRefuseOwnerTransfers_LeavesAPublicationsDatabaseToTheServer_HappyPath
// pins that a publication's owner is asked about as a publication, and that a
// new owner of one is not refused for the CREATE privilege on a schema: a
// publication has none, and the server checks CREATE on the database.
func TestRefuseOwnerTransfers_LeavesAPublicationsDatabaseToTheServer_HappyPath(t *testing.T) {
	c := qt.New(t)
	var kinds, names []string

	err := refuseOwnerTransfers(c.Context(), "postgres", heldObjectChecker{kinds: &kinds, names: &names},
		plannedOwners("postgres", []string{`ALTER PUBLICATION "feed" OWNER TO "rv_a"`}))

	c.Assert(err, qt.IsNil)
	c.Assert(kinds, qt.DeepEquals, []string{"PUBLICATION"})
}

// TestRefuseOwnerTransfers_RefusesAViewsSchema_FailurePath is the control for
// the publication: a view or a routine the server holds, in a schema where the
// new owner holds no CREATE, is refused. A routine is asked about with its input
// types, since its name can be several overloads.
func TestRefuseOwnerTransfers_RefusesAViewsSchema_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, statement, kind, asked string }{
		{name: "a view", statement: `ALTER VIEW "feed" OWNER TO "rv_a"`, kind: "VIEW", asked: `"feed"`},
		{name: "a function", statement: `ALTER FUNCTION "public"."f"(a integer, "T" "v") OWNER TO "rv_a"`, kind: "FUNCTION", asked: `"public"."f"(integer, "v")`},
		{name: "a procedure", statement: `ALTER PROCEDURE "p"() OWNER TO "rv_a"`, kind: "PROCEDURE", asked: `"p"()`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var kinds, names []string

			err := refuseOwnerTransfers(c.Context(), "postgres", heldObjectChecker{kinds: &kinds, names: &names},
				plannedOwners("postgres", []string{test.statement}))

			var refusal *OwnerSchemaError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal.Schema, qt.Equals, "public")
			c.Assert(kinds, qt.DeepEquals, []string{test.kind})
			c.Assert(names, qt.DeepEquals, []string{test.asked})
		})
	}
}

// TestRefuseMissingRoles_HappyPath pins the roles an ownership statement may
// name: one the server holds, one a statement before creates, the new name of
// a role a statement before renames, a role the plan drops where a
// statement the reader does not read may create it again, which the server
// decides, and a word for the role of the session.
func TestRefuseMissingRoles_HappyPath(t *testing.T) {
	for _, statements := range [][]string{
		{`ALTER VIEW "v" OWNER TO "rv_a"`},
		{"CREATE USER fresh", `ALTER VIEW "v" OWNER TO "fresh"`},
		{"ALTER ROLE rv_a RENAME TO renamed", `ALTER VIEW "v" OWNER TO "renamed"`},
		{"DROP ROLE rv_a", "CREATE ROLE rv_a", `ALTER VIEW "v" OWNER TO "rv_a"`},
		{"DROP ROLE rv_a", "DO $$ BEGIN CREATE ROLE rv_a; END $$", `ALTER VIEW "v" OWNER TO "rv_a"`},
		{"ALTER VIEW v OWNER TO CURRENT_USER"},
		{"ALTER VIEW v OWNER TO current_role"},
		{"ALTER MATERIALIZED VIEW v OWNER TO SESSION_USER"},
	} {
		t.Run(strings.Join(statements, "; "), func(t *testing.T) {
			c := qt.New(t)

			c.Assert(refuseMissingRoles("postgres", []string{"rv_a"}, plannedOwners("postgres", statements)), qt.IsNil)
		})
	}
}

// TestRefuseMissingRoles_FailurePath pins that a role a statement before the
// ownership statement renames or drops away is one the server will not hold,
// and that a quoted "current_user" is the name of a role.
func TestRefuseMissingRoles_FailurePath(t *testing.T) {
	for _, statements := range [][]string{
		{"ALTER ROLE rv_a RENAME TO renamed", `ALTER VIEW "v" OWNER TO "rv_a"`},
		{"DROP ROLE rv_a", `ALTER VIEW "v" OWNER TO "rv_a"`},
		{"CREATE USER fresh", "ALTER ROLE fresh RENAME TO other", `ALTER VIEW "v" OWNER TO "fresh"`},
		{`ALTER VIEW v OWNER TO "current_user"`},
	} {
		t.Run(strings.Join(statements, "; "), func(t *testing.T) {
			c := qt.New(t)

			err := refuseMissingRoles("postgres", []string{"rv_a"}, plannedOwners("postgres", statements))

			var refusal *MissingOwnerRoleError
			c.Assert(err, qt.ErrorAs, &refusal)
		})
	}
}

// TestRollbackOwners pins which statements of a rollback are asked about: the
// ones ahead of a statement that may change memberships in a way the reader
// does not read. A down file can hold a block a person wrote that grants the
// role, and the server accepts the statement behind it.
func TestRollbackOwners(t *testing.T) {
	const give, grant = `ALTER VIEW "v" OWNER TO "rv_a"`, "DO $$ BEGIN GRANT rv_a TO app; END $$"
	for _, test := range []struct {
		name       string
		statements []string
		want       int
	}{
		{name: "a view", statements: []string{"CREATE VIEW v AS SELECT 1", give}, want: 1},
		{name: "a view behind a block", statements: []string{grant, "CREATE VIEW v AS SELECT 1", give}},
		{name: "one ahead of a block and one behind it", statements: []string{give, grant, give}, want: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(rollbackOwners("postgres", test.statements), qt.HasLen, test.want)
		})
	}
}
