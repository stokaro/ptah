package devclean_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devclean/replay"
)

// replayedFile is what a run sends for the statements of one file, or the
// refusal of the first statement the guard does not accept: it validates each
// statement the guard does not account for as a role change, and sends the
// rewrite of every one.
func replayedFile(guard *devclean.ReplayGuard, statements []string) ([]string, error) {
	roles := guard.RoleStatements(statements)
	sent := make([]string, 0, len(statements))
	for at, statement := range statements {
		if !slices.Contains(roles, at) {
			if err := guard.ValidateStatement(statement); err != nil {
				return nil, err
			}
		}
		sent = append(sent, guard.RewriteStatement(statement))
	}
	return sent, nil
}

const (
	giveView  = `ALTER VIEW "public"."v" OWNER TO "Payroll"`
	actAs     = `SET ROLE "Payroll"`
	grantView = `GRANT SELECT ON TABLE "public"."v" TO "deployer"`
	resetRole = "RESET ROLE"
	leftOut   = "SELECT 1"
	// oddRole is a quoted name that a reader of text could take for more than
	// one statement.
	oddRole = `"pay""roll; CREATE ROLE x; -- y /* z */"`
)

// TestReplayGuard_ActsAsAnOwner_HappyPath pins the role change of a file that a
// replay accepts: a SET ROLE to a role that an ALTER ... OWNER TO of the same
// file names, up to the RESET ROLE after it. The run sends a statement that
// does nothing for each of the two, so everything between them runs as the role
// of the replay.
func TestReplayGuard_ActsAsAnOwner_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name       string
		statements []string
		want       []string
	}{
		{name: "after the change of owner", statements: []string{giveView, actAs, grantView, resetRole}, want: []string{giveView, leftOut, grantView, leftOut}},
		{name: "before it, ahead of a drop",
			statements: []string{actAs, "DROP RULE r ON v", resetRole, "DROP VIEW v", "CREATE VIEW v AS SELECT 1 AS id", giveView},
			want:       []string{leftOut, "DROP RULE r ON v", leftOut, "DROP VIEW v", "CREATE VIEW v AS SELECT 1 AS id", giveView}},
		{name: "two pairs", statements: []string{giveView, actAs, grantView, resetRole, "CREATE TABLE t (id int)", actAs, grantView, resetRole},
			want: []string{giveView, leftOut, grantView, leftOut, "CREATE TABLE t (id int)", leftOut, grantView, leftOut}},
		{name: "an unquoted name in another case", statements: []string{"ALTER MATERIALIZED VIEW mv OWNER TO PayRoll", "set role payroll", grantView, "reset role;"},
			want: []string{"ALTER MATERIALIZED VIEW mv OWNER TO PayRoll", leftOut, grantView, leftOut}},
		{name: "separators at the end", statements: []string{giveView + ";", actAs + " ;", grantView, resetRole + ";\n"}, want: []string{giveView + ";", leftOut, grantView, leftOut}},
		{name: "a comment in front of the change of owner", statements: []string{"-- back to its owner\n" + giveView, actAs, grantView, resetRole},
			want: []string{"-- back to its owner\n" + giveView, leftOut, grantView, leftOut}},
		{name: "a name with a quote, a separator and comments", statements: []string{"ALTER VIEW v OWNER TO " + oddRole, "SET ROLE " + oddRole, grantView, resetRole},
			want: []string{"ALTER VIEW v OWNER TO " + oddRole, leftOut, grantView, leftOut}},
	} {
		for _, dialect := range []string{platform.Postgres, platform.YugabyteDB} {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				got, err := replayedFile(devclean.NewReplayGuard(catalog.ServerInfo{Dialect: dialect}, devclean.ReplayRealmDatabase), test.statements)

				c.Assert(err, qt.IsNil)
				c.Assert(got, qt.DeepEquals, test.want)
			})
		}
	}
}

// TestReplayGuard_ActsAsAnOwner_FailurePath pins that every other change of the
// session's role stays refused, on a dev database, on a server the run owns
// and for SQL the operator trusts alike, and that the pair lifts no refusal of
// a statement between its two.
func TestReplayGuard_ActsAsAnOwner_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name       string
		statements []string
		operation  string
	}{
		{name: "no RESET", statements: []string{giveView, actAs, grantView}, operation: "SET ROLE"},
		{name: "a RESET alone", statements: []string{giveView, grantView, resetRole}, operation: "RESET"},
		{name: "a RESET ahead of the SET", statements: []string{giveView, resetRole, actAs, grantView}, operation: "RESET"},
		{name: "a role no OWNER TO names", statements: []string{`SET ROLE "Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "another role", statements: []string{giveView, `SET ROLE "postgres"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a role that differs in case", statements: []string{giveView, "SET ROLE Payroll", grantView, resetRole}, operation: "SET ROLE"},
		{name: "a role that only a comment gives an object to", statements: []string{"-- ALTER VIEW v OWNER TO \"Payroll\"\nCREATE TABLE t (id int)", actAs, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a role that only a string names", statements: []string{`COMMENT ON VIEW v IS 'ALTER VIEW v OWNER TO "Payroll"'`, actAs, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a name in a string", statements: []string{giveView, "SET ROLE 'Payroll'", grantView, resetRole}, operation: "SET ROLE"},
		{name: "NONE", statements: []string{`ALTER VIEW v OWNER TO "none"`, "SET ROLE NONE", grantView, resetRole}, operation: "SET ROLE"},
		{name: "a quoted NONE", statements: []string{`ALTER VIEW v OWNER TO "none"`, `SET ROLE "none"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a second statement", statements: []string{giveView, actAs + "; CREATE ROLE x", grantView, resetRole}, operation: "SET ROLE"},
		{name: "a second statement behind the RESET", statements: []string{giveView, actAs, grantView, resetRole + "; CREATE ROLE x"}, operation: "SET ROLE"},
		{name: "a second statement that a quote in a comment hides", statements: []string{giveView, actAs + ` /* " */; CREATE ROLE x; -- "`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a separator ahead of the name", statements: []string{giveView, `SET ROLE; "Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a comment in the statement", statements: []string{giveView, `SET ROLE /* the owner */ "Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a comment in the RESET", statements: []string{giveView, actAs, grantView, "RESET /* ; */ ROLE"}, operation: "SET ROLE"},
		{name: "a name that is not closed", statements: []string{giveView, `SET ROLE "Payroll`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a Unicode escape for a name", statements: []string{giveView, `SET ROLE U&"Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a name that differs behind a quote", statements: []string{"ALTER VIEW v OWNER TO " + oddRole, `SET ROLE "pay""roll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a name that differs in a quote of another kind", statements: []string{giveView, `SET ROLE "'Payroll'"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a parameter in place of SET ROLE", statements: []string{giveView, `SET role = "Payroll"`, grantView, resetRole}, operation: "SET"},
		{name: "a quoted parameter in place of RESET ROLE", statements: []string{giveView, actAs, grantView, `RESET "role"`}, operation: "SET ROLE"},
		{name: "SET LOCAL ROLE", statements: []string{giveView, `SET LOCAL ROLE "Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "SET SESSION ROLE", statements: []string{giveView, `SET SESSION ROLE "Payroll"`, grantView, resetRole}, operation: "SET ROLE"},
		{name: "SET SESSION AUTHORIZATION", statements: []string{giveView, `SET SESSION AUTHORIZATION "Payroll"`, grantView, "RESET SESSION AUTHORIZATION"}, operation: "SET SESSION AUTHORIZATION"},
		{name: "SET SESSION AUTHORIZATION in a pair", statements: []string{giveView, actAs, `SET SESSION AUTHORIZATION "Payroll"`, resetRole}, operation: "SET ROLE"},
		{name: "a nested pair", statements: []string{giveView, actAs, actAs, grantView, resetRole, resetRole}, operation: "SET ROLE"},
		{name: "RESET ALL in place of RESET ROLE", statements: []string{giveView, actAs, grantView, "RESET ALL"}, operation: "SET ROLE"},
		{name: "a pair after a role that stays", statements: []string{giveView, `SET LOCAL ROLE "Payroll"`, actAs, grantView, resetRole}, operation: "SET ROLE"},
		{name: "a server setting in the pair", statements: []string{giveView, actAs, "ALTER SYSTEM SET work_mem = '1GB'", resetRole}, operation: "ALTER SYSTEM"},
		{name: "a catalog in the pair", statements: []string{giveView, actAs, "DELETE FROM pg_catalog.pg_class", resetRole}, operation: "protected namespace"},
		{name: "a setting call in the pair", statements: []string{giveView, actAs, "SELECT set_config('role', 'postgres', false)", resetRole}, operation: "cluster control function"},
	} {
		for realm, name := range map[devclean.ReplayRealm]string{devclean.ReplayRealmDatabase: "dev database", devclean.ReplayRealmServer: "owned server"} {
			t.Run(test.name+" on a "+name, func(t *testing.T) {
				c := qt.New(t)

				got, err := replayedFile(devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.Postgres}, realm), test.statements)

				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
				c.Assert(err.Error(), qt.Contains, test.operation)
				c.Assert(got, qt.IsNil)
			})
		}
	}
}

// TestReplayGuard_ActsAsAnOwner_AStatementRefusedAloneIsRefusedInAPair takes the
// two statements of a pair away: what the guard refuses between them, it
// refuses in the same words without them.
func TestReplayGuard_ActsAsAnOwner_AStatementRefusedAloneIsRefusedInAPair(t *testing.T) {
	for _, statement := range []string{"CREATE ROLE app", "DROP DATABASE other", "COPY t TO PROGRAM 'cat'", "SET search_path = pg_catalog", "DO $$ BEGIN NULL; END $$"} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			guard := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.Postgres}, devclean.ReplayRealmDatabase)

			alone := guard.ValidateStatement(statement)
			_, inPair := replayedFile(guard, []string{giveView, actAs, statement, resetRole})

			c.Assert(alone, qt.ErrorIs, replay.ErrRefused)
			c.Assert(inPair, qt.ErrorIs, replay.ErrRefused)
			c.Assert(inPair.Error(), qt.Equals, alone.Error())
		})
	}
}
