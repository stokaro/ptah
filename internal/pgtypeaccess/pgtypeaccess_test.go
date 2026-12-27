package pgtypeaccess_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/pgtypeaccess"
)

// everyStep holds each action once, for roles whose names need quotes.
var everyStep = []pgtypeaccess.Step{
	{Action: pgtypeaccess.RevokeUsage, Role: "old"}, {Action: pgtypeaccess.RevokeOption, Role: "ops"}, {Action: pgtypeaccess.GrantUsage, Role: `We"b $ptah$`},
	{Action: pgtypeaccess.GrantUsageWithOption, Role: "it's; GRANT"}, {Action: pgtypeaccess.SetOwner, Role: "App"},
}

// TestBlock pins the text of a block: each statement runs where its role exists,
// and the owner changes where the role that runs the block may give the type
// away.
func TestBlock(t *testing.T) {
	c := qt.New(t)

	got := pgtypeaccess.Block(`"app"."st"`, []pgtypeaccess.Step{{Action: pgtypeaccess.GrantUsage, Role: "web"}, {Action: pgtypeaccess.SetOwner, Role: "own"}})

	c.Assert(got, qt.Equals, `DO $ptah$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'web') THEN
        RAISE WARNING '%', 'role "web" does not exist on this server, so it gets no USAGE on type "app"."st"';
    ELSE
        GRANT USAGE ON TYPE "app"."st" TO "web";
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'own') THEN
        RAISE WARNING '%', 'role "own" does not exist on this server, so it cannot own type "app"."st"';
    ELSIF NOT pg_catalog.pg_has_role('own', CASE WHEN pg_catalog.current_setting('server_version_num')::integer >= 160000 THEN 'SET' ELSE 'MEMBER' END)
        OR NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user) AND NOT pg_catalog.has_schema_privilege('own',
            (SELECT typnamespace FROM pg_catalog.pg_type WHERE oid = '"app"."st"'::pg_catalog.regtype), 'CREATE') THEN
        RAISE WARNING '%', 'type "app"."st" belongs to role "own", and the role that runs this plan may not give it back: it needs the right to SET ROLE to "own", and "own" needs CREATE on the schema. The type will belong to the role that runs this plan';
    ELSE
        ALTER TYPE "app"."st" OWNER TO "own";
    END IF;
END
$ptah$`)
}

// readBlock reads text as a dev replay reads a statement.
func readBlock(text string) ([]string, bool) {
	return pgtypeaccess.Read(replay.Tokens(text, dialectlexer.Options("postgres")))
}

// TestRead_HappyPath reads the statements of a block back, whatever the names
// in it hold.
func TestRead_HappyPath(t *testing.T) {
	for _, path := range []string{`"st"`, `"My-Schema"."s;t FROM ""x"" "`} {
		t.Run(path, func(t *testing.T) {
			c := qt.New(t)

			got, ok := readBlock(pgtypeaccess.Block(path, everyStep) + ";")

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, []string{
				"REVOKE USAGE ON TYPE " + path + ` FROM "old"`, "REVOKE GRANT OPTION FOR USAGE ON TYPE " + path + ` FROM "ops"`,
				"GRANT USAGE ON TYPE " + path + ` TO "We""b $ptah$"`, "GRANT USAGE ON TYPE " + path + ` TO "it's; GRANT" WITH GRANT OPTION`,
				"ALTER TYPE " + path + ` OWNER TO "App"`,
			})
		})
	}
}

// TestRead_FailurePath pins that no other DO block is read: the guard of a dev
// replay lets the statements of a block run because the block holds nothing
// else.
func TestRead_FailurePath(t *testing.T) {
	block := pgtypeaccess.Block(`"st"`, everyStep)
	tests := []struct{ name, text string }{
		{name: "another block", text: "DO $$ BEGIN CREATE ROLE x; END $$"},
		{name: "a statement ahead of the steps", text: strings.Replace(block, "BEGIN\n", "BEGIN\n    CREATE ROLE x;\n", 1)},
		{name: "a statement in a branch", text: strings.Replace(block, "    ELSE\n", "    ELSE\n        PERFORM pg_sleep(1);\n", 1)},
		{name: "another condition", text: strings.Replace(block, "NOT EXISTS (SELECT 1", "NOT EXISTS (SELECT dblink_exec('x')", 1)},
		{name: "another warning", text: strings.Replace(block, "does not exist on this server", "is gone", 1)},
		{name: "a name without quotes", text: pgtypeaccess.Block("app.st", everyStep)},
		{name: "a comment in the place of the name", text: pgtypeaccess.Block(`st TO web /* " */; CREATE ROLE x; GRANT USAGE ON TYPE st /* " */`, everyStep[2:3])},
		{name: "a block without a step", text: pgtypeaccess.Block(`"st"`, nil)},
		{name: "a language", text: strings.Replace(block, "DO ", "DO LANGUAGE plpython3u ", 1)},
		{name: "no block", text: `GRANT USAGE ON TYPE "st" TO "web"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := readBlock(test.text)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.HasLen, 0)
		})
	}
}
