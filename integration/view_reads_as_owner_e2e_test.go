//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

const (
	// securedNotes is notes with a policy that shows only one of its
	// rows, a view of {low} on it, and a materialized view filled from the
	// view. The policy holds for {low} and not for the owner of the table.
	securedNotes = `INSERT INTO notes VALUES (1, 'open', 1), (2, 'secret', 2);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY open_notes ON notes USING (n = 1);
GRANT SELECT ON notes TO {low};
GRANT USAGE, CREATE ON SCHEMA public TO {low};
`
	securedViews = `CREATE VIEW titles AS SELECT id, title FROM notes;
CREATE MATERIALIZED VIEW title_copy AS SELECT id, title FROM titles;
`
	securedPolicy = `ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY open_notes ON notes USING (n = 1);
`
)

// securedParts is what waits for a view's owner or for a later object: a part of
// the view, or a grant the same plan adds.
type securedParts struct {
	name string
	// held is what the database holds on the views, and declared what the
	// schema declares beside them.
	held, declared string
}

var securedPartsOfAView = []securedParts{
	{name: "nothing"},
	{name: "a column default", held: "ALTER VIEW titles ALTER COLUMN title SET DEFAULT 'none';\n"},
	{name: "a rule", held: "CREATE RULE log AS ON DELETE TO titles DO INSTEAD INSERT INTO erased VALUES ('row');\n"},
	{name: "a declared grant", declared: "CREATE ROLE {app};\nGRANT SELECT ON titles TO {app};\n"},
	{name: "a default that names a later object",
		held: "CREATE FUNCTION title_for(t title_copy) RETURNS text LANGUAGE sql AS $$ SELECT 'x'::text $$;\n" +
			"ALTER VIEW titles ALTER COLUMN title SET DEFAULT title_for(NULL::title_copy);\n",
		declared: "CREATE FUNCTION title_for(t title_copy) RETURNS text LANGUAGE sql AS $$ SELECT 'x'::text $$;\n"},
	{name: "a rule that names a later object", held: "CREATE RULE log AS ON DELETE TO titles DO INSTEAD INSERT INTO erased SELECT title FROM title_copy;\n"},
}

// giveSecuredViews gives the view to {low} after the materialized view exists,
// and fills that one again with the rights of {low}. The grant makes the server
// write out the access list of the view, which it leaves empty for an owner's
// default rights and spells out after the first grant and its revoke.
const giveSecuredViews = "GRANT SELECT ON titles TO {ro};\nALTER VIEW titles OWNER TO {low};\nREFRESH MATERIALIZED VIEW title_copy;\n"

// copiedTitles is the rows the materialized view holds.
func (t heldStateTarget) copiedTitles(c *qt.C) []string {
	c.Helper()
	return queryStrings(c, t.db, "SELECT title::text FROM title_copy ORDER BY id")
}

// TestSchemaApplyFillsAMaterializedViewWithTheOwnersRightsE2E widens a column
// under a view of a role that a row-level security policy holds back, and under
// a materialized view filled from it. The policy hides one row from that role.
// The rebuild creates both, and the materialized view must not hold the hidden
// row afterwards, whatever the plan writes on the view beside the CREATE. A
// migration up and down gives the same rows.
func TestSchemaApplyFillsAMaterializedViewWithTheOwnersRightsE2E(t *testing.T) {
	for _, test := range securedPartsOfAView {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := heldStateSchema("10") + securedNotes + securedViews + test.held + giveSecuredViews
			applied := newHeldStateTarget(c, fixture)
			migrated := newHeldStateTarget(c, fixture)
			before := migrated.state(c)
			c.Assert(applied.copiedTitles(c), qt.DeepEquals, []string{"open"})
			schema := func(target heldStateTarget) string {
				return target.names.Replace(heldStateSchema("20") + securedPolicy + securedViews + test.declared)
			}
			apply := []string{"schema", "apply", "--db-url", applied.url, "--auto-approve", "--schema-file", applied.schemaFile(c, schema(applied))}

			planned := applied.ptah(c, apply...)
			migrated.upAndDown(c, schema(migrated))

			c.Assert(applied.copiedTitles(c), qt.DeepEquals, []string{"open"}, qt.Commentf("%s", planned))
			c.Assert(applied.ptah(c, apply...), qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(migrated.copiedTitles(c), qt.DeepEquals, []string{"open"})
			c.Assert(migrated.state(c), qt.DeepEquals, before)
		})
	}
}

// TestMigrationsDownOfAnEnumValueKeepsWhoReadsAViewE2E adds a value to an enum
// and rolls the migration back. The value goes to a file of its own, whose
// rollback creates the type again, and with it the view of {low} that reads the
// column and the materialized view filled from that view. Both keep their owner
// and their grants, and the row that the policy hides from {low} stays out.
func TestMigrationsDownOfAnEnumValueKeepsWhoReadsAViewE2E(t *testing.T) {
	schema := func(values, column string) string {
		return heldStateSchema("10") + "CREATE TYPE mood AS ENUM (" + values + ");\nCREATE TABLE moods (id bigint PRIMARY KEY, m mood" + column + ");\n" +
			"ALTER TABLE moods ENABLE ROW LEVEL SECURITY;\nCREATE POLICY open_moods ON moods USING (id = 1);\n" +
			"CREATE VIEW seen AS SELECT id, m FROM moods;\nCREATE MATERIALIZED VIEW seen_copy AS SELECT id, m FROM seen;\n"
	}
	for _, test := range []struct{ name, column string }{
		{name: "the value alone"},
		{name: "beside a new column", column: ", extra int"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, schema("'a','b'", "")+`INSERT INTO moods VALUES (1, 'a'), (2, 'b');
GRANT SELECT ON moods TO {low};
GRANT USAGE, CREATE ON SCHEMA public TO {low};
GRANT SELECT ON seen, seen_copy TO {ro};
ALTER VIEW seen OWNER TO {low};
ALTER MATERIALIZED VIEW seen_copy OWNER TO {low};
REFRESH MATERIALIZED VIEW seen_copy;
`)
			const copied = "SELECT id::text FROM seen_copy ORDER BY id"
			before := target.state(c)
			c.Assert(queryStrings(c, target.db, copied), qt.DeepEquals, []string{"1"})

			target.upAndDown(c, target.names.Replace(schema("'a','b','c'", test.column)))

			c.Assert(queryStrings(c, target.db, copied), qt.DeepEquals, []string{"1"})
			c.Assert(target.state(c), qt.DeepEquals, before)
		})
	}
}

// TestSchemaApplyActsAsAnOwnerItDoesNotInheritE2E widens a column, and rolls it
// back, as a member of the owner that does not hold the owner's rights. A
// privilege of the applying role itself, a rule and a default that name an
// object the rebuild creates later, and a grant the plan adds can only follow
// the change of owner, so the plan writes them as the owner. The rows of the
// materialized view and every access list read the same before and after.
func TestSchemaApplyActsAsAnOwnerItDoesNotInheritE2E(t *testing.T) {
	c := qt.New(t)
	const routines = "CREATE FUNCTION title_of(t titles) RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT 'x'::text $$;\n" +
		"CREATE FUNCTION title_for(t title_copy) RETURNS text LANGUAGE sql AS $$ SELECT 'x'::text $$;\n"
	target, address := restrictedApplier(c, securedNotes+"GRANT {low} TO {applier} WITH INHERIT FALSE, SET TRUE;\n"+securedViews+routines+
		`ALTER VIEW titles ALTER COLUMN title SET DEFAULT title_for(NULL::title_copy);
CREATE RULE log AS ON DELETE TO titles DO INSTEAD INSERT INTO erased SELECT title FROM title_copy;
REVOKE EXECUTE ON FUNCTION title_of(titles) FROM PUBLIC;
ALTER FUNCTION title_of(titles) OWNER TO {low};
ALTER FUNCTION title_for(title_copy) OWNER TO {applier};
`+giveSecuredViews+`ALTER MATERIALIZED VIEW title_copy OWNER TO {applier};
SET ROLE {low};
GRANT SELECT ON titles TO {applier};
GRANT EXECUTE ON FUNCTION title_of(titles) TO {applier};
RESET ROLE;
`)
	before := target.state(c)
	target.url = address
	declared := target.names.Replace(heldStateSchema("20") + securedPolicy + securedViews + routines + "CREATE ROLE {app};\nGRANT SELECT ON titles TO {app};\n")

	down := target.upAndDown(c, declared)

	c.Assert(down, qt.Contains, target.names.Replace(`SET ROLE "{low}";`))
	c.Assert(target.state(c), qt.DeepEquals, before)
	c.Assert(target.copiedTitles(c), qt.DeepEquals, []string{"open"})
}
