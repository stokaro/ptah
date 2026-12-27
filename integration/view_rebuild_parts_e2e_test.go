//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// partsState is the state of the public schema with the type of each column, so
// a refused plan that changed one is seen.
func partsState(c *qt.C, target heldStateTarget) []string {
	c.Helper()
	return append(target.state(c), queryStrings(c, target.db, `SELECT a.attrelid::regclass || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'v', 'm') AND a.attnum > 0 AND NOT a.attisdropped ORDER BY 1`)...)
}

// TestSchemaApplyRebuildWaitsForWhatAPartNamesE2E widens a column under views
// that name each other's objects outside their queries: a rule on one writes
// into another, whichever is created first, and a column default calls a
// routine that takes the rows of a third view. PostgreSQL resolves the names as
// the rule and the default are created, so both wait until every object is
// back, and a DELETE through the view then reaches the other one.
func TestSchemaApplyRebuildWaitsForWhatAPartNamesE2E(t *testing.T) {
	c := qt.New(t)
	const views = `CREATE VIEW middle AS SELECT id, title FROM notes;
CREATE VIEW first AS SELECT id, title FROM notes;
CREATE VIEW last AS SELECT id, title FROM notes;
CREATE FUNCTION title_for(m middle) RETURNS text LANGUAGE sql AS $$ SELECT 'x'::text $$;
`
	const held = `CREATE RULE to_first AS ON INSERT TO middle DO INSTEAD INSERT INTO first VALUES (new.id, new.title);
CREATE RULE to_last AS ON UPDATE TO middle DO INSTEAD UPDATE last SET title = new.title WHERE id = old.id;
ALTER VIEW first ALTER COLUMN title SET DEFAULT title_for(NULL::middle);
`
	target := newHeldStateTarget(c, heldStateSchema("10")+views+held+"INSERT INTO notes VALUES (1, 'a', 1);\n")
	before := target.state(c)
	apply := []string{"schema", "apply", "--db-url", target.url, "--auto-approve", "--schema-file", target.schemaFile(c, heldStateSchema("20")+views)}

	planned := target.ptah(c, apply...)
	_, err := target.db.ExecContext(c.Context(), "UPDATE middle SET title = 'a longer title' WHERE id = 1")

	c.Assert(target.state(c), qt.DeepEquals, before, qt.Commentf("%s", planned))
	c.Assert(err, qt.IsNil)
	c.Assert(queryStrings(c, target.db, "SELECT title FROM notes"), qt.DeepEquals, []string{"a longer title"})
	c.Assert(target.ptah(c, apply...), qt.Contains, "Schema is synced, no changes to be made.")
}

// TestSchemaApplyRefusesAPartItCouldNotPutBackE2E changes a schema under a part
// of a view that no schema file declares and the new definition has no place
// for. The apply is refused with the name of the part, and nothing in the
// database has changed: written back, the server would refuse the statement
// after the ones before it ran, and left out, the part would be gone.
func TestSchemaApplyRefusesAPartItCouldNotPutBackE2E(t *testing.T) {
	const (
		notes  = "CREATE TABLE notes (id bigint PRIMARY KEY, title varchar(10), n integer);\n"
		erased = "CREATE TABLE erased (what text);\n"
		titles = "CREATE VIEW titles AS SELECT id, title, n FROM notes;\n"
		counts = "CREATE MATERIALIZED VIEW counts AS SELECT id, title, n FROM notes;\n"
	)
	for _, test := range []struct{ name, live, held, schema, want string }{
		{
			name: "a default of another type", live: notes + titles, held: "ALTER VIEW titles ALTER COLUMN title SET DEFAULT '5'",
			schema: "CREATE TABLE notes (id bigint PRIMARY KEY, title integer, n integer);\n" + titles,
			want:   "the default '5'::character varying of the column is no value of that type",
		},
		{
			name: "a rule on a column the view loses", live: notes + erased + titles,
			held:   "CREATE RULE log AS ON INSERT TO titles DO INSTEAD INSERT INTO erased VALUES (new.n)",
			schema: notes + erased + "CREATE VIEW titles AS SELECT id, title FROM notes;\n",
			want:   "without column n, and rule log, which the plan is to keep, names that column",
		},
		{
			name: "a rule that writes to a removed table", live: notes + erased + titles,
			held:   "CREATE RULE log AS ON INSERT TO titles DO INSTEAD INSERT INTO erased VALUES ('row')",
			schema: "CREATE TABLE notes (id bigint PRIMARY KEY, title varchar(20), n integer);\n" + titles,
			want:   "removes public.erased, which rule log on the view names",
		},
		{
			name: "an index on an expression", live: notes + counts, held: "CREATE INDEX next ON counts ((n + 1))",
			schema: notes + "CREATE MATERIALIZED VIEW counts AS SELECT id, title FROM notes;\n",
			want:   "without column n, and index next, which the plan is to keep, names that column",
		},
		{
			name: "a condition of an index", live: notes + counts, held: "CREATE INDEX positive ON counts (id) WHERE n > 0",
			schema: notes + "CREATE MATERIALIZED VIEW counts AS SELECT id, title FROM notes;\n",
			want:   "without column n, and index positive, which the plan is to keep, names that column",
		},
		{
			name: "statistics on an expression", live: notes + counts, held: "CREATE STATISTICS spread ON (n + 1), id FROM counts",
			schema: notes + "CREATE MATERIALIZED VIEW counts AS SELECT id, title FROM notes;\n",
			want:   "without column n, and statistics spread, which the plan is to keep, names that column",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, test.live+test.held+";\n")
			config := filepath.Join(target.dir, "ptah.yaml")
			c.Assert(os.WriteFile(config, []byte("diff:\n  skip: [drop_index]\n"), 0o600), qt.IsNil)
			before := partsState(c, target)

			refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: target.dir}, "schema", "apply", "--config", config, "--db-url", target.url,
				"--auto-approve", "--schema-file", target.schemaFile(c, test.schema))

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(partsState(c, target), qt.DeepEquals, before)
		})
	}
}

// restrictedApplier is a target whose public schema belongs to a login role
// that is no superuser, and the address of that role. {applier} in fixture is
// the role, and {low} is a role that owns objects beside it.
func restrictedApplier(c *qt.C, fixture string) (target heldStateTarget, address string) {
	c.Helper()
	applier := newViewOwnerApplier(c, viewOwnerEngine{engine: dbtarget.PostgreSQL})
	target = newHeldStateTarget(c, applier.expand("ALTER SCHEMA public OWNER TO {applier};\n"+heldStateSchema("10")+
		"ALTER TABLE notes OWNER TO {applier};\nALTER TABLE erased OWNER TO {applier};\n"+fixture))
	return target, applier.url(c, viewOwnerTarget{url: target.url})
}

const restrictedViews = `CREATE VIEW titles AS SELECT id, title FROM notes;
CREATE FUNCTION title_of(t titles) RETURNS text LANGUAGE sql SECURITY %s AS $$ SELECT 'x'::text $$;
`

// TestSchemaApplyAsARoleThatDoesNotInheritE2E applies a column change, and
// rolls it back, as a role that may SET ROLE to the owner of a view and a
// routine and does not inherit its rights. Each statement on the objects needs
// the owner's rights, so the change of owner has to come last. The access lists
// read the same before and after, the grantor in them included.
func TestSchemaApplyAsARoleThatDoesNotInheritE2E(t *testing.T) {
	c := qt.New(t)
	views := strings.ReplaceAll(restrictedViews, "%s", "DEFINER")
	target, address := restrictedApplier(c, `GRANT USAGE, CREATE ON SCHEMA public TO {low};
GRANT SELECT ON notes TO {low};
GRANT {low} TO {applier} WITH INHERIT FALSE, SET TRUE;
ALTER DEFAULT PRIVILEGES FOR ROLE {applier} GRANT SELECT ON TABLES TO {ro};
`+views+`COMMENT ON COLUMN titles.title IS 'the title';
ALTER VIEW titles ALTER COLUMN title SET DEFAULT 'none';
ALTER VIEW titles OWNER TO {low};
ALTER FUNCTION title_of(titles) OWNER TO {low};
SET ROLE {low};
GRANT SELECT ON titles TO {app} WITH GRANT OPTION;
GRANT UPDATE (title) ON titles TO {app};
REVOKE EXECUTE ON FUNCTION title_of(titles) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION title_of(titles) TO {app};
RESET ROLE;
`)
	before := target.state(c)
	target.url = address

	target.upAndDown(c, heldStateSchema("20")+views)

	c.Assert(target.state(c), qt.DeepEquals, before)
}

// TestSchemaApplyWithARoutineItMayNotGiveBackE2E changes a column under a
// routine that belongs to a role the applying one may not name. A routine that
// runs with its caller's rights gives nobody more under another owner, so the
// change goes on and the plan says what it leaves out. The body of a SECURITY
// DEFINER routine would run with other rights, so that plan is refused, with
// the database as it was.
func TestSchemaApplyWithARoutineItMayNotGiveBackE2E(t *testing.T) {
	const noMember = "GRANT USAGE, CREATE ON SCHEMA public TO {low};\n"
	const noCreate = "GRANT {low} TO {applier};\n"
	for _, test := range []struct{ name, security, grants, want string }{
		{name: "a role it may not become", security: "DEFINER", grants: noMember, want: "the server requires the SET privilege on the new owner"},
		{name: "a role without CREATE on the schema", security: "DEFINER", grants: noCreate, want: "holds no CREATE privilege on schema \"public\""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			views := strings.ReplaceAll(restrictedViews, "%s", test.security)
			target, address := restrictedApplier(c, test.grants+views+"ALTER VIEW titles OWNER TO {applier};\nALTER FUNCTION title_of(titles) OWNER TO {low};\n")
			before := partsState(c, target)

			refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: target.dir}, "schema", "apply", "--db-url", address, "--auto-approve",
				"--schema-file", target.schemaFile(c, heldStateSchema("20")+views))

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(partsState(c, target), qt.DeepEquals, before)
		})
	}
	for _, test := range []struct{ name, grants string }{{name: "INVOKER, a role it may not become", grants: noMember}, {name: "INVOKER, a role without CREATE on the schema", grants: noCreate}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			views := strings.ReplaceAll(restrictedViews, "%s", "INVOKER")
			target, address := restrictedApplier(c, test.grants+views+"ALTER VIEW titles OWNER TO {applier};\nALTER FUNCTION title_of(titles) OWNER TO {low};\n")
			apply := []string{"schema", "apply", "--db-url", address, "--auto-approve", "--schema-file", target.schemaFile(c, heldStateSchema("20")+views)}

			planned := target.ptah(c, apply...)

			c.Assert(planned, qt.Contains, "-- WARNING: function public.title_of belongs to role")
			c.Assert(target.ptah(c, apply...), qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
