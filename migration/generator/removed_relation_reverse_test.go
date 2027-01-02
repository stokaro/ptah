package generator_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// rollbackStatements is the statements of the rollback of the change from
// current to desired on PostgreSQL.
func rollbackStatements(c *qt.C, desired *schemamodel.Database, current *catalog.Database) []string {
	c.Helper()
	runtime := builtintest.Runtime()
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, runtime))
	plan := must.Must(generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.Postgres,
	}))
	return sqlutil.SplitStatementsWithComments(must.Must(builtin.RenderSQLWithCapabilities(platform.Postgres, capability.ForDialect(platform.Postgres), plan.Reverse.Nodes...)))
}

// givenBack is statement, which gives an object back to role, with the comment
// a rollback puts in front of it: the file does not know which role will run
// it.
func givenBack(object, role, statement string) string {
	return fmt.Sprintf("-- The %s belonged to role %[2]q. The role that runs this statement needs the right to SET ROLE to %[2]q, and %[2]q needs CREATE on the schema\n%[3]s",
		object, role, statement)
}

// statementsWith is the statements that hold any of words, in order.
func statementsWith(statements []string, words ...string) []string {
	var found []string
	for _, statement := range statements {
		for _, word := range words {
			if strings.Contains(statement, word) {
				found = append(found, statement)
				break
			}
		}
	}
	return found
}

// removedRelations is a database that holds a view, a materialized view, a
// sequence and a table with a serial column, each with a privilege of app,
// which no schema declares.
func removedRelations(roles ...catalog.Role) *catalog.Database {
	_, _, table := matViewOrderTable()
	return &catalog.Database{
		Tables: []catalog.Table{table, {Name: "gone", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{{
			Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsAutoIncrement: true, OwnedSequence: "gone_id_seq",
			ColumnDefault: new("nextval('gone_id_seq'::regclass)"), OrdinalPosition: 1,
		}}}},
		Views:     []catalog.View{{Name: "v", Schema: "public", Body: "SELECT id FROM t"}},
		MatViews:  []catalog.MaterializedView{{Name: "mv", Schema: "public", Body: "SELECT id FROM t"}},
		Sequences: []catalog.Sequence{{Name: "sq", Schema: "public"}},
		Roles:     roles,
		Grants: []catalog.Grant{
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "v", WithOption: true, GrantedBy: "ptah"},
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "mv", GrantedBy: "ptah"},
			{Role: "app", Privilege: "USAGE", ObjectType: "SEQUENCE", Schema: "public", ObjectName: "sq", GrantedBy: "ptah"},
			{Role: "app", Privilege: "USAGE", ObjectType: "SEQUENCE", Schema: "public", ObjectName: "gone_id_seq", GrantedBy: "ptah"},
			{Role: "ptah", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "v", GrantedBy: "ptah"},
		},
	}
}

// TestPlanBidirectionalSchemaDiff_GrantsBackWhatARemovedRelationHeld removes a
// view, a materialized view, a sequence and a table whose serial column owns
// one, and rolls back. Dropping each took the privileges on it, so the rollback
// grants them again, each once and with its grant option, whether or not the
// schema declares the role. The owner's own privileges need no grant.
func TestPlanBidirectionalSchemaDiff_GrantsBackWhatARemovedRelationHeld(t *testing.T) {
	want := []string{
		`GRANT SELECT ON TABLE "public"."v" TO "app" WITH GRANT OPTION`,
		`GRANT SELECT ON TABLE "public"."mv" TO "app"`,
		`GRANT USAGE ON SEQUENCE "public"."sq" TO "app"`,
		`GRANT USAGE ON SEQUENCE "public"."gone_id_seq" TO "app"`,
	}
	for _, test := range []struct {
		name    string
		current *catalog.Database
		roles   []schemamodel.Role
	}{
		{name: "a role the schema does not declare", current: removedRelations()},
		{name: "a role the schema declares", current: removedRelations(catalog.Role{Name: "app", Inherit: true}),
			roles: []schemamodel.Role{{Name: "app", Inherit: true}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tables, fields, _ := matViewOrderTable()

			down := rollbackStatements(c, &schemamodel.Database{Tables: tables, Fields: fields, Roles: test.roles}, test.current)

			c.Assert(statementsWith(down, "GRANT "), qt.ContentEquals, want, qt.Commentf("%q", down))
		})
	}
}

// TestPlanBidirectionalSchemaDiff_ReturnsARemovedViewWhole removes a view and a
// materialized view and rolls back. The rollback creates each as the database
// held it: owned by the role that owned it, with its column defaults and
// comments and the rule and the index that existed on it, and without the
// access default privileges give a new view. A selector left the index out of
// the comparison, so only the read knows of it. The view goes back to its owner
// before the rollback creates the materialized view, which could read it with
// the rights of whoever owns it by then. The grants are a step of their own, so
// they run as the owner where the role that rolls back does not hold its rights,
// and the one to that role comes before the materialized view, which the role
// could not fill without it.
func TestPlanBidirectionalSchemaDiff_ReturnsARemovedViewWhole(t *testing.T) {
	c := qt.New(t)
	tables, fields, table := matViewOrderTable()
	current := &catalog.Database{
		Tables:   []catalog.Table{table},
		Views:    []catalog.View{{Name: "v", Schema: "public", Body: "SELECT id FROM t"}},
		MatViews: []catalog.MaterializedView{{Name: "mv", Schema: "public", Body: "SELECT id FROM t"}},
		ObjectOwners: []catalog.ObjectOwner{
			{Kind: "view", Schema: "public", Name: "v", Owner: "app"},
			{Kind: "materialized view", Schema: "public", Name: "mv", Owner: "migrator"},
		},
		Grants: []catalog.Grant{
			{Role: "migrator", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "v", GrantedBy: "app"},
			{Role: "reader", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "v", GrantedBy: "app"},
		},
		ConnectedRole: "migrator",
		ViewParts: []catalog.ViewParts{
			{Schema: "public", Name: "v", Columns: []catalog.ViewColumn{{Name: "id", Default: "7", Comment: "key"}}, Attached: []catalog.ViewAttachment{
				{Kind: catalog.ViewRule, Name: "keep", Statement: "CREATE RULE keep AS ON DELETE TO public.v DO INSTEAD NOTHING"},
			}},
			{Schema: "public", Name: "mv", Materialized: true, Attached: []catalog.ViewAttachment{
				{Kind: catalog.ViewIndex, Schema: "public", Name: "mv_id", Columns: []string{"id"}, Statement: "CREATE INDEX mv_id ON public.mv USING btree (id)"},
			}},
		},
		CreationPrivileges: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"}},
		RolesNotInherited:  []string{"app"},
	}

	down := rollbackStatements(c, &schemamodel.Database{Tables: tables, Fields: fields}, current)

	c.Assert(statementsWith(down, `"v"`, `"mv"`, "public.mv", "keep", "ROLE"), qt.DeepEquals, []string{
		"CREATE VIEW \"public\".\"v\" AS\nSELECT id FROM t",
		`COMMENT ON COLUMN "public"."v"."id" IS 'key'`,
		`ALTER VIEW "public"."v" ALTER COLUMN "id" SET DEFAULT 7`,
		"CREATE RULE keep AS ON DELETE TO public.v DO INSTEAD NOTHING",
		`REVOKE SELECT ON TABLE "public"."v" FROM "ro"`,
		givenBack("view public.v", "app", `ALTER VIEW "public"."v" OWNER TO "app"`),
		`SET ROLE "app"`,
		`GRANT SELECT ON TABLE "public"."v" TO "migrator"`,
		"RESET ROLE",
		"CREATE MATERIALIZED VIEW \"public\".\"mv\" AS\nSELECT id FROM t",
		"CREATE INDEX mv_id ON public.mv USING btree (id)",
		`REVOKE SELECT ON TABLE "public"."mv" FROM "ro"`,
		`SET ROLE "app"`,
		`GRANT SELECT ON TABLE "public"."v" TO "reader"`,
		"RESET ROLE",
	})
}

// TestPlanBidirectionalSchemaDiff_ReturnsARemovedRoutineToItsOwner removes a
// SECURITY DEFINER routine and rolls back. The rollback gives it back to the
// role that owned it, whose rights its body ran with, and leaves who may
// execute it as it was, also where a selector left its grants out. Default
// privileges let ro execute every new routine, and PUBLIC none.
func TestPlanBidirectionalSchemaDiff_ReturnsARemovedRoutineToItsOwner(t *testing.T) {
	grant := func(role string, implicit bool) []catalog.Grant {
		return []catalog.Grant{{Role: role, Privilege: "EXECUTE", ObjectType: "FUNCTION", Schema: "public", ObjectName: "f", Arguments: "a integer", Implicit: implicit}}
	}
	const (
		toPublic  = `GRANT EXECUTE ON FUNCTION "public"."f"(a integer) TO PUBLIC`
		toApp     = `GRANT EXECUTE ON FUNCTION "public"."f"(a integer) TO "app"`
		notRO     = `REVOKE EXECUTE ON FUNCTION "public"."f"(a integer) FROM "ro"`
		notPublic = `REVOKE EXECUTE ON FUNCTION "public"."f"(a integer) FROM PUBLIC`
	)
	owner := givenBack("function public.f", "low", `ALTER FUNCTION "public"."f"(a integer) OWNER TO "low"`)
	for _, test := range []struct {
		name            string
		grants, leftOut []catalog.Grant
		want            []string
	}{
		{name: "one PUBLIC may execute", grants: grant("PUBLIC", true), want: []string{toPublic, notRO, owner}},
		{name: "one only app may execute", grants: grant("app", false), want: []string{notRO, owner, notPublic, toApp}},
		{name: "one whose grants a selector left out", leftOut: grant("app", false), want: []string{notRO, owner, notPublic, toApp}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tables, fields, table := matViewOrderTable()
			current := &catalog.Database{
				Tables: []catalog.Table{table},
				Functions: []catalog.Function{{Name: "f", Schema: "public", Parameters: "a integer", IdentityArguments: new("a integer"),
					Returns: "integer", Language: "sql", Security: "DEFINER", Volatility: "VOLATILE", Body: "SELECT 1", Owner: "low"}},
				Grants:        test.grants,
				OutOfScope:    catalog.TableParts{Grants: test.leftOut},
				ConnectedRole: "migrator",
				CreationPrivileges: []catalog.CreationPrivilege{
					{ObjectType: "FUNCTION", Role: "PUBLIC", Privilege: "EXECUTE", Withheld: true},
					{ObjectType: "FUNCTION", Role: "ro", Privilege: "EXECUTE"},
				},
			}

			down := rollbackStatements(c, &schemamodel.Database{Tables: tables, Fields: fields}, current)

			c.Assert(statementsWith(down, "OWNER TO", "EXECUTE ON"), qt.DeepEquals, test.want)
		})
	}
}

// TestPlanBidirectionalSchemaDiff_ReturnsARetypedRoutineToItsOwner changes the
// type of a routine's argument and rolls back. Each direction drops the
// overload and creates the other one, and the read names the owner of the
// first one only, so the rollback looks the owner up under the arguments the
// forward change gave the routine.
func TestPlanBidirectionalSchemaDiff_ReturnsARetypedRoutineToItsOwner(t *testing.T) {
	c := qt.New(t)
	tables, fields, table := matViewOrderTable()
	current := &catalog.Database{
		Tables: []catalog.Table{table},
		Functions: []catalog.Function{{Name: "f", Schema: "public", Parameters: "a integer", IdentityArguments: new("a integer"),
			Returns: "integer", Language: "sql", Security: "INVOKER", Volatility: "VOLATILE", Body: "SELECT 1", Owner: "low"}},
		ConnectedRole: "migrator",
	}
	desired := &schemamodel.Database{Tables: tables, Fields: fields, Functions: []schemamodel.Function{{
		Name: "f", Parameters: "a bigint", Returns: "integer", Language: "sql", Security: "INVOKER", Volatility: "VOLATILE", Body: "SELECT 1"}}}

	down := rollbackStatements(c, desired, current)

	c.Assert(statementsWith(down, `DROP FUNCTION "f"(a bigint)`), qt.HasLen, 1, qt.Commentf("%q", down))
	c.Assert(statementsWith(down, "OWNER TO"), qt.DeepEquals, []string{`ALTER FUNCTION "f"(a integer) OWNER TO "low"`})
}

// TestPlanBidirectionalSchemaDiff_KeepsAccessToARestoredTableRevoked removes a
// table with a serial column and a sequence, and rolls back. Default privileges
// let ro read every new table and use every new sequence, and the access to
// these was revoked, so the rollback revokes it again. The access app held and
// the one of the table's owner are left alone.
func TestPlanBidirectionalSchemaDiff_KeepsAccessToARestoredTableRevoked(t *testing.T) {
	c := qt.New(t)
	tables, fields, _ := matViewOrderTable()
	current := removedRelations()
	current.Views, current.MatViews = nil, nil
	current.Grants = append(current.Grants, catalog.Grant{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "gone", GrantedBy: "low"})
	current.ObjectOwners = []catalog.ObjectOwner{{Kind: "table", Schema: "public", Name: "gone", Owner: "low"}}
	current.ConnectedRole = "migrator"
	current.CreationPrivileges = []catalog.CreationPrivilege{
		{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"}, {Schema: "public", ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"},
		{ObjectType: "TABLE", Role: "app", Privilege: "SELECT"}, {ObjectType: "TABLE", Role: "low", Privilege: "SELECT"},
		{ObjectType: "TABLE", Role: "migrator", Privilege: "SELECT"}, {Schema: "other", ObjectType: "TABLE", Role: "ro", Privilege: "INSERT"},
		{ObjectType: "SEQUENCE", Role: "ro", Privilege: "USAGE"},
	}

	down := rollbackStatements(c, &schemamodel.Database{Tables: tables, Fields: fields}, current)

	c.Assert(statementsWith(down, "REVOKE"), qt.ContentEquals, []string{
		`REVOKE SELECT ON TABLE "public"."gone" FROM "ro"`,
		`REVOKE USAGE ON SEQUENCE "public"."sq" FROM "ro"`,
		`REVOKE USAGE ON SEQUENCE "public"."gone_id_seq" FROM "ro"`,
	})
}
