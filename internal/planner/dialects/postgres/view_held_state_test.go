package postgres_test

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// heldFacts is what the read reports beside the objects of a rebuildState.
type heldFacts struct {
	parts   []catalog.ViewParts
	created []catalog.CreationPrivilege
	// routineOwners is the owner of each routine, by its name and its argument
	// list as the database reports it.
	routineOwners map[string]string
	// ownersWithheld says that the server would refuse to give a routine back.
	ownersWithheld bool
	// leftOut is the grants a selector took out of the description.
	leftOut []catalog.Grant
	// notInherited is the roles the connection belongs to without their rights.
	notInherited []string
}

// planHeld plans the change from live, with the facts held beside it, to
// declared in the exact statement style.
func planHeld(c *qt.C, live rebuildState, held heldFacts, declared rebuildState) ([]string, error) {
	c.Helper()
	database := liveRebuild(live)
	database.ViewParts, database.CreationPrivileges = held.parts, held.created
	database.OutOfScope.Grants, database.RolesNotInherited = held.leftOut, held.notInherited
	for i := range database.Functions {
		function := &database.Functions[i]
		function.Owner = held.routineOwners[function.Name+"("+*function.IdentityArguments+")"]
		function.OwnerWithheld = held.ownersWithheld
	}
	semantics := identifier.ForDialect("postgres")
	semantics.SearchPath = []string{"public"}
	runtime := must.Must(builtin.New())
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), declaredRebuild(declared), database,
		catalog.ServerInfo{Dialect: "postgres", Schema: "public", IdentifierSemantics: semantics}, nil, runtime))
	return planner.GenerateSchemaDiffSQLStatementsWithOptions(context.Background(), runtime, diff, "postgres",
		planext.Options{Capabilities: capability.ForDialect("postgres"), Statements: planext.StatementStyleExact})
}

var (
	// itemTwins is a view like itemSkus, which the rebuild creates after it.
	itemTwins = rebuildObject{name: "item_twins", body: "SELECT id, sku FROM items"}
	// skuCodes passes the column on from itemSkus under another name.
	skuCodes = rebuildObject{name: "sku_codes", body: "SELECT sku AS code FROM item_skus"}
	// skuState holds a view over the column whose type changes.
	skuState = rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}}
	widened  = rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}}
	// skuCountsState holds a materialized view over that view.
	skuCountsState  = rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, skuCounts}}
	skuCountsWidens = rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus, skuCounts}}

	skuCountsIndex = catalog.ViewAttachment{Kind: catalog.ViewIndex, Schema: "public", Name: "sku_counts_n", Columns: []string{"n"},
		Statement: "CREATE INDEX sku_counts_n ON public.sku_counts USING btree (n)", Comment: "by count"}
	itemSkusTrigger = catalog.ViewAttachment{Kind: catalog.ViewTrigger, Schema: "public", Name: "item_skus_ins",
		Statement: "CREATE TRIGGER item_skus_ins INSTEAD OF INSERT ON public.item_skus FOR EACH ROW EXECUTE FUNCTION ins()"}
	itemSkusRule = catalog.ViewAttachment{Kind: catalog.ViewRule, Schema: "public", Name: "keep_rows",
		Statement: "CREATE RULE keep_rows AS\n    ON DELETE TO public.item_skus DO INSTEAD NOTHING;", Comment: "it's kept"}
	skuCountsStatistics = catalog.ViewAttachment{Kind: catalog.ViewStatistics, Schema: "stats", Name: "sku_n", Columns: []string{"sku", "n"},
		Statement: "CREATE STATISTICS stats.sku_n ON sku, n FROM sku_counts", Comment: "pair"}
)

const (
	dropItemSkus    = `DROP VIEW "item_skus"`
	dropSkuCounts   = `DROP MATERIALIZED VIEW "sku_counts"`
	starSkus        = "SELECT * FROM items"
	createSkuCounts = "CREATE MATERIALIZED VIEW \"sku_counts\" AS\nSELECT sku, count(*) AS n FROM item_skus GROUP BY sku"
)

func itemSkusParts(columns []catalog.ViewColumn, attached ...catalog.ViewAttachment) []catalog.ViewParts {
	return []catalog.ViewParts{{Schema: "public", Name: "item_skus", Columns: columns, Attached: attached}}
}

func skuCountsParts(columns []catalog.ViewColumn, attached ...catalog.ViewAttachment) []catalog.ViewParts {
	return []catalog.ViewParts{{Schema: "public", Name: "sku_counts", Materialized: true, Columns: columns, Attached: attached}}
}

// whereItemSkusHas is the block that runs statement only where the view
// item_skus has column, in the dollar quotes tag.
func whereItemSkusHas(column, tag, statement string) string {
	return "DO " + tag + "\nBEGIN\n" +
		"  IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '\"item_skus\"'::regclass\n" +
		"      AND attname = '" + column + "' AND attnum > 0 AND NOT attisdropped) THEN\n" +
		"    " + statement + "\n  END IF;\nEND\n" + tag
}

// TestViewRebuild_PutsBackWhatOnlyTheReadHolds_HappyPath pins what a rebuild
// writes after a CREATE for what no declaration states: the defaults and
// comments of a view's columns, and each index, trigger, rule and statistics
// object that the declaration does not hold and the plan does not name. A
// selector or the skip policy keeps an undeclared index or trigger, so the
// comparison does not list it, and only the read knows of it.
//
// A part the plan does name is left to its own step: an index the plan
// removes is not created first, and a declared one is created once, from the
// declaration. A column the new definition no longer has takes its comment and
// the statistics on it along. Where the definition does not say which columns
// it has, as a star does not, it keeps the ones it had.
func TestViewRebuild_PutsBackWhatOnlyTheReadHolds_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name           string
		live, declared rebuildState
		held           heldFacts
		want           []string
	}{
		{
			name: "column defaults and comments of a view", live: skuState, declared: widened,
			held: heldFacts{parts: itemSkusParts([]catalog.ViewColumn{{Name: "id", Comment: "the item's id"}, {Name: "sku", Default: "'none'::text", Comment: "code"}})},
			want: []string{
				dropItemSkus, widenSKU, createItemSkus,
				`COMMENT ON COLUMN "item_skus"."id" IS 'the item''s id'`,
				`COMMENT ON COLUMN "item_skus"."sku" IS 'code'`,
				`ALTER VIEW "item_skus" ALTER COLUMN "sku" SET DEFAULT 'none'::text`,
			},
		},
		{
			name: "a trigger and a rule no declaration holds", live: skuState, declared: widened,
			held: heldFacts{parts: itemSkusParts(nil, itemSkusTrigger, itemSkusRule)},
			want: []string{
				dropItemSkus, widenSKU, createItemSkus,
				"CREATE TRIGGER item_skus_ins INSTEAD OF INSERT ON public.item_skus FOR EACH ROW EXECUTE FUNCTION ins()",
				"CREATE RULE keep_rows AS\n    ON DELETE TO public.item_skus DO INSTEAD NOTHING",
				`COMMENT ON RULE "keep_rows" ON "item_skus" IS 'it''s kept'`,
			},
		},
		{
			name: "an index and statistics no declaration holds", live: skuCountsState, declared: skuCountsWidens,
			held: heldFacts{parts: skuCountsParts([]catalog.ViewColumn{{Name: "n", Comment: "rows"}}, skuCountsIndex, skuCountsStatistics)},
			want: []string{
				dropSkuCounts, dropItemSkus, widenSKU, createItemSkus, createSkuCounts,
				`COMMENT ON COLUMN "sku_counts"."n" IS 'rows'`,
				"CREATE INDEX sku_counts_n ON public.sku_counts USING btree (n)",
				`COMMENT ON INDEX "public"."sku_counts_n" IS 'by count'`,
				"CREATE STATISTICS stats.sku_n ON sku, n FROM sku_counts",
				`COMMENT ON STATISTICS "stats"."sku_n" IS 'pair'`,
			},
		},
		{
			name: "an index the plan removes",
			live: rebuildState{skuType: liveSKU, objects: skuCountsState.objects,
				indexes: []rebuildIndex{{name: "sku_counts_n", relation: "sku_counts", column: "n"}}},
			declared: skuCountsWidens,
			held:     heldFacts{parts: skuCountsParts(nil, skuCountsIndex)},
			want:     []string{dropSkuCounts, dropItemSkus, widenSKU, createItemSkus, createSkuCounts, `DROP INDEX IF EXISTS "public"."sku_counts_n"`},
		},
		{
			name: "an index the plan removes with its column",
			live: rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, skuCounts},
				indexes: []rebuildIndex{{name: "sku_counts_n", relation: "sku_counts", column: "n"}}},
			declared: rebuildState{skuType: declaredSKU, objects: []rebuildObject{itemSkus, {name: "sku_counts", body: "SELECT sku FROM item_skus", materialized: true}}},
			held:     heldFacts{parts: skuCountsParts(nil, skuCountsIndex)},
			want: []string{dropSkuCounts, "CREATE MATERIALIZED VIEW \"sku_counts\" AS\nSELECT sku FROM item_skus",
				`DROP INDEX IF EXISTS "public"."sku_counts_n"`},
		},
		{
			name: "a trigger the plan removes",
			live: rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus},
				triggers: []rebuildTrigger{{name: "item_skus_ins", view: "item_skus", function: "ins"}}},
			declared: widened,
			held:     heldFacts{parts: itemSkusParts(nil, itemSkusTrigger)},
			want:     []string{dropItemSkus, widenSKU, createItemSkus, `DROP TRIGGER IF EXISTS "item_skus_ins" ON "item_skus"`},
		},
		{
			name: "a trigger the declaration holds",
			live: rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus},
				triggers: []rebuildTrigger{{name: "item_skus_ins", view: "item_skus", function: "ins"}}},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus},
				triggers: []rebuildTrigger{{name: "item_skus_ins", view: "item_skus", function: "ins"}}},
			held: heldFacts{parts: itemSkusParts(nil, itemSkusTrigger)},
			want: []string{dropItemSkus, widenSKU, createItemSkus,
				`CREATE TRIGGER "item_skus_ins" INSTEAD OF INSERT ON "item_skus" FOR EACH ROW EXECUTE FUNCTION "ins"()`},
		},
		{
			name: "an index the declaration holds",
			live: rebuildState{skuType: liveSKU, objects: skuCountsState.objects,
				indexes: []rebuildIndex{{name: "sku_counts_n", relation: "sku_counts", column: "n"}}},
			declared: rebuildState{skuType: widenedSKU, objects: skuCountsState.objects,
				indexes: []rebuildIndex{{name: "sku_counts_n", relation: "sku_counts", column: "n"}}},
			held: heldFacts{parts: skuCountsParts(nil, skuCountsIndex)},
			want: []string{dropSkuCounts, dropItemSkus, widenSKU, createItemSkus, createSkuCounts, `CREATE INDEX "sku_counts_n" ON "sku_counts" ("n")`},
		},
		{
			name: "a column the new definition leaves out",
			live: rebuildState{skuType: liveSKU, objects: []rebuildObject{{name: "sku_counts", body: "SELECT sku, id FROM items", materialized: true}},
				grants: []rebuildGrant{
					{role: "ro", privilege: "SELECT", objectType: "TABLE", object: "sku_counts", column: "sku"},
					{role: "ro", privilege: "SELECT", objectType: "TABLE", object: "sku_counts", column: "id"},
				}},
			declared: rebuildState{skuType: declaredSKU,
				objects: []rebuildObject{{name: "sku_counts", body: "SELECT id FROM items", materialized: true}}},
			held: heldFacts{parts: skuCountsParts([]catalog.ViewColumn{{Name: "sku", Comment: "code"}, {Name: "id", Comment: "key"}})},
			want: []string{
				dropSkuCounts, "CREATE MATERIALIZED VIEW \"sku_counts\" AS\nSELECT id FROM items",
				`COMMENT ON COLUMN "sku_counts"."id" IS 'key'`, `GRANT SELECT ("id") ON TABLE "sku_counts" TO "ro"`,
			},
		},
		{
			name:     "a definition that does not list its columns",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{{name: "item_skus", body: starSkus}}},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{{name: "item_skus", body: starSkus}}},
			held:     heldFacts{parts: itemSkusParts([]catalog.ViewColumn{{Name: "sku", Comment: "code"}})},
			want: []string{
				dropItemSkus, widenSKU, "CREATE VIEW \"item_skus\" AS\n" + starSkus,
				`COMMENT ON COLUMN "item_skus"."sku" IS 'code'`,
			},
		},
		{
			name:     "a changed definition whose columns the plan does not read",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{{name: "item_skus", body: "TABLE items", materialized: true}}},
			declared: rebuildState{skuType: declaredSKU, objects: []rebuildObject{{name: "item_skus", body: "TABLE item_codes", materialized: true}}},
			held: heldFacts{parts: []catalog.ViewParts{{Schema: "public", Name: "item_skus", Materialized: true,
				Columns: []catalog.ViewColumn{{Name: "sku", Comment: "code"}}}}},
			want: []string{
				`DROP MATERIALIZED VIEW "item_skus"`, "CREATE MATERIALIZED VIEW \"item_skus\" AS\nTABLE item_codes",
				whereItemSkusHas("sku", "$ptah$", `COMMENT ON COLUMN "item_skus"."sku" IS 'code';`),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planHeld(c, test.live, test.held, test.declared)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestViewRebuild_AsksTheServerForAColumnAStarMayLose_HappyPath pins the
// statements on a column of a view that selects a star. The plan cannot tell
// which relation the star reads a column from, so where some table loses a
// column of that name, each statement runs only if the new view has the
// column. A dollar quote inside a comment does not end the block.
func TestViewRebuild_AsksTheServerForAColumnAStarMayLose_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		removed difftypes.ColumnChanges
		want    []string
	}{
		{
			name: "a table loses a column of that name", removed: difftypes.ColumnChanges{{Name: "code"}},
			want: []string{
				whereItemSkusHas("code", "$ptah_$", `COMMENT ON COLUMN "item_skus"."code" IS '$ptah$';`),
				whereItemSkusHas("code", "$ptah$", `GRANT SELECT ("code") ON TABLE "item_skus" TO PUBLIC;`),
				whereItemSkusHas("code", "$ptah$", `GRANT UPDATE ("code") ON TABLE "item_skus" TO "ro" WITH GRANT OPTION;`),
			},
		},
		{
			name: "a table loses a column of another name", removed: difftypes.ColumnChanges{{Name: "note"}},
			want: []string{
				`COMMENT ON COLUMN "item_skus"."code" IS '$ptah$'`,
				`GRANT SELECT ("code") ON TABLE "item_skus" TO PUBLIC`,
				`GRANT UPDATE ("code") ON TABLE "item_skus" TO "ro" WITH GRANT OPTION`,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			star := []rebuildObject{{name: "item_skus", body: starSkus}}
			diff := compareRebuild(c, rebuildState{skuType: liveSKU, objects: star}, rebuildState{skuType: widenedSKU, objects: star})
			diff.CurrentViewParts = itemSkusParts([]catalog.ViewColumn{{Name: "code", Comment: "$ptah$"}})
			diff.CurrentGrants = []difftypes.GrantRef{
				{Role: "PUBLIC", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "item_skus", Column: "code"},
				{Role: "ro", Privilege: "UPDATE", ObjectType: "TABLE", ObjectName: "item_skus", Column: "code", WithOption: true},
			}
			diff.TablesModified[0].ColumnsRemoved = test.removed

			got, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), must.Must(builtin.New()), diff, "postgres",
				planext.Options{Capabilities: capability.ForDialect("postgres"), Statements: planext.StatementStyleExact})

			c.Assert(err, qt.IsNil)
			created := slices.IndexFunc(got, func(statement string) bool { return strings.HasPrefix(statement, "CREATE VIEW") })
			c.Assert(got[created+1:], qt.DeepEquals, test.want)
		})
	}
}

// TestViewRebuild_RefusesAPartItCouldNotPutBack_FailurePath refuses a rebuild
// that would lose a part of a view nobody asked to remove, or fail on the
// server in the middle of the plan: a part on a column the new definition does
// not have, a part that names what the plan removes, and a default that is no
// value of the column's new type. The comparison does not list the part.
func TestViewRebuild_RefusesAPartItCouldNotPutBack_FailurePath(t *testing.T) {
	part := func(kind catalog.ViewAttachmentKind, name string, columns []string, reads ...catalog.ViewPartRead) catalog.ViewAttachment {
		return catalog.ViewAttachment{Kind: kind, Schema: "public", Name: name, Columns: columns, Reads: reads, Statement: "CREATE " + string(kind) + " " + name}
	}
	countsWithoutN := rebuildState{skuType: declaredSKU, objects: []rebuildObject{itemSkus, {name: "sku_counts", body: "SELECT sku FROM item_skus", materialized: true}}}
	integerSKU := rebuildState{skuType: "INTEGER", objects: []rebuildObject{itemSkus}}
	withTwin := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, itemTwins}}
	for _, test := range []struct {
		name           string
		live, declared rebuildState
		parts          []catalog.ViewParts
		want           string
	}{
		{
			name: "an index", live: skuCountsState, declared: countsWithoutN, parts: skuCountsParts(nil, skuCountsIndex),
			want: "materialized view sku_counts and creates it again without column n, and index sku_counts_n, which the plan is to keep, names that column. " +
				"Keep the column, or drop the index first",
		},
		{
			name: "an unread trigger definition", live: skuState, declared: widened,
			parts: itemSkusParts(nil, catalog.ViewAttachment{Kind: catalog.ViewTrigger, Name: "unread"}),
			want:  "view item_skus and creates it again but no definition was read for trigger unread, which the plan is to keep",
		},
		{
			name: "extended statistics", live: skuCountsState, declared: countsWithoutN, parts: skuCountsParts(nil, skuCountsStatistics),
			want: "materialized view sku_counts and creates it again without column n, and statistics sku_n, which the plan is to keep, names that column. " +
				"Keep the column, or drop the statistics first",
		},
		{
			name: "a rule on a column", live: skuCountsState,
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{{name: "item_skus", body: "SELECT id FROM items"}}},
			parts:    itemSkusParts(nil, part(catalog.ViewRule, "log_sku", []string{"sku"})),
			want: "view item_skus and creates it again without column sku, and rule log_sku, which the plan is to keep, names that column. " +
				"Keep the column, or drop the rule first",
		},
		{
			name: "a rule that writes to a view the plan removes", live: withTwin, declared: widened,
			parts: itemSkusParts(nil, part(catalog.ViewRule, "log_sku", nil, catalog.ViewPartRead{Schema: "public", Name: "item_twins", Column: "sku"})),
			want: "view item_skus and creates it again and removes public.item_twins, which rule log_sku on the view names. " +
				"Keep what the rule names, or drop the rule first",
		},
		{
			name: "a rule that writes to a column another view loses", live: withTwin,
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus, {name: "item_twins", body: "SELECT id FROM items"}}},
			parts:    itemSkusParts(nil, part(catalog.ViewRule, "log_sku", nil, catalog.ViewPartRead{Schema: "public", Name: "item_twins", Column: "sku"})),
			want: "view item_skus and creates it again and removes column sku of public.item_twins, which rule log_sku on the view names. " +
				"Keep what the rule names, or drop the rule first",
		},
		{
			name: "a default that calls a routine the plan removes",
			live: rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus},
				routines: []rebuildRoutine{{name: "next_sku", parameters: "a integer", identity: "a integer", returns: "text", language: "sql", body: "SELECT 'x'"}}},
			declared: widened,
			parts: itemSkusParts([]catalog.ViewColumn{{Name: "sku", Type: "character varying(64)", Default: "next_sku(1)",
				DefaultReads: []catalog.ViewPartRead{{Schema: "public", Name: "next_sku", Routine: true, Arguments: "a integer"}}}}),
			want: "view item_skus and creates it again and removes routine public.next_sku(a integer), which the default next_sku(1) of its column sku names. " +
				"Keep what the default names, or drop the default first",
		},
		{
			name: "a default of another type", live: skuState, declared: integerSKU,
			parts: itemSkusParts([]catalog.ViewColumn{{Name: "sku", Type: "character varying(64)", Default: "'5'::character varying"}}),
			want: "view item_skus and creates it again with column sku of type INTEGER, and the default '5'::character varying of the column is no value of that type. " +
				"Drop the default first, and set the new one after the change",
		},
		{
			name: "a default of another type behind a view", live: rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, skuCodes}},
			declared: rebuildState{skuType: "INTEGER", objects: []rebuildObject{itemSkus, skuCodes}},
			parts: []catalog.ViewParts{{Schema: "public", Name: "sku_codes", Columns: []catalog.ViewColumn{
				{Name: "code", Type: "character varying(64)", Default: "upper('a'::text)"}}}},
			want: "view sku_codes and creates it again with column code of type INTEGER, and the default upper('a'::text) of the column is no value of that type. " +
				"Drop the default first, and set the new one after the change",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planHeld(c, test.live, heldFacts{parts: test.parts}, test.declared)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*the plan drops `+regexp.QuoteMeta(test.want))
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestViewRebuild_KeepsADefaultThatFitsTheNewType_HappyPath pins the defaults a
// change of the column's type leaves in place, as PostgreSQL assigns their
// value to the new type without a cast.
func TestViewRebuild_KeepsADefaultThatFitsTheNewType_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, held, value, declared string }{
		{name: "a wider string", held: "character varying(64)", value: "'none'::character varying", declared: widenedSKU},
		{name: "a function to a wider string", held: "character varying(64)", value: "upper('a'::text)", declared: widenedSKU},
		{name: "a number to a string", held: "integer", value: "5", declared: "TEXT"},
		{name: "a boolean to a string", held: "boolean", value: "true", declared: "TEXT"},
		{name: "an integer to a wider number", held: "integer", value: "5", declared: "NUMERIC(10,2)"},
		{name: "a number of a string column to a number", held: "text", value: "5", declared: "INTEGER"},
		{name: "a date of a string column to a date", held: "text", value: "'2020-01-01'::date", declared: "DATE"},
		{name: "a function to a wider number", held: "integer", value: "length('a'::text)", declared: "BIGINT"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planHeld(c, skuState, heldFacts{parts: itemSkusParts([]catalog.ViewColumn{{Name: "sku", Type: test.held, Default: test.value}})},
				rebuildState{skuType: test.declared, objects: []rebuildObject{itemSkus}})

			c.Assert(err, qt.IsNil)
			c.Assert(got[len(got)-1], qt.Equals, `ALTER VIEW "item_skus" ALTER COLUMN "sku" SET DEFAULT `+test.value)
		})
	}
}

// TestViewRebuild_GivesAViewToItsOwnerBeforeTheNextObject_HappyPath pins the
// order of what follows the CREATE. Each statement needs the rights of the
// view's owner, which the role that applies the plan can lack once it has
// given the view away, so the change of owner comes behind them. It comes
// before the next object, which can read the view with the rights of whoever
// owns it by then. Only the grant to the applying role itself follows it:
// before the change it is a part of what the owner holds, and would leave with
// it.
func TestViewRebuild_GivesAViewToItsOwnerBeforeTheNextObject_HappyPath(t *testing.T) {
	c := qt.New(t)
	grant := func(role string) rebuildGrant {
		return rebuildGrant{role: role, privilege: "SELECT", objectType: "TABLE", object: "item_skus"}
	}
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, itemTwins}, connected: "applier",
		owners: map[string]string{"item_skus": "low", "item_twins": "low"}, grants: []rebuildGrant{grant("ro"), grant("applier")}}
	held := heldFacts{
		parts:   itemSkusParts([]catalog.ViewColumn{{Name: "sku", Comment: "code", Default: "'x'::text"}}, itemSkusRule),
		created: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "applier", Privilege: "SELECT"}, {ObjectType: "TABLE", Role: "app", Privilege: "SELECT"}},
	}

	got, err := planHeld(c, live, held, rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus, itemTwins}})

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{
		dropItemSkus, `DROP VIEW "item_twins"`, widenSKU, createItemSkus,
		`COMMENT ON COLUMN "item_skus"."sku" IS 'code'`,
		`ALTER VIEW "item_skus" ALTER COLUMN "sku" SET DEFAULT 'x'::text`,
		"CREATE RULE keep_rows AS\n    ON DELETE TO public.item_skus DO INSTEAD NOTHING",
		`COMMENT ON RULE "keep_rows" ON "item_skus" IS 'it''s kept'`,
		`REVOKE SELECT ON TABLE "item_skus" FROM "app"`,
		`GRANT SELECT ON TABLE "item_skus" TO "ro"`,
		`ALTER VIEW "item_skus" OWNER TO "low"`,
		`GRANT SELECT ON TABLE "item_skus" TO "applier"`,
		"CREATE VIEW \"item_twins\" AS\nSELECT id, sku FROM items",
		`REVOKE SELECT ON TABLE "item_twins" FROM "app"`,
		`ALTER VIEW "item_twins" OWNER TO "low"`,
	})
}

// TestViewRebuild_ActsAsAnOwnerItDoesNotInherit_HappyPath pins the statements
// on a view that have to follow the change of owner, for a role that may SET
// ROLE to the owner and does not hold its rights: the grant to that role, a
// rule and a default that name an object the rebuild creates later, and what a
// step of its own adds to a rebuilt view. Each of them runs as the owner, and a
// role that holds the owner's rights needs no SET ROLE.
func TestViewRebuild_ActsAsAnOwnerItDoesNotInherit_HappyPath(t *testing.T) {
	grant := func(role, object string) rebuildGrant {
		return rebuildGrant{role: role, privilege: "SELECT", objectType: "TABLE", object: object}
	}
	const (
		createCounts = "CREATE MATERIALIZED VIEW \"sku_counts\" AS\nSELECT sku, count(*) AS n FROM item_skus GROUP BY sku"
		give         = `ALTER VIEW "item_skus" OWNER TO "low"`
		giveCounts   = `ALTER MATERIALIZED VIEW "sku_counts" OWNER TO "low"`
		own          = `GRANT SELECT ON TABLE "item_skus" TO "applier"`
		tiedDefault  = `ALTER VIEW "item_skus" ALTER COLUMN "sku" SET DEFAULT next_sku(NULL::sku_counts)`
		index        = `CREATE INDEX "sku_counts_n" ON "sku_counts" ("n")`
		added        = `GRANT SELECT ON TABLE "item_skus" TO "app"`
		addedCounts  = `GRANT SELECT ON TABLE "sku_counts" TO "app"`
		as           = `SET ROLE "low"`
		reset        = `RESET ROLE`
	)
	parts := []catalog.ViewParts{{Schema: "public", Name: "item_skus",
		Columns: []catalog.ViewColumn{{Name: "sku", Type: "text", Default: "next_sku(NULL::sku_counts)", DefaultReads: []catalog.ViewPartRead{{Schema: "public", Name: "sku_counts"}}}},
		Attached: []catalog.ViewAttachment{{Kind: catalog.ViewRule, Schema: "public", Name: "log", Statement: "CREATE RULE log",
			Reads: []catalog.ViewPartRead{{Schema: "public", Name: "sku_counts"}}}},
	}}
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus, skuCounts}, roles: []string{"app"}, connected: "applier",
		owners: map[string]string{"item_skus": "low", "sku_counts": "low"}, grants: []rebuildGrant{grant("applier", "item_skus")}}
	declared := rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus, skuCounts}, roles: []string{"app"},
		grants: []rebuildGrant{grant("app", "item_skus"), grant("app", "sku_counts")}, indexes: []rebuildIndex{{name: "sku_counts_n", relation: "sku_counts", column: "n"}}}
	for _, test := range []struct {
		name         string
		notInherited []string
		want         []string
	}{
		{name: "a member without its rights", notInherited: []string{"low", "other"}, want: []string{
			createItemSkus, give, as, own, reset, createCounts, giveCounts,
			as, tiedDefault, "CREATE RULE log", added, addedCounts, index, reset,
		}},
		{name: "a role with its rights", notInherited: []string{"other"}, want: []string{
			createItemSkus, give, own, createCounts, giveCounts, tiedDefault, "CREATE RULE log", added, addedCounts, index,
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planHeld(c, live, heldFacts{parts: parts, notInherited: test.notInherited}, declared)

			c.Assert(err, qt.IsNil)
			c.Assert(got[slices.Index(got, createItemSkus):], qt.DeepEquals, test.want)
		})
	}
}

// TestViewRebuild_GrantsARoutineToItselfAsTheOwner_HappyPath pins the
// privileges of a routine that belongs to a role the applying one does not
// inherit. The grant to another role comes before the change of owner, and the
// grant to the applying role after it, as the owner.
func TestViewRebuild_GrantsARoutineToItselfAsTheOwner_HappyPath(t *testing.T) {
	c := qt.New(t)
	routine := rebuildRoutine{name: "sku_rows", parameters: "s item_skus", identity: "s item_skus", returns: "integer", language: "sql", body: "SELECT 1", security: "DEFINER"}
	execute := func(role string) rebuildGrant {
		return rebuildGrant{role: role, privilege: "EXECUTE", objectType: "FUNCTION", object: "sku_rows", arguments: "s item_skus"}
	}
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{routine}, connected: "applier",
		grants: []rebuildGrant{execute("applier"), execute("app")}}
	held := heldFacts{routineOwners: map[string]string{"sku_rows(s item_skus)": "low"}, notInherited: []string{"low"}}

	got, err := planHeld(c, live, held, rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{routine}})

	c.Assert(err, qt.IsNil)
	c.Assert(got[slices.Index(got, createItemSkus)+2:], qt.DeepEquals, []string{
		`GRANT EXECUTE ON FUNCTION "sku_rows"(s item_skus) TO "app"`,
		`REVOKE EXECUTE ON FUNCTION "sku_rows"(s item_skus) FROM PUBLIC`,
		`ALTER FUNCTION "sku_rows"(s item_skus) OWNER TO "low"`,
		`SET ROLE "low"`, `GRANT EXECUTE ON FUNCTION "sku_rows"(s item_skus) TO "applier"`, "RESET ROLE",
	})
}

// TestViewRebuild_TakesOffAPartThatHoldsADropBack_HappyPath pins the drops of
// views that a rule and a default tie together. The rule on item_twins writes
// to item_skus, which is dropped first, and the server would refuse that drop.
// A part that names an object dropped after its view needs no statement. On the
// way back a part that names a view created later waits for it, and any other
// part is written with its own view. A role that does not hold the rights of the
// view's owner takes the parts off as the owner.
// The drops keep their guard: the planner does not read what the statements
// ahead of them remove.
func TestViewRebuild_TakesOffAPartThatHoldsADropBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	rule := func(name string, writes string) catalog.ViewAttachment {
		return catalog.ViewAttachment{Kind: catalog.ViewRule, Schema: "public", Name: name, Statement: "CREATE RULE " + name,
			Reads: []catalog.ViewPartRead{{Schema: "public", Name: writes, Column: "sku"}}}
	}
	views := []rebuildObject{itemSkus, itemTwins}
	held := heldFacts{parts: []catalog.ViewParts{
		{Schema: "public", Name: "item_skus", Attached: []catalog.ViewAttachment{rule("to_twins", "item_twins")}},
		{Schema: "public", Name: "item_twins", Attached: []catalog.ViewAttachment{rule("to_skus", "item_skus")}, Columns: []catalog.ViewColumn{
			{Name: "sku", Type: "text", Default: "next_sku(NULL::item_skus)", DefaultReads: []catalog.ViewPartRead{{Schema: "public", Name: "item_skus"}}}}},
	}}

	live := rebuildState{skuType: liveSKU, objects: views, connected: "applier", owners: map[string]string{"item_skus": "applier", "item_twins": "applier"}}
	got, err := planHeld(c, live, held, rebuildState{skuType: widenedSKU, objects: views})
	live.owners, held.notInherited = map[string]string{"item_skus": "applier", "item_twins": "low"}, []string{"low"}
	asLow, asLowErr := planHeld(c, live, held, rebuildState{skuType: widenedSKU, objects: views})

	c.Assert(asLowErr, qt.IsNil)
	c.Assert(asLow[:4], qt.DeepEquals, []string{`SET ROLE "low"`, `DROP RULE IF EXISTS "to_skus" ON "item_twins"`, `ALTER VIEW "item_twins" ALTER COLUMN "sku" DROP DEFAULT`, "RESET ROLE"})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{
		`DROP RULE IF EXISTS "to_skus" ON "item_twins"`, `ALTER VIEW "item_twins" ALTER COLUMN "sku" DROP DEFAULT`,
		`DROP VIEW IF EXISTS "item_skus"`, `DROP VIEW IF EXISTS "item_twins"`, widenSKU, createItemSkus,
		"CREATE VIEW \"item_twins\" AS\nSELECT id, sku FROM items",
		`ALTER VIEW "item_twins" ALTER COLUMN "sku" SET DEFAULT next_sku(NULL::item_skus)`, "CREATE RULE to_skus", "CREATE RULE to_twins",
	})
}

// TestViewRebuild_LeavesAnOwnerTheServerWouldRefuse_HappyPath pins a routine
// whose owner the applying role may not name. Under another owner a routine
// that runs with its caller's rights gives nobody more, so the plan goes on and
// says what it leaves out. The body of a SECURITY DEFINER routine would run
// with other rights, so its statement stays, for the apply to refuse.
func TestViewRebuild_LeavesAnOwnerTheServerWouldRefuse_HappyPath(t *testing.T) {
	const create = "CREATE FUNCTION \"sku_rows\"(s item_skus) RETURNS integer AS $$\nSELECT 1\n$$\nLANGUAGE sql "
	for _, test := range []struct {
		name, security string
		want           []string
	}{
		{name: "SECURITY INVOKER", want: []string{
			"-- WARNING: function sku_rows belongs to role \"low\", and the role that runs this plan may not give it back: " +
				"it needs the right to SET ROLE to \"low\", and \"low\" needs CREATE on the schema. The function will belong to the role that runs this plan. " +
				"It runs with the rights of its caller, so nobody gains access\n" + create + "STABLE",
		}},
		{name: "SECURITY DEFINER", security: "DEFINER", want: []string{create + "SECURITY DEFINER STABLE", `ALTER FUNCTION "sku_rows"(s item_skus) OWNER TO "low"`}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			routine := rebuildRoutine{name: "sku_rows", parameters: "s item_skus", identity: "s item_skus", returns: "integer", language: "sql", body: "SELECT 1", security: test.security}
			public := rebuildGrant{role: "PUBLIC", privilege: "EXECUTE", objectType: "FUNCTION", object: "sku_rows", arguments: "s item_skus", implicit: true}
			live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{routine}, grants: []rebuildGrant{public}, connected: "applier"}

			got, err := planHeld(c, live, heldFacts{routineOwners: map[string]string{"sku_rows(s item_skus)": "low"}, ownersWithheld: true},
				rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{routine}})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, append([]string{`DROP FUNCTION "sku_rows"(s item_skus)`, dropItemSkus, widenSKU, createItemSkus}, test.want...))
		})
	}
}

// TestViewRebuild_TakesBackWhatDefaultPrivilegesGive_HappyPath pins the
// privileges of a created view. The server gives a new object what the default
// privileges of the role that creates it say, so a role whose access to the
// view was revoked would have it again. The plan revokes each privilege the
// view did not hold, and the grant option alone where the view held the
// privilege without it. The owner is left out, and so are default privileges
// of another schema and of another kind of object. A grant a selector left out
// of the comparison is one the view held.
func TestViewRebuild_TakesBackWhatDefaultPrivilegesGive_HappyPath(t *testing.T) {
	onItemSkus := func(role, privilege string) rebuildGrant {
		return rebuildGrant{role: role, privilege: privilege, objectType: "TABLE", object: "item_skus"}
	}
	for _, test := range []struct {
		name     string
		created  []catalog.CreationPrivilege
		grants   []rebuildGrant
		leftOut  []catalog.Grant
		declared []rebuildGrant
		roles    []string
		want     []string
	}{
		{
			name: "a role whose access was revoked",
			created: []catalog.CreationPrivilege{
				{Schema: "public", ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"},
				{ObjectType: "TABLE", Role: "ro", Privilege: "INSERT"},
				{ObjectType: "TABLE", Role: "PUBLIC", Privilege: "SELECT"},
				{ObjectType: "TABLE", Role: "applier", Privilege: "SELECT"},
				{Schema: "other", ObjectType: "TABLE", Role: "ro", Privilege: "UPDATE"},
				{ObjectType: "SEQUENCE", Role: "ro", Privilege: "USAGE"},
			},
			want: []string{
				`REVOKE SELECT, INSERT ON TABLE "item_skus" FROM "ro"`,
				`REVOKE SELECT ON TABLE "item_skus" FROM PUBLIC`,
			},
		},
		{
			name:    "a role that holds the privilege",
			created: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"}},
			grants:  []rebuildGrant{onItemSkus("ro", "SELECT")},
			want:    []string{`GRANT SELECT ON TABLE "item_skus" TO "ro"`},
		},
		{
			name:    "a role that holds the privilege without the grant option",
			created: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT", WithOption: true}},
			grants:  []rebuildGrant{onItemSkus("ro", "SELECT")},
			want:    []string{`REVOKE GRANT OPTION FOR SELECT ON TABLE "item_skus" FROM "ro"`, `GRANT SELECT ON TABLE "item_skus" TO "ro"`},
		},
		{
			name:    "a grant a selector left out",
			created: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"}},
			leftOut: []catalog.Grant{{Role: "ro", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "item_skus"}},
			want:    []string{`GRANT SELECT ON TABLE "item_skus" TO "ro"`},
		},
		{
			name:     "a privilege the plan grants itself",
			created:  []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT"}},
			declared: []rebuildGrant{onItemSkus("ro", "SELECT")},
			roles:    []string{"ro"},
			want:     []string{`GRANT SELECT ON TABLE "item_skus" TO "ro"`},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, grants: test.grants, roles: test.roles, connected: "applier"}
			declared := rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, grants: test.declared, roles: test.roles}

			got, err := planHeld(c, live, heldFacts{created: test.created, leftOut: test.leftOut}, declared)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, append([]string{dropItemSkus, widenSKU, createItemSkus}, test.want...))
		})
	}
}

// TestViewRebuild_WeighsDefaultPrivilegesAgainstThePlan_HappyPath pins which
// privileges are taken from a created view where the plan changes the grants
// on it or the default privileges too. A grant step runs after the view is
// created, so what the plan grants is not taken away first, except a grant
// option it does not grant. A default privilege the plan adds may be in effect
// by then, if it is one of the role that applies the plan.
func TestViewRebuild_WeighsDefaultPrivilegesAgainstThePlan_HappyPath(t *testing.T) {
	grant := func(withOption bool) []difftypes.GrantRef {
		return []difftypes.GrantRef{{Role: "ro", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "item_skus", WithOption: withOption}}
	}
	withOption := []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "ro", Privilege: "SELECT", WithOption: true}}
	defaultPrivilege := func(grantor string) []schemaext.ChangeRecord {
		return []schemaext.ChangeRecord{{
			Subject: must.Must(pgdefaultprivilege.Ref(pgdefaultprivilege.Identity{Grantor: grantor, ObjectType: "TABLES", Grantee: "ro"}, identifier.ForDialect("postgres"))),
			Value:   &pgdefaultprivilege.Change{Granted: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}},
		}}
	}
	for _, test := range []struct {
		name         string
		created      []catalog.CreationPrivilege
		current      []difftypes.GrantRef
		added        []difftypes.GrantRef
		optionsAdded []difftypes.GrantRef
		changes      []schemaext.ChangeRecord
		want         []string
	}{
		{name: "a grant the plan adds with the option", created: withOption, added: grant(true)},
		{
			name: "a grant the plan adds without the option", created: withOption, added: grant(false),
			want: []string{`REVOKE GRANT OPTION FOR SELECT ON TABLE "item_skus" FROM "ro"`},
		},
		{name: "an option the plan adds to a grant the view holds", created: withOption, current: grant(false), optionsAdded: grant(true)},
		{name: "a grant the view holds with the option", created: withOption, current: grant(true)},
		{
			name: "a default privilege the plan adds", changes: defaultPrivilege("applier"),
			want: []string{`REVOKE SELECT ON TABLE "item_skus" FROM "ro"`},
		},
		{name: "a default privilege the plan adds for another role's objects", changes: defaultPrivilege("other")},
		{
			name:    "a privilege default privileges take from the role that applies the plan",
			created: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "applier", Privilege: "SELECT", Withheld: true}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live := rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, connected: "applier", owners: map[string]string{"item_skus": "low"}}
			diff := compareRebuild(c, live, widened)
			diff.CurrentCreationPrivileges, diff.CurrentGrants = test.created, test.current
			diff.GrantsAdded, diff.GrantOptionsAdded, diff.FeatureChanges = test.added, test.optionsAdded, test.changes

			got, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), must.Must(builtin.New()), diff, "postgres",
				planext.Options{Capabilities: capability.ForDialect("postgres"), Statements: planext.StatementStyleExact})

			c.Assert(err, qt.IsNil)
			revokes := slices.DeleteFunc(got, func(statement string) bool { return !strings.HasPrefix(statement, "REVOKE") })
			c.Assert(revokes, qt.DeepEquals, append(make([]string, 0), test.want...))
		})
	}
}

// TestViewRebuild_GivesARoutineBack_HappyPath pins the owner and the
// privileges of a routine a plan drops and creates again, with a view its
// signature names or alone, because its return type changes. The owner decides
// whose rights a SECURITY DEFINER body runs with, so the plan gives the routine
// back to the role that owned it, and to nobody where that is the role the
// plan runs as.
func TestViewRebuild_GivesARoutineBack_HappyPath(t *testing.T) {
	skuRows := rebuildRoutine{name: "sku_rows", parameters: "s item_skus", identity: "s item_skus", returns: "integer", language: "sql", body: "SELECT 1"}
	plain := rebuildRoutine{name: "sku_rows", parameters: "s integer", identity: "s integer", returns: "integer", language: "sql", body: "SELECT 1"}
	plainWider := rebuildRoutine{name: "sku_rows", parameters: "s integer", identity: "s integer", returns: "bigint", language: "sql", body: "SELECT 1"}
	skuCall := rebuildRoutine{kind: "PROCEDURE", name: "sku_call", parameters: "s item_skus", identity: "s item_skus", language: "sql", body: "SELECT 1"}
	public := func(arguments string) rebuildGrant {
		return rebuildGrant{role: "PUBLIC", privilege: "EXECUTE", objectType: "FUNCTION", object: "sku_rows", arguments: arguments, implicit: true}
	}
	const (
		create = "CREATE FUNCTION \"sku_rows\"(s item_skus) RETURNS integer AS $$\nSELECT 1\n$$\nLANGUAGE sql STABLE"
		drop   = `DROP FUNCTION "sku_rows"(s item_skus)`
	)
	for _, test := range []struct {
		name           string
		live, declared rebuildState
		held           heldFacts
		want           []string
	}{
		{
			name:     "a routine of another owner that takes the view's rows",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}, grants: []rebuildGrant{public("s item_skus")}, connected: "applier"},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}},
			held:     heldFacts{routineOwners: map[string]string{"sku_rows(s item_skus)": "low"}},
			want:     []string{drop, dropItemSkus, widenSKU, createItemSkus, create, `ALTER FUNCTION "sku_rows"(s item_skus) OWNER TO "low"`},
		},
		{
			name:     "a routine of the role that runs the plan",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}, grants: []rebuildGrant{public("s item_skus")}, connected: "applier"},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}},
			held:     heldFacts{routineOwners: map[string]string{"sku_rows(s item_skus)": "applier"}},
			want:     []string{drop, dropItemSkus, widenSKU, createItemSkus, create},
		},
		{
			name:     "two overloads of different owners",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{plain, skuRows}, grants: []rebuildGrant{public("s integer"), public("s item_skus")}, connected: "applier"},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{plain, skuRows}},
			held:     heldFacts{routineOwners: map[string]string{"sku_rows(s integer)": "other", "sku_rows(s item_skus)": "low"}},
			want: []string{
				`DROP FUNCTION "sku_rows"(s integer)`, `DROP FUNCTION IF EXISTS "sku_rows"(s item_skus)`, dropItemSkus, widenSKU, createItemSkus,
				"CREATE FUNCTION \"sku_rows\"(s integer) RETURNS integer AS $$\nSELECT 1\n$$\nLANGUAGE sql STABLE",
				create,
				`ALTER FUNCTION "sku_rows"(s integer) OWNER TO "other"`, `ALTER FUNCTION "sku_rows"(s item_skus) OWNER TO "low"`,
			},
		},
		{
			name:     "PUBLIC's EXECUTE where default privileges withhold it, and a role they add",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}, grants: []rebuildGrant{public("s item_skus")}, connected: "applier"},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuRows}},
			held: heldFacts{created: []catalog.CreationPrivilege{
				{ObjectType: "FUNCTION", Role: "PUBLIC", Privilege: "EXECUTE", Withheld: true},
				{ObjectType: "FUNCTION", Role: "ro", Privilege: "EXECUTE"},
			}},
			want: []string{
				drop, dropItemSkus, widenSKU, createItemSkus, create,
				`GRANT EXECUTE ON FUNCTION "sku_rows"(s item_skus) TO PUBLIC`,
				`REVOKE EXECUTE ON FUNCTION "sku_rows"(s item_skus) FROM "ro"`,
			},
		},
		{
			name:     "a procedure PUBLIC may not execute, and default privileges that let it",
			live:     rebuildState{skuType: liveSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuCall}, connected: "applier"},
			declared: rebuildState{skuType: widenedSKU, objects: []rebuildObject{itemSkus}, routines: []rebuildRoutine{skuCall}},
			held: heldFacts{created: []catalog.CreationPrivilege{
				{ObjectType: "FUNCTION", Role: "PUBLIC", Privilege: "EXECUTE"},
				{ObjectType: "FUNCTION", Role: "ro", Privilege: "EXECUTE"},
			}},
			want: []string{
				`DROP PROCEDURE "sku_call"(s item_skus)`, dropItemSkus, widenSKU, createItemSkus,
				"CREATE PROCEDURE \"sku_call\"(s item_skus) AS $$\nSELECT 1\n$$\nLANGUAGE sql",
				`REVOKE EXECUTE ON PROCEDURE "sku_call"(s item_skus) FROM PUBLIC`,
				`REVOKE EXECUTE ON PROCEDURE "sku_call"(s item_skus) FROM "ro"`,
			},
		},
		{
			name:     "a routine whose return type changes",
			live:     rebuildState{skuType: declaredSKU, routines: []rebuildRoutine{plain}, grants: []rebuildGrant{public("s integer")}, connected: "applier"},
			declared: rebuildState{skuType: declaredSKU, routines: []rebuildRoutine{plainWider}},
			held: heldFacts{routineOwners: map[string]string{"sku_rows(s integer)": "low"},
				created: []catalog.CreationPrivilege{{ObjectType: "FUNCTION", Role: "ro", Privilege: "EXECUTE"}}},
			want: []string{
				`DROP FUNCTION "sku_rows"(s integer)`,
				"CREATE OR REPLACE FUNCTION \"sku_rows\"(s integer) RETURNS bigint AS $$\nSELECT 1\n$$\nLANGUAGE sql STABLE",
				`GRANT EXECUTE ON FUNCTION "sku_rows"(integer) TO PUBLIC`,
				`REVOKE EXECUTE ON FUNCTION "sku_rows"(integer) FROM "ro"`,
				`ALTER FUNCTION "sku_rows"(s integer) OWNER TO "low"`,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planHeld(c, test.live, test.held, test.declared)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A change of input type drops the old routine before the grant steps run.
// The replacement gets its own default privileges, including any grant the
// plan removes from the old signature.
func TestRetypedRoutineDefaultGrants(t *testing.T) {
	routine := func(args string) rebuildRoutine {
		return rebuildRoutine{name: "sku_rows", parameters: args, identity: args, returns: "integer", language: "sql", body: "SELECT 1"}
	}
	grant := func(args string) rebuildGrant {
		return rebuildGrant{role: "ro", privilege: "EXECUTE", objectType: "FUNCTION", object: "sku_rows", arguments: args}
	}
	roles := []string{"ro"}
	live := rebuildState{skuType: declaredSKU, routines: []rebuildRoutine{routine("s integer")}, connected: "applier",
		roles: roles, grants: []rebuildGrant{grant("s integer")}}
	held := heldFacts{created: []catalog.CreationPrivilege{{ObjectType: "FUNCTION", Role: "ro", Privilege: "EXECUTE"}}}
	for _, test := range []struct {
		name   string
		grants []rebuildGrant
		want   string
	}{
		{name: "removed", want: `REVOKE EXECUTE ON FUNCTION "sku_rows"(bigint) FROM "ro"`},
		{name: "kept", grants: []rebuildGrant{grant("bigint")}, want: `GRANT EXECUTE ON FUNCTION "sku_rows"(bigint) TO "ro"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := rebuildState{skuType: declaredSKU, routines: []rebuildRoutine{routine("s bigint")}, roles: roles, grants: test.grants}

			got, err := planHeld(c, live, held, declared)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, []string{
				`DROP FUNCTION "sku_rows"(s integer)`,
				"CREATE OR REPLACE FUNCTION \"sku_rows\"(s bigint) RETURNS integer AS $$\nSELECT 1\n$$\nLANGUAGE sql STABLE",
				`REVOKE EXECUTE ON FUNCTION "sku_rows"(bigint) FROM PUBLIC`,
				test.want,
			})
		})
	}
}
