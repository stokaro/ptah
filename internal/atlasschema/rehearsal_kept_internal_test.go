package atlasschema

// White-box testing required: what a rehearsal leaves out of its baseline is
// reached publicly only through a live ClickHouse dev database; the live test
// covers the two binaries, and this one the choice itself.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// rehearsedTarget holds a table on MergeTree, three the reader keeps undeclared,
// one of them with a hidden password, and views over them.
func rehearsedTarget() *catalog.Database {
	kept := func(name, engine string) catalog.Table {
		return catalog.Table{Name: name, KeptUndeclared: "kept", Facets: must.Must(schemaext.NewFacets(&chschema.ObservedTable{Engine: engine}))}
	}
	return &catalog.Database{
		Tables: []catalog.Table{
			{Name: "mt"}, kept("dist", "Distributed('c', currentDatabase(), 'mt')"), kept("sink", "Null"),
			kept("pg", "PostgreSQL('h:1', 'db', 't', 'u', '[HIDDEN]')"),
		},
		Constraints: []catalog.Constraint{{Name: "ck", TableName: "dist"}, {Name: "ck", TableName: "sink"}},
		Views: []catalog.View{
			{Name: "over_mt", Body: "SELECT id FROM mt"},
			{Name: "masked", Body: "SELECT encrypt('aes-128-ecb', '[HIDDEN]') AS e FROM dist"},
		},
		MatViews: []catalog.MaterializedView{{Name: "feed", Body: "SELECT id FROM app.sink"}},
	}
}

func TestWithoutUnusedTables_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name                       string
		executed                   []string
		tables, views, constraints []string
	}{
		{
			name: "a plan of another table", executed: []string{"ALTER TABLE `mt` ADD COLUMN `extra` String"},
			tables: []string{"mt", "sink"}, views: []string{"over_mt"}, constraints: []string{"sink"},
		},
		{
			name: "a plan that names a kept table", executed: []string{"ALTER TABLE `dist` ADD COLUMN `extra` String"},
			tables: []string{"mt", "dist", "sink"}, views: []string{"over_mt"}, constraints: []string{"dist", "sink"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := withoutUnusedTables(rehearsedTarget(), test.executed)

			c.Assert(err, qt.IsNil)
			var tables, views, constraints []string
			for _, table := range got.Tables {
				tables = append(tables, table.Name)
			}
			for _, view := range got.Views {
				views = append(views, view.Name)
			}
			for _, constraint := range got.Constraints {
				constraints = append(constraints, constraint.TableName)
			}
			c.Assert(tables, qt.DeepEquals, test.tables)
			c.Assert(views, qt.DeepEquals, test.views)
			c.Assert(constraints, qt.DeepEquals, test.constraints)
			c.Assert(got.MatViews, qt.HasLen, 1)
		})
	}
}

// An object with a hidden secret that the plan names has no copy the dev database
// could take.
func TestWithoutUnusedTables_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, statement, want string }{
		{name: "a table", statement: "ALTER TABLE `pg` COMMENT COLUMN `id` 'x'", want: `the plan names the table pg, .* --exclude pg`},
		{name: "a view", statement: "DROP VIEW `masked`", want: `the plan names the view masked, .* --exclude masked`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := withoutUnusedTables(rehearsedTarget(), []string{test.statement})
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}

func TestExcludeHint(t *testing.T) {
	c := qt.New(t)
	c.Assert(excludeHint(rehearsedTarget(), "CREATE TABLE `dist` (\n  `id` UInt64\n) ENGINE = Distributed('c', 'db', 'mt')"), qt.Equals,
		"; leave the table out of the run with --exclude dist")
	c.Assert(excludeHint(rehearsedTarget(), "CREATE TABLE `mt` (`dist` UInt64) ENGINE = Null"), qt.Equals, "")
	c.Assert(excludeHint(nil, "CREATE TABLE `dist` ()"), qt.Equals, "")
}
