package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/mssqlindex"
)

func TestEngineObjectsFollowBothSidesOfSelection(t *testing.T) {
	catalogs := []schemaext.FullTextCatalog{{Name: "item_search", Default: true}}
	indexes := []schemaext.FullTextIndex{{Table: "items", Columns: []string{"name"}, Key: "pk_items", Catalog: "item_search"}}
	types := []schemaext.SQLServerType{{Name: "item_code", Base: "int"}}
	dictionaries := []schemaext.Dictionary{{Name: "item_names"}}
	live := &catalog.Database{
		Tables:           []catalog.Table{{Name: "items"}, {Name: "audit"}},
		FullTextCatalogs: catalogs, FullTextIndexes: indexes, DefinedTypes: types, Dictionaries: dictionaries,
	}
	desired := &schemamodel.Database{
		Tables:           []schemamodel.Table{{Name: "items", StructName: "Item"}, {Name: "audit", StructName: "Audit"}},
		FullTextCatalogs: catalogs, FullTextIndexes: indexes, DefinedTypes: types, Dictionaries: dictionaries,
	}
	for _, test := range []struct {
		name                           string
		include, exclude               []string
		indexes, catalogs, independent int
	}{
		{"unrelated exclusion", nil, []string{"audit"}, 1, 1, 1},
		{"explicit key on excluded table", nil, []string{"items"}, 0, 1, 1},
		{"selected table and catalog", []string{"items"}, nil, 1, 1, 0},
		{"excluded by selection", []string{"audit"}, nil, 0, 0, 0},
		{"exclude named resources", nil, []string{"item_code", "item_names"}, 1, 1, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), Include: test.include, Exclude: test.exclude}
			got, err := atlasfilter.ScopeDatabase(live, scope)
			c.Assert(err, qt.IsNil)
			want, err := atlasfilter.ScopeGenerated(desired, scope)
			c.Assert(err, qt.IsNil)
			c.Assert(got.FullTextIndexes, qt.HasLen, test.indexes)
			c.Assert(got.FullTextCatalogs, qt.HasLen, test.catalogs)
			c.Assert(got.DefinedTypes, qt.HasLen, test.independent)
			c.Assert(got.Dictionaries, qt.HasLen, test.independent)
			c.Assert(got.FullTextIndexes, qt.DeepEquals, want.FullTextIndexes)
			c.Assert(got.FullTextCatalogs, qt.DeepEquals, want.FullTextCatalogs)
			c.Assert(got.DefinedTypes, qt.DeepEquals, want.DefinedTypes)
			c.Assert(got.Dictionaries, qt.DeepEquals, want.Dictionaries)
			changes, err := mssqlindex.Changes(want, got, platform.SQLServer, identifier.ForDialect(platform.SQLServer))
			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.IsNil)
			c.Assert(indexes[0].Table, qt.Equals, "items")
		})
	}
}

// A full-text declaration with an explicit key can name an existing table
// without declaring the table. The selector still applies to that name.
func TestFullTextIndexOnExternalTable(t *testing.T) {
	indexes := []schemaext.FullTextIndex{{Schema: "dbo", Table: "items", Columns: []string{"name"}, Key: "pk_items"}}
	live := &catalog.Database{Tables: []catalog.Table{{Schema: "dbo", Name: "items"}}, FullTextIndexes: indexes}
	desired := &schemamodel.Database{FullTextIndexes: indexes}
	for _, tc := range []struct {
		name             string
		include, exclude []string
		count            int
	}{
		{"excluded owner", nil, []string{"dbo.items"}, 0},
		{"excluded by unqualified name", nil, []string{"items"}, 0},
		{"unrelated exclusion", nil, []string{"audit"}, 1},
		{"included owner", []string{"dbo.items"}, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), Include: tc.include, Exclude: tc.exclude}
			got, err := atlasfilter.ScopeDatabase(live, scope)
			c.Assert(err, qt.IsNil)
			want, err := atlasfilter.ScopeGenerated(desired, scope)
			c.Assert(err, qt.IsNil)
			c.Assert(got.FullTextIndexes, qt.HasLen, tc.count)
			c.Assert(want.FullTextIndexes, qt.DeepEquals, got.FullTextIndexes)
			changes, err := mssqlindex.Changes(want, got, platform.SQLServer, identifier.ForDialect(platform.SQLServer))
			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.IsNil)
		})
	}
}
