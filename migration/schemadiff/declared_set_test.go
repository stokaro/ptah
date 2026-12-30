package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

func TestDeclaredSQLServerSetsRemoveOnlyMissingObjects(t *testing.T) {
	c := qt.New(t)
	alias := schemaext.SQLServerType{Name: "email", Base: "nvarchar(100)"}
	search := schemaext.FullTextCatalog{Name: "search"}
	index := schemaext.FullTextIndex{Table: "docs", Columns: []string{"body"}, Key: "pk_docs", Catalog: "search"}
	removedType := schemaext.SQLServerType{Name: "extension", Base: "int"}
	removedSearch := schemaext.FullTextCatalog{Name: "old_search"}
	removedIndex := schemaext.FullTextIndex{Table: "notes", Columns: []string{"title"}, Key: "pk_notes", Catalog: "old_search"}
	held := catalog.Database{DefinedTypes: []schemaext.SQLServerType{alias, removedType}, FullTextCatalogs: []schemaext.FullTextCatalog{search, removedSearch}, FullTextIndexes: []schemaext.FullTextIndex{index, removedIndex}}
	desired := schemamodel.NewDatabase()
	desired.DefinedTypes = []schemaext.SQLServerType{alias}
	desired.FullTextCatalogs = []schemaext.FullTextCatalog{search}
	desired.FullTextIndexes = []schemaext.FullTextIndex{index}
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, &held, platform.SQLServer, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.DefinedTypes, qt.HasLen, 1)
	c.Assert(diff.DefinedTypes[0].Before, qt.DeepEquals, removedType)
	c.Assert(diff.DefinedTypes[0].After.Name, qt.Equals, "")
	c.Assert(diff.FullText, qt.IsNotNil)
	c.Assert(diff.FullText.CatalogsRemoved, qt.DeepEquals, []schemaext.FullTextCatalog{removedSearch})
	c.Assert(diff.FullText.IndexesRemoved, qt.DeepEquals, []schemaext.FullTextIndex{removedIndex})
	c.Assert(diff.FullText.CatalogsAdded, qt.HasLen, 0)
	c.Assert(diff.FullText.IndexesAdded, qt.HasLen, 0)
}

func TestDeclaredDictionarySetRemovesOnlyMissingDictionary(t *testing.T) {
	c := qt.New(t)
	names := schemaext.Dictionary{Name: "names", Attributes: "id UInt64, name String", Key: "id", Layout: "HASHED()", Lifetime: "60", Source: "CLICKHOUSE(TABLE 't')"}
	removed := names
	removed.Name = "old_names"
	desired := schemamodel.NewDatabase()
	desired.Dictionaries = []schemaext.Dictionary{names}
	held := catalog.Database{Dictionaries: []schemaext.Dictionary{names, removed}}
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, &held, platform.ClickHouse, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.Dictionaries, qt.HasLen, 1)
	c.Assert(diff.Dictionaries[0].Before, qt.DeepEquals, removed)
	c.Assert(diff.Dictionaries[0].After.Name, qt.Equals, "")
}
