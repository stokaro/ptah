package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

func TestSQLServerDeclarationIdentity_FullTextOnCaseSensitiveTables(t *testing.T) {
	c := qt.New(t)
	held := schemaext.FullTextIndex{Schema: "dbo", Table: "Items", Key: "pk", Columns: []string{"body"}}
	wanted := held
	wanted.Table = "items"
	desired := &schemamodel.Database{
		Tables:          []schemamodel.Table{{Schema: "dbo", Name: "Items", StructName: "Capital"}, {Schema: "dbo", Name: "items", StructName: "Lower"}},
		FullTextIndexes: []schemaext.FullTextIndex{wanted},
	}
	current := &catalog.Database{Tables: []catalog.Table{{Schema: "dbo", Name: "Items"}, {Schema: "dbo", Name: "items"}}, FullTextIndexes: []schemaext.FullTextIndex{held}}

	diff, err := schemadiff.CompareWithDatabase(c.Context(), caseSensitiveDatabase, desired, current, nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.FullText, qt.IsNotNil)
	c.Assert(diff.FullText.IndexesAdded, qt.DeepEquals, []schemaext.FullTextIndex{wanted})
	c.Assert(diff.FullText.IndexesRemoved, qt.DeepEquals, []schemaext.FullTextIndex{held})
}

func TestSQLServerDeclarationIdentity_StorageOnCaseSensitiveTables(t *testing.T) {
	for _, row := range []struct {
		name string
		mode schemaext.TableMode
		want string
	}{
		{name: "memory", mode: schemaext.TableMode{MemoryOptimized: true}, want: "changing MEMORY_OPTIMIZED"},
		{name: "period", mode: schemaext.TableMode{Period: &schemaext.SystemPeriod{Start: "a", End: "b", Versioned: true}}, want: "changing PERIOD FOR SYSTEM_TIME"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Tables: []schemamodel.Table{{Schema: "dbo", Name: "Items", StructName: "Capital"}, {Schema: "dbo", Name: "items", StructName: "Lower"}}}
			current := &catalog.Database{Tables: []catalog.Table{{Schema: "dbo", Name: "Items", Mode: &row.mode}, {Schema: "dbo", Name: "items"}}}

			_, err := schemadiff.CompareWithDatabase(c.Context(), caseSensitiveDatabase, desired, current, nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "table dbo.Items: "+row.want)
		})
	}
}

func TestSQLServerDeclarationIdentity_CaseInsensitiveCatalog(t *testing.T) {
	c := qt.New(t)
	held := schemaext.FullTextIndex{Schema: "dbo", Table: "Items", Key: "PK", Catalog: "Search", Columns: []string{"Body"}}
	wanted := schemaext.FullTextIndex{Table: "items", Key: "pk", Catalog: "search", Columns: []string{"body"}}
	desired := &schemamodel.Database{
		Tables:          []schemamodel.Table{{Name: "items", StructName: "Items", Mode: &schemaext.TableMode{Period: &schemaext.SystemPeriod{Start: "a", End: "b", Versioned: true, HistoryTable: "past"}}}},
		FullTextIndexes: []schemaext.FullTextIndex{wanted}, FullTextCatalogs: []schemaext.FullTextCatalog{{Name: "search"}},
		DefinedTypes: []schemaext.SQLServerType{{Name: "amount", Base: "INT"}},
	}
	current := &catalog.Database{
		Tables:          []catalog.Table{{Schema: "dbo", Name: "Items", Mode: &schemaext.TableMode{Period: &schemaext.SystemPeriod{Start: "A", End: "B", Versioned: true, HistorySchema: "DBO", HistoryTable: "Past"}}}},
		FullTextIndexes: []schemaext.FullTextIndex{held}, FullTextCatalogs: []schemaext.FullTextCatalog{{Name: "Search"}},
		DefinedTypes: []schemaext.SQLServerType{{Schema: "dbo", Name: "Amount", Base: "INT"}},
	}

	diff, err := schemadiff.CompareWithDatabase(c.Context(), caseInsensitiveDatabase, desired, current, nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.FullText, qt.IsNil)
	c.Assert(diff.DefinedTypes, qt.HasLen, 0)
}

func TestSQLServerDeclarationIdentity_DefaultSchema(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{FullTextIndexes: []schemaext.FullTextIndex{{Table: "items", Key: "pk", Columns: []string{"body"}}}}
	current := &catalog.Database{FullTextIndexes: []schemaext.FullTextIndex{{Schema: "app", Table: "items", Key: "pk", Columns: []string{"body"}}}}
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.DefaultSchema = "app"
	info := catalog.ServerInfo{Schema: "app", Dialect: platform.SQLServer, IdentifierSemantics: semantics}

	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, info, nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.FullText, qt.IsNil)
}

func TestSQLServerDeclarationIdentity_AliasOnCaseSensitiveCatalog(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{DefinedTypes: []schemaext.SQLServerType{{Name: "amount", Base: "INT"}}}
	current := &catalog.Database{DefinedTypes: []schemaext.SQLServerType{{Schema: "dbo", Name: "Amount", Base: "INT"}}}

	diff, err := schemadiff.CompareWithDatabase(c.Context(), caseSensitiveDatabase, desired, current, nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.DefinedTypes, qt.HasLen, 2)
	c.Assert(diff.DefinedTypes[0].After.Name, qt.Equals, "amount")
	c.Assert(diff.DefinedTypes[1].Before.Name, qt.Equals, "Amount")
}

func TestSQLServerDeclarationIdentity_TableTypeAlias(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	types := func(reference string) []schemaext.SQLServerType {
		return []schemaext.SQLServerType{
			{Schema: "dbo", Name: "Amount", Base: "INT"},
			{Schema: "dbo", Name: "ids", Columns: []schemaext.TypeColumn{{Name: "v", Type: reference}}},
		}
	}
	desired := &schemamodel.Database{DefinedTypes: types("dbo.amount")}
	current := &catalog.Database{DefinedTypes: types("dbo.Amount")}
	folded, err := schemadiff.CompareWithDatabase(c.Context(), caseInsensitiveDatabase, desired, current, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(folded.DefinedTypes, qt.HasLen, 0)

	other := schemaext.SQLServerType{Schema: "dbo", Name: "amount", Base: "INT"}
	desired.DefinedTypes = append(desired.DefinedTypes, other)
	current.DefinedTypes = append(current.DefinedTypes, other)
	diff, err := schemadiff.CompareWithDatabase(c.Context(), caseSensitiveDatabase, desired, current, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.DefinedTypes, qt.HasLen, 1)
	c.Assert(diff.DefinedTypes[0].Before.Columns[0].Type, qt.Equals, "dbo.Amount")
	c.Assert(diff.DefinedTypes[0].After.Columns[0].Type, qt.Equals, "dbo.amount")
	desired.DefinedTypes[1].Columns[0].Type = "[dbo].[Amount]"
	match, err := schemadiff.CompareWithDatabase(c.Context(), caseSensitiveDatabase, desired, current, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(match.DefinedTypes, qt.HasLen, 0)
}
