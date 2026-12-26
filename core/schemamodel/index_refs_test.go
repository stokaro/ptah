package schemamodel_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

func TestResolveIndexTableNames(t *testing.T) {
	c := qt.New(t)
	tables := []schemamodel.Table{
		{StructName: "User", Schema: "public", Name: "users"},
		{StructName: "AuditUser", Schema: "audit", Name: "users"},
		{StructName: "Post", Schema: "content", Name: "posts"},
	}
	indexes := []schemamodel.Index{
		{StructName: "User", TableName: "posts"},
		{StructName: "User"},
		{TableName: "posts"},
		{TableName: "users"},
		{StructName: "Missing"},
		{StructName: "User", TableName: "content.posts"},
		{TableName: "publci.users"},
	}

	got := schemamodel.ResolveIndexTableNames(indexes, tables)

	c.Assert(got, qt.DeepEquals, []string{
		"content.posts",
		"public.users",
		"content.posts",
		"",
		"",
		"content.posts",
		"",
	})

	t.Run("indexes-only input retains explicit owner", func(t *testing.T) {
		c := qt.New(t)
		got := schemamodel.ResolveIndexTableNames(
			[]schemamodel.Index{{TableName: "external.users"}},
			nil,
		)
		c.Assert(got, qt.DeepEquals, []string{"external.users"})
	})
}

func TestResolveIndexTableNames_AmbiguousStructAssociations(t *testing.T) {
	c := qt.New(t)
	tables := []schemamodel.Table{
		{StructName: "User", Schema: "public", Name: "users"},
		{StructName: "User", Schema: "audit", Name: "users"},
	}
	indexes := []schemamodel.Index{
		{StructName: "User"},
		{StructName: "User", TableName: "users"},
		{StructName: "User", TableName: "public.users"},
		{StructName: "User", TableName: "audit.users"},
	}

	got := schemamodel.ResolveIndexTableNames(indexes, tables)

	c.Assert(got, qt.DeepEquals, []string{
		"",
		"",
		"public.users",
		"audit.users",
	})
}

func TestDeduplicate_PreservesSameIndexNameOnDifferentTables(t *testing.T) {
	c := qt.New(t)
	first := schemamodel.Index{
		StructName: "User",
		Name:       "idx_email",
		Fields:     []string{"email"},
	}
	second := schemamodel.Index{
		StructName: "AuditUser",
		Name:       "idx_email",
		Fields:     []string{"email"},
	}
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "public", Name: "users"},
			{StructName: "AuditUser", Schema: "audit", Name: "users"},
		},
		Indexes: []schemamodel.Index{first, second, first, second},
	}

	schemamodel.Deduplicate(db)

	c.Assert(db.Indexes, qt.DeepEquals, []schemamodel.Index{first, second})
}

// TestDeduplicate_PreservesSameIndexNameOnDifferentViews keeps the index of one
// name on the view of each schema. Two views a read reports carry no struct, so
// an index whose owner is looked for among the tables alone folds into the
// first, and a comparison drops the second from the database.
func TestDeduplicate_PreservesSameIndexNameOnDifferentViews(t *testing.T) {
	named := func(views ...string) []schemamodel.Index {
		var indexes []schemamodel.Index
		for _, view := range views {
			indexes = append(indexes, schemamodel.Index{Name: "mv_id", TableName: view, Fields: []string{"id"}, Unique: true})
		}
		return indexes
	}
	tests := []struct {
		name     string
		views    []schemamodel.View
		matviews []schemamodel.MaterializedView
	}{
		{name: "materialized views", matviews: []schemamodel.MaterializedView{{Name: "a.mv"}, {Name: "b.mv"}}},
		{name: "plain views", views: []schemamodel.View{{Name: "a.mv"}, {Name: "b.mv"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{Views: test.views, MaterializedViews: test.matviews, Indexes: named("a.mv", "b.mv", "a.mv")}

			schemamodel.Deduplicate(db)

			c.Assert(db.Indexes, qt.DeepEquals, named("a.mv", "b.mv"))
		})
	}
}

func TestDeduplicate_DoesNotCollideOnDotsInIdentityParts(t *testing.T) {
	c := qt.New(t)
	first := schemamodel.Index{
		StructName: "First",
		Name:       "b.c",
	}
	second := schemamodel.Index{
		StructName: "Second",
		Name:       "c",
	}
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "First", Name: "a"},
			{StructName: "Second", Schema: "a", Name: "b"},
		},
		Indexes: []schemamodel.Index{first, second},
	}

	schemamodel.Deduplicate(db)

	c.Assert(db.Indexes, qt.DeepEquals, []schemamodel.Index{first, second})
}

func BenchmarkResolveIndexTableNames_LargeSchema(b *testing.B) {
	c := qt.New(b)
	const indexCount = 10_000

	tables := make([]schemamodel.Table, 0, indexCount)
	indexes := make([]schemamodel.Index, 0, indexCount)
	for index := range indexCount {
		name := "table_" + strconv.Itoa(index)
		tables = append(tables, schemamodel.Table{StructName: name, Name: name})
		indexes = append(indexes, schemamodel.Index{StructName: name, Name: "idx_value"})
	}

	b.ReportAllocs()
	b.ResetTimer()
	var owners []string
	for range b.N {
		owners = schemamodel.ResolveIndexTableNames(indexes, tables)
	}
	b.StopTimer()
	c.Assert(owners, qt.HasLen, indexCount)
}
