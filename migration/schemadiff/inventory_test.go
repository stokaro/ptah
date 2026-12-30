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
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

// inventoryDocument declares objects of every kind the shared comparison
// pairs: two tables and their columns, an index, a foreign key, a CHECK, an
// enum type, a function and a role.
func inventoryDocument() *schemamodel.Database {
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}, {StructName: "Post", Name: "posts"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "User", Name: "email", Type: "VARCHAR(255)"},
			{StructName: "Post", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Post", Name: "author_id", Type: "INTEGER"},
			{StructName: "Post", Name: "title", Type: "VARCHAR(100)", Nullable: true},
		},
		Indexes: []schemamodel.Index{{StructName: "User", Name: "idx_users_email", Fields: []string{"email"}}},
		Constraints: []schemamodel.Constraint{
			{
				StructName: "Post", Table: "posts", Name: "fk_posts_author", Type: "FOREIGN KEY",
				Columns: []string{"author_id"}, ForeignTable: "users", ForeignColumns: []string{"id"},
			},
			{StructName: "Post", Table: "posts", Name: "chk_posts_title", Type: "CHECK", CheckExpression: "title <> ''"},
		},
		Enums:     []schemamodel.Enum{{Name: "mood", Values: []string{"happy", "sad"}}},
		Functions: []schemamodel.Function{{Name: "add_one", Parameters: "i integer", Returns: "integer", Language: "sql", Body: "SELECT i + 1"}},
		Roles:     []schemamodel.Role{{Name: "app_reader"}},
	}
	schemamodel.Finalize(db)
	return db
}

// inventoryWithoutEnums is what a document holds of every kind on a target
// that lowers an enum into the column that names it: there the enum type is
// not an object of its own, and no comparison pairs it.
var inventoryWithoutEnums = []safety.InventoryEntry{
	{Kind: "columns", Desired: 5, Observed: 5},
	{Kind: "constraints", Desired: 2, Observed: 2},
	{Kind: "functions", Desired: 1, Observed: 1},
	{Kind: "indexes", Desired: 1, Observed: 1},
	{Kind: "roles", Desired: 1, Observed: 1},
	{Kind: "tables", Desired: 2, Observed: 2},
}

// inventoryWithEnums adds the enum type and its values to inventoryWithoutEnums.
var inventoryWithEnums = []safety.InventoryEntry{
	{Kind: "columns", Desired: 5, Observed: 5},
	{Kind: "constraints", Desired: 2, Observed: 2},
	{Kind: "enum_values", Desired: 2, Observed: 2},
	{Kind: "enums", Desired: 1, Observed: 1},
	{Kind: "functions", Desired: 1, Observed: 1},
	{Kind: "indexes", Desired: 1, Observed: 1},
	{Kind: "roles", Desired: 1, Observed: 1},
	{Kind: "tables", Desired: 2, Observed: 2},
}

// TestCompareSchemas_ADocumentAgainstItselfCountsEveryKindAlike holds the
// inventory's invariant on every target: a comparison that finds no difference
// counts each kind the same on both sides, and the count is what the document
// declares. The current side is the CREATE result each target's runtime
// predicts for the document, so each row compares under that target's rules.
func TestCompareSchemas_ADocumentAgainstItselfCountsEveryKindAlike(t *testing.T) {
	tests := []struct {
		dialect string
		want    []safety.InventoryEntry
	}{
		{dialect: platform.Postgres, want: inventoryWithEnums},
		{dialect: platform.CockroachDB, want: inventoryWithEnums},
		{dialect: platform.YugabyteDB, want: inventoryWithEnums},
		{dialect: platform.MySQL, want: inventoryWithoutEnums},
		{dialect: platform.MariaDB, want: inventoryWithoutEnums},
		{dialect: platform.SQLite, want: inventoryWithoutEnums},
		{dialect: platform.SQLServer, want: inventoryWithoutEnums},
		{dialect: platform.ClickHouse, want: inventoryWithoutEnums},
		{dialect: platform.Oracle, want: inventoryWithoutEnums},
	}
	runtime := must.Must(builtin.New())

	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareSchemas(t.Context(), inventoryDocument(), inventoryDocument(), test.dialect, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse)
			c.Assert(safety.Inventory(diff), qt.DeepEquals, test.want)
		})
	}
}

// TestCompareSchemas_CountsTheKindsBesideTables is the same invariant for the
// kinds a table does not hold, on PostgreSQL, which has them all: a sequence, a
// view, a materialized view, a trigger, and a role with a grant.
func TestCompareSchemas_CountsTheKindsBesideTables(t *testing.T) {
	c := qt.New(t)
	document := func() *schemamodel.Database {
		db := &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
			Fields: []schemamodel.Field{
				{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
				{StructName: "User", Name: "email", Type: "TEXT"},
			},
			Sequences:         []schemamodel.Sequence{{Name: "order_seq"}},
			Views:             []schemamodel.View{{Name: "user_emails", Body: "SELECT email FROM users"}},
			MaterializedViews: []schemamodel.MaterializedView{{Name: "user_count", Body: "SELECT count(*) AS n FROM users"}},
			Triggers: []schemamodel.Trigger{{
				StructName: "User", Name: "touch_users", Table: "users",
				Timing: "BEFORE", Event: "UPDATE", ForEach: "ROW", Body: "RETURN NEW;",
			}},
			Roles:  []schemamodel.Role{{Name: "app_reader"}},
			Grants: []schemamodel.Grant{{Role: "app_reader", Privileges: []string{"SELECT"}, OnTable: "users"}},
		}
		schemamodel.Finalize(db)
		return db
	}
	runtime := must.Must(builtin.New())

	diff, err := schemadiff.CompareSchemas(t.Context(), document(), document(), platform.Postgres, runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(safety.Inventory(diff), qt.DeepEquals, []safety.InventoryEntry{
		{Kind: "columns", Desired: 2, Observed: 2},
		{Kind: "grants", Desired: 1, Observed: 1},
		{Kind: "materialized_views", Desired: 1, Observed: 1},
		{Kind: "roles", Desired: 1, Observed: 1},
		{Kind: "sequences", Desired: 1, Observed: 1},
		{Kind: "tables", Desired: 1, Observed: 1},
		{Kind: "triggers", Desired: 1, Observed: 1},
		{Kind: "views", Desired: 1, Observed: 1},
	})
}

// TestCompareSchemas_CountsTheObjectsAFeatureOwnerCompares is the invariant for
// the objects a feature owner compares: a PostgreSQL extension, a policy and
// the table whose row-level security the policy relies on, each counted under
// its owner's change kind, the same on both sides.
func TestCompareSchemas_CountsTheObjectsAFeatureOwnerCompares(t *testing.T) {
	c := qt.New(t)
	document := func() *schemamodel.Database {
		db := &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "Doc", Name: "docs",
				Facets: must.Must(schemaext.NewFacets(&pgpolicy.DesiredTableState{Enabled: true}))}},
			Fields: []schemamodel.Field{
				{StructName: "Doc", Name: "id", Type: "INTEGER", Primary: true},
				{StructName: "Doc", Name: "tenant_id", Type: "INTEGER"},
			},
			FeatureObjects: must.Must(schemaext.NewObjects(
				must.Must(pgextension.DesiredObject(pgextension.Ref("pg_trgm"), pgextension.DesiredExtension{})),
				must.Must(pgpolicy.DesiredPolicyObject(pgpolicy.PolicyRef("", "docs", "tenant"), pgpolicy.DesiredPolicy{Using: new("tenant_id = 1")})),
			)),
			FeatureCoverage: must.Must(must.Must(pgextension.CompleteCoverage(schemaext.Desired)).Combine(must.Must(pgpolicy.CompleteCoverage(schemaext.Desired)))),
		}
		schemamodel.Finalize(db)
		return db
	}
	runtime := must.Must(builtin.New())

	diff, err := schemadiff.CompareSchemas(t.Context(), document(), document(), platform.Postgres, runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(safety.Inventory(diff), qt.DeepEquals, []safety.InventoryEntry{
		{Kind: "columns", Desired: 2, Observed: 2},
		{Kind: string(pgextension.ChangeKind), Desired: 1, Observed: 1},
		{Kind: string(pgpolicy.PolicyChangeKind), Desired: 1, Observed: 1},
		{Kind: string(pgpolicy.TableStateChangeKind), Desired: 1, Observed: 1},
		{Kind: "tables", Desired: 1, Observed: 1},
	})
}

func TestCompareMatchedDialectObjects(t *testing.T) {
	runtime := must.Must(builtin.New())
	t.Run("SQL Server", func(t *testing.T) {
		c := qt.New(t)
		before := schemaext.SQLServerType{Schema: "dbo", Name: "code", Base: "int"}
		after := before
		after.Base = "bigint"
		catalogEntry := schemaext.FullTextCatalog{Name: "search"}
		index := schemaext.FullTextIndex{Schema: "dbo", Table: "docs", Key: "docs_pk", Catalog: "search", Columns: []string{"body"}}
		current := &catalog.Database{DefinedTypes: []schemaext.SQLServerType{before}, FullTextCatalogs: []schemaext.FullTextCatalog{catalogEntry}, FullTextIndexes: []schemaext.FullTextIndex{index}}
		desired := &schemamodel.Database{DefinedTypes: []schemaext.SQLServerType{after, {Name: "color", Base: "char(6)"}}, FullTextCatalogs: []schemaext.FullTextCatalog{catalogEntry}, FullTextIndexes: []schemaext.FullTextIndex{index}}
		diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
		c.Assert(err, qt.IsNil)
		c.Assert(diff.FullText, qt.IsNil)
		c.Assert(safety.Inventory(diff), qt.DeepEquals, []safety.InventoryEntry{
			{Kind: "defined_types", Desired: 2, Observed: 1}, {Kind: "fulltext_catalogs", Desired: 1, Observed: 1}, {Kind: "fulltext_indexes", Desired: 1, Observed: 1},
		})
		desired.FullTextIndexes[0].Columns = []string{"title"}
		diff, err = schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
		c.Assert(err, qt.IsNil)
		c.Assert(diff.FullText.IndexesAdded, qt.HasLen, 1)
		c.Assert(diff.FullText.IndexesRemoved, qt.HasLen, 1)
		c.Assert(safety.Inventory(diff), qt.Contains, safety.InventoryEntry{Kind: "fulltext_indexes", Desired: 1, Observed: 1})
	})
	t.Run("ClickHouse", func(t *testing.T) {
		c := qt.New(t)
		lookup := schemaext.Dictionary{Name: "countries", Attributes: "id UInt64, country String", Key: "id", Source: "CLICKHOUSE(TABLE 'events')", Layout: "HASHED()", Lifetime: "300"}
		projection := schemaext.TableProjection{Name: "by_id", Definition: "(SELECT id ORDER BY id)"}
		current := &catalog.Database{Dictionaries: []schemaext.Dictionary{lookup}, Tables: []catalog.Table{
			{Name: "events", Projections: []catalog.Projection{catalog.Projection(projection)}},
		}}
		desired := &schemamodel.Database{Dictionaries: []schemaext.Dictionary{lookup}, Tables: []schemamodel.Table{
			{Name: "events", StructName: "Event", Projections: []schemaext.TableProjection{projection}},
		}}
		diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.ClickHouse, runtime)
		c.Assert(err, qt.IsNil)
		c.Assert(safety.Inventory(diff), qt.Contains, safety.InventoryEntry{Kind: "dictionaries", Desired: 1, Observed: 1})
		c.Assert(safety.Inventory(diff), qt.Contains, safety.InventoryEntry{Kind: "projections", Desired: 1, Observed: 1})
	})
}
