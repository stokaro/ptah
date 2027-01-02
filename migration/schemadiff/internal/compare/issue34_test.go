package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

// TestIssue34_ExplicitlyDefinedUniqueIndexes tests the specific scenario from GitHub issue #34.
// This test verifies that explicitly defined unique indexes (like tenants_slug_idx and
// users_tenant_email_idx) are properly detected when they exist in the database and are
// not regenerated in subsequent migrations.
func TestIssue34_ExplicitlyDefinedUniqueIndexes(t *testing.T) {
	// Test case 1: Initial migration generation - indexes should be added
	t.Run("initial migration - indexes should be added", func(t *testing.T) {
		c := qt.New(t)

		// Generated schema has the explicitly defined unique indexes
		desired := &schemamodel.Database{
			Indexes: []schemamodel.Index{
				{Name: "tenants_slug_idx", TableName: "tenants", Fields: []string{"slug"}, Unique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Fields: []string{"tenant_id", "email"}, Unique: true},
			},
		}

		// Database has no indexes yet (fresh database)
		database := &catalog.Database{
			Indexes: make([]catalog.Index, 0),
		}

		diff := &difftypes.SchemaDiff{}
		on(c, platform.Postgres).indexes(desired, database, diff)

		// Both indexes should be added
		c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef{
			{Name: "tenants_slug_idx", TableName: "tenants"},
			{Name: "users_tenant_email_idx", TableName: "users"},
		})
		c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef(nil))
	})

	// Test case 2: After applying migration - no additional indexes should be generated
	t.Run("after applying migration - no additional indexes should be generated", func(t *testing.T) {
		c := qt.New(t)

		// Generated schema still has the same explicitly defined unique indexes
		desired := &schemamodel.Database{
			Indexes: []schemamodel.Index{
				{Name: "tenants_slug_idx", TableName: "tenants", Fields: []string{"slug"}, Unique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Fields: []string{"tenant_id", "email"}, Unique: true},
			},
		}

		// Database now has the indexes that were created (they are unique indexes)
		database := &catalog.Database{
			Indexes: []catalog.Index{
				{Name: "tenants_slug_idx", TableName: "tenants", Columns: []string{"slug"}, IsPrimary: false, IsUnique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Columns: []string{"tenant_id", "email"}, IsPrimary: false, IsUnique: true},
			},
		}

		diff := &difftypes.SchemaDiff{}
		on(c, platform.Postgres).indexes(desired, database, diff)

		// No indexes should be added or removed - they already exist and are detected
		c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef(nil))
		c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef(nil))
	})

	// Test case 3: Mixed scenario with constraint-based and explicitly defined indexes
	t.Run("mixed constraint-based and explicitly defined indexes", func(t *testing.T) {
		c := qt.New(t)

		// Generated schema has explicitly defined unique indexes
		desired := &schemamodel.Database{
			Indexes: []schemamodel.Index{
				{Name: "tenants_slug_idx", TableName: "tenants", Fields: []string{"slug"}, Unique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Fields: []string{"tenant_id", "email"}, Unique: true},
			},
		}

		// Database has both constraint-based and explicitly defined indexes.
		// The constraints are named beside their backing indexes because that
		// is what a catalog reports; the index's own name decides nothing
		// (stokaro/ptah#2615).
		database := &catalog.Database{
			Constraints: []catalog.Constraint{
				{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
				{Name: "tenants_name_key", TableName: "tenants", Type: "UNIQUE", ColumnNames: []string{"name"}},
			},
			Indexes: []catalog.Index{
				// Constraint-based indexes (should be ignored)
				{Name: "tenants_pkey", TableName: "tenants", Columns: []string{"id"}, IsPrimary: true, IsUnique: false},
				{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
				{Name: "tenants_name_key", TableName: "tenants", Columns: []string{"name"}, IsPrimary: false, IsUnique: true},
				// Explicitly defined indexes (should be compared)
				{Name: "tenants_slug_idx", TableName: "tenants", Columns: []string{"slug"}, IsPrimary: false, IsUnique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Columns: []string{"tenant_id", "email"}, IsPrimary: false, IsUnique: true},
			},
		}

		diff := &difftypes.SchemaDiff{}
		on(c, platform.Postgres).indexes(desired, database, diff)

		// No indexes should be added or removed - explicitly defined ones exist, constraint-based ones are ignored
		c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef(nil))
		c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef(nil))
	})

	// Test case 4: One explicitly defined index missing
	t.Run("one explicitly defined index missing", func(t *testing.T) {
		c := qt.New(t)

		// Generated schema has both explicitly defined unique indexes
		desired := &schemamodel.Database{
			Indexes: []schemamodel.Index{
				{Name: "tenants_slug_idx", TableName: "tenants", Fields: []string{"slug"}, Unique: true},
				{Name: "users_tenant_email_idx", TableName: "users", Fields: []string{"tenant_id", "email"}, Unique: true},
			},
		}

		// Database has only one of the explicitly defined indexes
		database := &catalog.Database{
			Constraints: []catalog.Constraint{
				{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
			},
			Indexes: []catalog.Index{
				// Constraint-based indexes (should be ignored)
				{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
				// Only one explicitly defined index exists
				{Name: "tenants_slug_idx", TableName: "tenants", Columns: []string{"slug"}, IsPrimary: false, IsUnique: true},
				// users_tenant_email_idx is missing
			},
		}

		diff := &difftypes.SchemaDiff{}
		on(c, platform.Postgres).indexes(desired, database, diff)

		// Only the missing explicitly defined index should be added
		c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef{
			{Name: "users_tenant_email_idx", TableName: "users"},
		})
		c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef(nil))
	})
}
