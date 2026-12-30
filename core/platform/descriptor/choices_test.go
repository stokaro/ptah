package descriptor_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
)

func TestRegistryRejectsUndeclaredValues(t *testing.T) {
	tests := []struct {
		field, accepted string
		set             func(*descriptor.Dialect)
	}{
		{"revision_table.row_lock", "for-update", func(d *descriptor.Dialect) { d.RevisionTable.RowLock = "for_update" }},
		{"revision_table.first_row", "fetch", func(d *descriptor.Dialect) { d.RevisionTable.FirstRow = "first" }},
		{"revision_table.version_literal", "dollar", func(d *descriptor.Dialect) { d.RevisionTable.VersionLiteral = "plain" }},
		{"revision_table.atlas_schema", "search-path", func(d *descriptor.Dialect) { d.RevisionTable.AtlasSchema = "search_path" }},
		{"lint.dynamic_sql", "execute", func(d *descriptor.Dialect) { d.Lint.DynamicSQL = "Execute" }},
		{"lint.type_restatements", "mytype", func(d *descriptor.Dialect) { d.Lint.TypeRestatements = "myType" }},
		{"comparison.routine_type_aliases", "pg-aliases", func(d *descriptor.Dialect) { d.Comparison.RoutineTypeAliases = "pg_aliases" }},
		{"comparison.expression_probes", "pg-catalog", func(d *descriptor.Dialect) { d.Comparison.ExpressionProbes = "PG" }},
		{"comparison.operator_precedence", "mysql-operators", func(d *descriptor.Dialect) { d.Comparison.OperatorPrecedence = "mysql" }},
		{"preparation.enums", "enum-column-type", func(d *descriptor.Dialect) { d.Preparation.Enums = "values" }},
		{"preparation.foreign_key_namespace", "database", func(d *descriptor.Dialect) { d.Preparation.ForeignKeyNamespace = "db" }},
		{"online_alter", "algorithm-lock", func(d *descriptor.Dialect) { d.OnlineAlter = "algorithm_lock" }},
		{"managed_data.identity_refuses_insert", "generated-always", func(d *descriptor.Dialect) { d.ManagedData.IdentityRefusesInsert = "always" }},
		{"atlas.catalog_form", "[0 1 2 3 4]", func(d *descriptor.Dialect) { d.Atlas.CatalogForm = 99 }},
		{"atlas.change_words", "[0 1 2]", func(d *descriptor.Dialect) { d.Atlas.ChangeWords = 99 }},
		{"atlas.check_spelling", "[0 1 2]", func(d *descriptor.Dialect) { d.Atlas.CheckSpelling = -1 }},
	}
	for _, test := range tests {
		t.Run(test.field, func(t *testing.T) {
			c := qt.New(t)
			// A built-in name prevents accidental registration even if
			// validation fails to reject this descriptor.
			d := head(platform.Postgres)
			test.set(&d)
			_, err := descriptor.NewRegistry(d)
			for _, rejected := range []error{err, platform.Register(d)} {
				c.Assert(rejected, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
				c.Assert(rejected.Error(), qt.Contains, test.field)
				c.Assert(rejected.Error(), qt.Contains, test.accepted)
			}
		})
	}
}

func TestAtlasDescriptorWireValues(t *testing.T) {
	c := qt.New(t)
	var atlas descriptor.Atlas
	c.Assert(json.Unmarshal([]byte(`{"catalog_form":2,"change_words":1,"check_spelling":2}`), &atlas), qt.IsNil)
	c.Assert(atlas.CatalogForm, qt.Equals, descriptor.MySQLCatalogForm)
	c.Assert(atlas.ChangeWords, qt.Equals, descriptor.MySQLDriverChangeWords)
	c.Assert(atlas.CheckSpelling, qt.Equals, descriptor.DevCheckSpellingUnwrapped)
}
