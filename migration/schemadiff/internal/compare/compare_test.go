package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

func TestTableColumns_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genTable schemamodel.Table
		dbTable  catalog.Table
		desired  *schemamodel.Database
		expected difftypes.TableDiff
	}{
		{
			name:     "no fields for struct",
			genTable: schemamodel.Table{StructName: "User", Name: "users"},
			dbTable: catalog.Table{
				Name:    "users",
				Columns: make([]catalog.Column, 0),
			},
			desired: &schemamodel.Database{
				Fields: []schemamodel.Field{
					{StructName: "Post", Name: "id", Type: "SERIAL", Primary: true}, // Different struct
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			expected: difftypes.TableDiff{
				TableName: "users",
			},
		},
		{
			name:     "empty database table",
			genTable: schemamodel.Table{StructName: "User", Name: "users"},
			dbTable: catalog.Table{
				Name:    "users",
				Columns: make([]catalog.Column, 0),
			},
			desired: &schemamodel.Database{
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			expected: difftypes.TableDiff{
				TableName:    "users",
				ColumnsAdded: difftypes.ColumnChanges{{Name: "id"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).table(c, tt.genTable, tt.dbTable, tt.desired)

			c.Assert(result.TableName, qt.Equals, tt.expected.TableName)
			// Compared by name: these rows are about WHICH columns the
			// comparison reports, and the definitions each one carries are
			// covered where they are rendered (stokaro/ptah#2315).
			c.Assert(result.ColumnsAdded.Names(), qt.DeepEquals, tt.expected.ColumnsAdded.Names())
			c.Assert(result.ColumnsRemoved.Names(), qt.DeepEquals, tt.expected.ColumnsRemoved.Names())
		})
	}
}

func TestColumns_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genCol   schemamodel.Field
		dbCol    catalog.Column
		expected difftypes.ColumnDiff
	}{
		{
			name: "type change",
			genCol: schemamodel.Field{
				Name: "name",
				Type: "VARCHAR(255)",
			},
			dbCol: catalog.Column{
				Name:     "name",
				DataType: "TEXT",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type": "text -> varchar",
				},
			},
		},
		{
			name: "nullable change",
			genCol: schemamodel.Field{
				Name:     "email",
				Type:     "VARCHAR(255)",
				Nullable: false,
			},
			dbCol: catalog.Column{
				Name:       "email",
				DataType:   "VARCHAR(255)",
				IsNullable: "YES",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "email",
				Changes: map[string]string{
					"nullable": "true -> false",
				},
			},
		},
		{
			name: "varchar narrowing preserves raw type",
			genCol: schemamodel.Field{
				Name: "name",
				Type: "VARCHAR(100)",
			},
			dbCol: catalog.Column{
				Name:     "name",
				DataType: "VARCHAR(255)",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type": "VARCHAR(255) -> VARCHAR(100)",
				},
			},
		},
		{
			name: "postgres varchar narrowing uses length metadata",
			genCol: schemamodel.Field{
				Name: "name",
				Type: "VARCHAR(100)",
			},
			dbCol: catalog.Column{
				Name:               "name",
				DataType:           "character varying",
				UDTName:            "varchar",
				CharacterMaxLength: func() *int { value := 255; return &value }(),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type": "varchar(255) -> VARCHAR(100)",
				},
			},
		},
		{
			name: "integer narrowing preserves raw type",
			genCol: schemamodel.Field{
				Name: "count",
				Type: "integer",
			},
			dbCol: catalog.Column{
				Name:     "count",
				DataType: "bigint",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "count",
				Changes: map[string]string{
					"type": "bigint -> integer",
				},
			},
		},
		{
			name: "decimal narrowing preserves raw type",
			genCol: schemamodel.Field{
				Name: "price",
				Type: "NUMERIC(10,2)",
			},
			dbCol: catalog.Column{
				Name:     "price",
				DataType: "NUMERIC(12,2)",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "price",
				Changes: map[string]string{
					"type": "NUMERIC(12,2) -> NUMERIC(10,2)",
				},
			},
		},
		{
			name: "varchar widening preserves raw type",
			genCol: schemamodel.Field{
				Name: "name",
				Type: "VARCHAR(255)",
			},
			dbCol: catalog.Column{
				Name:     "name",
				DataType: "VARCHAR(100)",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type": "VARCHAR(100) -> VARCHAR(255)",
				},
			},
		},
		{
			name: "postgres varchar widening uses length metadata",
			genCol: schemamodel.Field{
				Name: "name",
				Type: "VARCHAR(255)",
			},
			dbCol: catalog.Column{
				Name:               "name",
				DataType:           "character varying",
				UDTName:            "varchar",
				CharacterMaxLength: func() *int { value := 100; return &value }(),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type": "varchar(100) -> VARCHAR(255)",
				},
			},
		},
		{
			name: "integer widening preserves raw type",
			genCol: schemamodel.Field{
				Name: "count",
				Type: "bigint",
			},
			dbCol: catalog.Column{
				Name:     "count",
				DataType: "integer",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "count",
				Changes: map[string]string{
					"type": "integer -> bigint",
				},
			},
		},
		{
			name: "decimal widening preserves raw type",
			genCol: schemamodel.Field{
				Name: "price",
				Type: "NUMERIC(12,2)",
			},
			dbCol: catalog.Column{
				Name:     "price",
				DataType: "NUMERIC(10,2)",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "price",
				Changes: map[string]string{
					"type": "NUMERIC(10,2) -> NUMERIC(12,2)",
				},
			},
		},
		{
			name: "primary key change",
			genCol: schemamodel.Field{
				Name:    "id",
				Type:    "SERIAL",
				Primary: true,
			},
			dbCol: catalog.Column{
				Name:         "id",
				DataType:     "integer",
				IsPrimaryKey: false,
				// What a SERIAL declaration leaves in the catalog.
				IsAutoIncrement: true, ColumnDefault: new("nextval('t_id_seq'::regclass)"),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "id",
				Changes: map[string]string{
					"primary_key": "false -> true",
				},
			},
		},
		{
			name: "unique constraint change",
			genCol: schemamodel.Field{
				Name:   "email",
				Type:   "VARCHAR(255)",
				Unique: true,
			},
			dbCol: catalog.Column{
				Name:     "email",
				DataType: "VARCHAR(255)",
				IsUnique: false,
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "email",
				Changes: map[string]string{
					"unique": "false -> true",
				},
			},
		},
		{
			name: "default value change",
			genCol: schemamodel.Field{
				Name:    "status",
				Type:    "VARCHAR(50)",
				Default: "'active'",
			},
			dbCol: catalog.Column{
				Name:          "status",
				DataType:      "VARCHAR(50)",
				ColumnDefault: new("'inactive'"),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "status",
				Changes: map[string]string{
					"default": "'inactive' -> 'active'",
				},
			},
		},
		{
			name: "multiple changes",
			genCol: schemamodel.Field{
				Name:     "name",
				Type:     "TEXT",
				Nullable: false,
				Unique:   true,
			},
			dbCol: catalog.Column{
				Name:       "name",
				DataType:   "VARCHAR(100)",
				IsNullable: "YES",
				IsUnique:   false,
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "name",
				Changes: map[string]string{
					"type":     "varchar -> text",
					"nullable": "true -> false",
					"unique":   "false -> true",
				},
			},
		},
		{
			name: "generated expression change",
			genCol: schemamodel.Field{
				Name:                "slug",
				Type:                "TEXT",
				GeneratedExpression: "lower(name)",
				GeneratedKind:       "STORED",
			},
			dbCol: catalog.Column{
				Name:          "slug",
				DataType:      "TEXT",
				IsNullable:    "NO",
				GeneratedKind: "VIRTUAL",
				GeneratedExpression: func() *string {
					value := "upper(name)"
					return &value
				}(),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "slug",
				Changes: map[string]string{
					"generated": "VIRTUAL upper(name) -> STORED lower(name)",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).column(c, tt.genCol, tt.dbCol)

			c.Assert(result.ColumnName, qt.Equals, tt.expected.ColumnName)
			c.Assert(result.Changes, qt.HasLen, len(tt.expected.Changes))
			for key, expectedValue := range tt.expected.Changes {
				c.Assert(result.Changes[key], qt.Equals, expectedValue)
			}
		})
	}
}

func TestColumns_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genCol   schemamodel.Field
		dbCol    catalog.Column
		expected difftypes.ColumnDiff
	}{
		{
			name: "no changes",
			genCol: schemamodel.Field{
				Name:     "id",
				Type:     "SERIAL",
				Primary:  true,
				Nullable: false,
			},
			dbCol: catalog.Column{
				Name:         "id",
				DataType:     "integer",
				IsPrimaryKey: true,
				IsNullable:   "NO",
				// What a SERIAL declaration leaves in the catalog.
				IsAutoIncrement: true, ColumnDefault: new("nextval('t_id_seq'::regclass)"),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "id",
				Changes:    make(map[string]string),
			},
		},
		{
			name: "auto increment column ignores default",
			genCol: schemamodel.Field{
				Name:    "id",
				Type:    "SERIAL",
				Primary: true,
				Default: "",
			},
			dbCol: catalog.Column{
				Name:            "id",
				DataType:        "integer",
				IsPrimaryKey:    true,
				IsAutoIncrement: true,
				ColumnDefault:   new("nextval('users_id_seq'::regclass)"),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "id",
				Changes:    make(map[string]string),
			},
		},
		{
			name: "primary key forces not null",
			genCol: schemamodel.Field{
				Name:     "id",
				Type:     "SERIAL",
				Primary:  true,
				Nullable: true, // This should be ignored for primary keys
			},
			dbCol: catalog.Column{
				Name:         "id",
				DataType:     "integer",
				IsPrimaryKey: true,
				IsNullable:   "NO",
				// What a SERIAL declaration leaves in the catalog.
				IsAutoIncrement: true, ColumnDefault: new("nextval('t_id_seq'::regclass)"),
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "id",
				Changes:    make(map[string]string),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).column(c, tt.genCol, tt.dbCol)

			c.Assert(result.ColumnName, qt.Equals, tt.expected.ColumnName)
			c.Assert(result.Changes, qt.HasLen, len(tt.expected.Changes))
			for key, expectedValue := range tt.expected.Changes {
				c.Assert(result.Changes[key], qt.Equals, expectedValue)
			}
		})
	}
}

func TestEnums_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "enum added",
			desired: &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Name: "status_enum", Values: []string{"active", "inactive"}},
				},
			},
			database: &catalog.Database{
				Enums: make([]catalog.Enum, 0),
			},
			expected: &difftypes.SchemaDiff{
				EnumsAdded: difftypes.EnumChanges{{Name: "status_enum", Values: []string{"active", "inactive", "deprecated"}}},
			},
		},
		{
			name: "enum removed",
			desired: &schemamodel.Database{
				Enums: make([]schemamodel.Enum, 0),
			},
			database: &catalog.Database{
				Enums: []catalog.Enum{
					{Name: "old_enum", Values: []string{"value1", "value2"}},
				},
			},
			expected: &difftypes.SchemaDiff{
				EnumsRemoved: difftypes.EnumChanges{{Name: "old_enum"}},
			},
		},
		{
			name: "enum modified",
			desired: &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Name: "status_enum", Values: []string{"active", "inactive", "pending"}},
				},
			},
			database: &catalog.Database{
				Enums: []catalog.Enum{
					{Name: "status_enum", Values: []string{"active", "inactive"}},
				},
			},
			expected: &difftypes.SchemaDiff{
				EnumsModified: []difftypes.EnumDiff{
					{
						EnumName:      "status_enum",
						ValuesAdded:   []string{"pending"},
						ValuesRemoved: nil,
					},
				},
			},
		},
		{
			name: "multiple enum changes",
			desired: &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Name: "status_enum", Values: []string{"active", "inactive"}},
					{Name: "priority_enum", Values: []string{"low", "medium", "high"}},
				},
			},
			database: &catalog.Database{
				Enums: []catalog.Enum{
					{Name: "status_enum", Values: []string{"active", "inactive", "deprecated"}},
					{Name: "old_enum", Values: []string{"value1"}},
				},
			},
			expected: &difftypes.SchemaDiff{
				EnumsAdded:   difftypes.EnumChanges{{Name: "priority_enum", Values: []string{"low", "medium", "high"}}},
				EnumsRemoved: difftypes.EnumChanges{{Name: "old_enum"}},
				EnumsModified: []difftypes.EnumDiff{
					{
						EnumName:      "status_enum",
						ValuesAdded:   nil,
						ValuesRemoved: []string{"deprecated"},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).enums(tt.desired, tt.database, diff)

			c.Assert(diff.EnumsAdded.Names(), qt.DeepEquals, tt.expected.EnumsAdded.Names())
			c.Assert(diff.EnumsRemoved.Names(), qt.DeepEquals, tt.expected.EnumsRemoved.Names())
			c.Assert(diff.EnumsModified, qt.HasLen, len(tt.expected.EnumsModified))

			for i, expectedEnumDiff := range tt.expected.EnumsModified {
				c.Assert(diff.EnumsModified[i].EnumName, qt.Equals, expectedEnumDiff.EnumName)
				c.Assert(diff.EnumsModified[i].ValuesAdded, qt.DeepEquals, expectedEnumDiff.ValuesAdded)
				c.Assert(diff.EnumsModified[i].ValuesRemoved, qt.DeepEquals, expectedEnumDiff.ValuesRemoved)
			}
		})
	}
}

func TestEnums_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "empty schemas",
			desired: &schemamodel.Database{
				Enums: make([]schemamodel.Enum, 0),
			},
			database: &catalog.Database{
				Enums: make([]catalog.Enum, 0),
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "nil enums",
			desired: &schemamodel.Database{
				Enums: nil,
			},
			database: &catalog.Database{
				Enums: nil,
			},
			expected: &difftypes.SchemaDiff{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).enums(tt.desired, tt.database, diff)

			c.Assert(diff.EnumsAdded.Names(), qt.DeepEquals, tt.expected.EnumsAdded.Names())
			c.Assert(diff.EnumsRemoved.Names(), qt.DeepEquals, tt.expected.EnumsRemoved.Names())
			c.Assert(diff.EnumsModified, qt.HasLen, len(tt.expected.EnumsModified))
		})
	}
}

func TestEnumValues_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genEnum  schemamodel.Enum
		dbEnum   catalog.Enum
		expected difftypes.EnumDiff
	}{
		{
			name: "values added",
			genEnum: schemamodel.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive", "pending", "archived"},
			},
			dbEnum: catalog.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive"},
			},
			expected: difftypes.EnumDiff{
				EnumName:      "status_enum",
				ValuesAdded:   []string{"pending", "archived"},
				ValuesRemoved: nil,
			},
		},
		{
			name: "values removed",
			genEnum: schemamodel.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive"},
			},
			dbEnum: catalog.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive", "deprecated", "legacy"},
			},
			expected: difftypes.EnumDiff{
				EnumName:      "status_enum",
				ValuesAdded:   nil,
				ValuesRemoved: []string{"deprecated", "legacy"},
			},
		},
		{
			name: "mixed changes",
			genEnum: schemamodel.Enum{
				Name:   "priority_enum",
				Values: []string{"low", "medium", "high", "critical"},
			},
			dbEnum: catalog.Enum{
				Name:   "priority_enum",
				Values: []string{"low", "medium", "urgent"},
			},
			expected: difftypes.EnumDiff{
				EnumName:      "priority_enum",
				ValuesAdded:   []string{"high", "critical"},
				ValuesRemoved: []string{"urgent"},
			},
		},
		{
			name:     "a value added ahead of the ones held",
			genEnum:  schemamodel.Enum{Name: "sev", Values: []string{"debug", "info", "warning", "error"}},
			dbEnum:   catalog.Enum{Name: "sev", Values: []string{"info", "error"}},
			expected: difftypes.EnumDiff{EnumName: "sev", ValuesAdded: []string{"debug", "warning"}},
		},
		{
			name:     "values in another order",
			genEnum:  schemamodel.Enum{Name: "level", Values: []string{"high", "medium", "low"}},
			dbEnum:   catalog.Enum{Name: "level", Values: []string{"low", "medium", "high"}},
			expected: difftypes.EnumDiff{EnumName: "level", Reordered: true},
		},
		{
			name:     "the order of the values both hold beside a removed one",
			genEnum:  schemamodel.Enum{Name: "level", Values: []string{"low", "high"}},
			dbEnum:   catalog.Enum{Name: "level", Values: []string{"low", "medium", "high"}},
			expected: difftypes.EnumDiff{EnumName: "level", ValuesRemoved: []string{"medium"}},
		},
		{
			name:     "the same values in the same order",
			genEnum:  schemamodel.Enum{Name: "level", Values: []string{"low", "high"}},
			dbEnum:   catalog.Enum{Name: "level", Values: []string{"low", "high"}},
			expected: difftypes.EnumDiff{EnumName: "level"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).enum(c, tt.genEnum, tt.dbEnum)

			c.Assert(result.EnumName, qt.Equals, tt.expected.EnumName)
			c.Assert(result.ValuesAdded, qt.DeepEquals, tt.expected.ValuesAdded)
			c.Assert(result.ValuesRemoved, qt.DeepEquals, tt.expected.ValuesRemoved)
			c.Assert(result.Reordered, qt.Equals, tt.expected.Reordered)
		})
	}
}

func TestEnumValues_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genEnum  schemamodel.Enum
		dbEnum   catalog.Enum
		expected difftypes.EnumDiff
	}{
		{
			name: "no changes",
			genEnum: schemamodel.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive"},
			},
			dbEnum: catalog.Enum{
				Name:   "status_enum",
				Values: []string{"active", "inactive"},
			},
			expected: difftypes.EnumDiff{
				EnumName:      "status_enum",
				ValuesAdded:   nil,
				ValuesRemoved: nil,
			},
		},
		{
			name: "empty enum values",
			genEnum: schemamodel.Enum{
				Name:   "empty_enum",
				Values: make([]string, 0),
			},
			dbEnum: catalog.Enum{
				Name:   "empty_enum",
				Values: make([]string, 0),
			},
			expected: difftypes.EnumDiff{
				EnumName:      "empty_enum",
				ValuesAdded:   nil,
				ValuesRemoved: nil,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).enum(c, tt.genEnum, tt.dbEnum)

			c.Assert(result.EnumName, qt.Equals, tt.expected.EnumName)
			c.Assert(result.ValuesAdded, qt.DeepEquals, tt.expected.ValuesAdded)
			c.Assert(result.ValuesRemoved, qt.DeepEquals, tt.expected.ValuesRemoved)
		})
	}
}

func TestIndexes_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "index added",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_user_email", TableName: "users"},
				},
			},
			database: &catalog.Database{
				Indexes: make([]catalog.Index, 0),
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "idx_user_email", Fields: []string{"email"}}, TableName: "users"}},
			},
		},
		{
			name: "index removed",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{Name: "old_index", TableName: "users", IsPrimary: false, IsUnique: false},
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesRemoved: []difftypes.IndexRef{
					{Name: "old_index", TableName: "users"},
				},
			},
		},
		{
			name: "primary key index ignored",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{Name: "users_pkey", IsPrimary: true, IsUnique: false},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "unique constraint index ignored",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Constraints: []catalog.Constraint{
					{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
				},
				Indexes: []catalog.Index{
					{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "multiple index changes",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_user_email", TableName: "users"},
					{Name: "idx_user_name", TableName: "users"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{Name: "idx_user_email", TableName: "users", IsPrimary: false, IsUnique: false},
					{Name: "old_index", TableName: "users", IsPrimary: false, IsUnique: false},
					{Name: "users_pkey", TableName: "users", IsPrimary: true, IsUnique: false}, // Should be ignored
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "idx_user_name", Fields: []string{"name"}}, TableName: "users"}},
				IndexesRemoved: []difftypes.IndexRef{
					{Name: "old_index", TableName: "users"},
				},
			},
		},
		{
			name: "index nulls distinct changed",
			desired: func() *schemamodel.Database {
				nullsDistinct := false
				return &schemamodel.Database{
					Indexes: []schemamodel.Index{
						{Name: "idx_users_c", StructName: "users", TableName: "users", Fields: []string{"c"}, Unique: true, NullsDistinct: &nullsDistinct},
					},
				}
			}(),
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{Name: "idx_users_c", TableName: "users", Columns: []string{"c"}, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "idx_users_c", TableName: "users"}, TableName: "users"}},
				IndexesRemoved: []difftypes.IndexRef{
					{Name: "idx_users_c", TableName: "users"},
				},
			},
		},
		{
			name: "partial index condition changed",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_email_active", StructName: "users", TableName: "users", Fields: []string{"email"}, Condition: "deleted_at IS NULL"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{
						Name:      "idx_users_email_active",
						TableName: "users",
						Columns:   []string{"email"},
						Condition: "deleted_at IS NOT NULL",
					},
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "idx_users_email_active", TableName: "users"}, TableName: "users"}},
				IndexesRemoved: []difftypes.IndexRef{
					{Name: "idx_users_email_active", TableName: "users"},
				},
			},
		},
		{
			name: "partial index condition outer parentheses match",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_email_active", StructName: "users", TableName: "users", Fields: []string{"email"}, Condition: "deleted_at IS NULL"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{
						Name:      "idx_users_email_active",
						TableName: "users",
						Columns:   []string{"email"},
						Condition: "(deleted_at IS NULL)",
					},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "partial index condition whitespace outside literals matches",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_email_active", StructName: "users", TableName: "users", Fields: []string{"email"}, Condition: "deleted_at   IS\nNULL"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{
						Name:      "idx_users_email_active",
						TableName: "users",
						Columns:   []string{"email"},
						Condition: "(deleted_at IS NULL)",
					},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "partial index condition whitespace inside string literal differs",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_email_active", StructName: "users", TableName: "users", Fields: []string{"email"}, Condition: "status = 'a  b'"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{
						Name:      "idx_users_email_active",
						TableName: "users",
						Columns:   []string{"email"},
						Condition: "status = 'a b'",
					},
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "idx_users_email_active", TableName: "users"}, TableName: "users"}},
				IndexesRemoved: []difftypes.IndexRef{
					{Name: "idx_users_email_active", TableName: "users"},
				},
			},
		},
		{
			name: "partial index condition postgres IN rewrite does not drift",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_status", StructName: "users", TableName: "users", Fields: []string{"status"}, Condition: "status IN ('active','pending')"},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{
						Name:      "idx_users_status",
						TableName: "users",
						Columns:   []string{"status"},
						Condition: "((status)::text = ANY ((ARRAY['active'::text, 'pending'::text])::text[]))",
					},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).indexes(tt.desired, tt.database, diff)

			c.Assert(diff.IndexAdditions(), qt.DeepEquals, tt.expected.IndexAdditions())
			c.Assert(diff.IndexesRemoved, qt.DeepEquals, tt.expected.IndexesRemoved)
		})
	}
}

func TestIndexes_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "empty schemas",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Indexes: make([]catalog.Index, 0),
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "nil indexes",
			desired: &schemamodel.Database{
				Indexes: nil,
			},
			database: &catalog.Database{
				Indexes: nil,
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "only system indexes in database",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				// The catalog reports the constraint beside its backing index,
				// which is what makes the index the constraint's object rather
				// than a name that resembles one (stokaro/ptah#2615).
				Constraints: []catalog.Constraint{
					{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
				},
				Indexes: []catalog.Index{
					{Name: "users_pkey", TableName: "users", Columns: []string{"id"}, IsPrimary: true, IsUnique: false},
					{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "explicitly defined unique indexes should be compared",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "tenants_slug_idx", TableName: "tenants", Fields: []string{"slug"}, Unique: true},
					{Name: "users_tenant_email_idx", TableName: "users", Fields: []string{"tenant_id", "email"}, Unique: true},
				},
			},
			database: &catalog.Database{
				Indexes: []catalog.Index{
					{Name: "tenants_slug_idx", TableName: "tenants", Columns: []string{"slug"}, IsPrimary: false, IsUnique: true},
					{Name: "users_tenant_email_idx", TableName: "users", Columns: []string{"tenant_id", "email"}, IsPrimary: false, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "missing explicitly defined unique indexes should be added",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "tenants_slug_idx", TableName: "tenants"},
					{Name: "users_tenant_email_idx", TableName: "users"},
				},
			},
			database: &catalog.Database{
				Constraints: []catalog.Constraint{
					{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
				},
				Indexes: []catalog.Index{
					// Only constraint-based indexes exist, explicitly defined ones are missing
					{Name: "tenants_pkey", TableName: "tenants", Columns: []string{"id"}, IsPrimary: true, IsUnique: false},
					{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{
					{Index: schemamodel.Index{Name: "tenants_slug_idx", Fields: []string{"email"}}, TableName: "tenants"},
					{Index: schemamodel.Index{Name: "users_tenant_email_idx", Fields: []string{"email"}}, TableName: "users"},
				},
			},
		},
		{
			name: "constraint-based unique indexes should be ignored",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Constraints: []catalog.Constraint{
					{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
					{Name: "tenants_name_key", TableName: "tenants", Type: "UNIQUE", ColumnNames: []string{"name"}},
					{Name: "products_sku_code_key", TableName: "products", Type: "UNIQUE", ColumnNames: []string{"sku", "code"}},
				},
				Indexes: []catalog.Index{
					{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
					{Name: "tenants_name_key", TableName: "tenants", Columns: []string{"name"}, IsPrimary: false, IsUnique: true},
					{Name: "products_sku_code_key", TableName: "products", Columns: []string{"sku", "code"}, IsPrimary: false, IsUnique: true},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "custom-named unique constraint backing indexes should be ignored",
			desired: &schemamodel.Database{
				Indexes: make([]schemamodel.Index, 0),
			},
			database: &catalog.Database{
				Constraints: []catalog.Constraint{
					{Name: "ptah_constraint_unique", TableName: "ptah_constraint_drift", Type: "UNIQUE", ColumnNames: []string{"sku", "region"}},
				},
				Indexes: []catalog.Index{
					{
						Name:      "ptah_constraint_unique",
						TableName: "ptah_constraint_drift",
						Columns:   []string{"sku", "region"},
						IsUnique:  true,
					},
				},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "mixed constraint-based and explicitly defined unique indexes",
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_custom_unique", TableName: "users", Fields: []string{"custom_field"}, Unique: true},
					{Name: "tenants_slug_idx", TableName: "tenants"},
				},
			},
			database: &catalog.Database{
				Constraints: []catalog.Constraint{
					{Name: "users_email_key", TableName: "users", Type: "UNIQUE", ColumnNames: []string{"email"}},
					{Name: "tenants_name_key", TableName: "tenants", Type: "UNIQUE", ColumnNames: []string{"name"}},
				},
				Indexes: []catalog.Index{
					// Constraint-based (should be ignored)
					{Name: "users_email_key", TableName: "users", Columns: []string{"email"}, IsPrimary: false, IsUnique: true},
					{Name: "tenants_name_key", TableName: "tenants", Columns: []string{"name"}, IsPrimary: false, IsUnique: true},
					// Explicitly defined (should be compared)
					{Name: "idx_users_custom_unique", TableName: "users", Columns: []string{"custom_field"}, IsPrimary: false, IsUnique: true},
					// Missing: tenants_slug_idx
				},
			},
			expected: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{Name: "tenants_slug_idx", Fields: []string{"email"}}, TableName: "tenants"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).indexes(tt.desired, tt.database, diff)

			c.Assert(diff.IndexAdditions(), qt.DeepEquals, tt.expected.IndexAdditions())
			c.Assert(diff.IndexesRemoved, qt.DeepEquals, tt.expected.IndexesRemoved)
		})
	}
}

func TestColumns_EdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		genCol   schemamodel.Field
		dbCol    catalog.Column
		expected difftypes.ColumnDiff
	}{
		{
			name: "UDT name takes precedence over data type",
			genCol: schemamodel.Field{
				Name: "status",
				Type: "status_enum",
			},
			dbCol: catalog.Column{
				Name:     "status",
				DataType: "USER-DEFINED",
				UDTName:  "status_enum",
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "status",
				Changes:    make(map[string]string),
			},
		},
		{
			name: "null column default vs empty string",
			genCol: schemamodel.Field{
				Name:    "description",
				Type:    "TEXT",
				Default: "",
			},
			dbCol: catalog.Column{
				Name:          "description",
				DataType:      "TEXT",
				ColumnDefault: nil, // NULL default
			},
			expected: difftypes.ColumnDiff{
				ColumnName: "description",
				Changes:    make(map[string]string), // Both should normalize to empty
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).column(c, tt.genCol, tt.dbCol)

			c.Assert(result.ColumnName, qt.Equals, tt.expected.ColumnName)
			c.Assert(result.Changes, qt.HasLen, len(tt.expected.Changes))
			for key, expectedValue := range tt.expected.Changes {
				c.Assert(result.Changes[key], qt.Equals, expectedValue)
			}
		})
	}
}

// A comparison that names no target has no rule for what SERIAL makes of a
// column, so the default the database holds says nothing about the declaration.
func TestColumns_SerialIgnoresADefaultWithoutATarget(t *testing.T) {
	c := qt.New(t)

	result := on(c, "").column(c, schemamodel.Field{Name: "id", Type: "SERIAL", Primary: true}, catalog.Column{
		Name: "id", DataType: "integer", IsPrimaryKey: true, ColumnDefault: new("nextval('seq'::regclass)"),
	})

	c.Assert(result.Changes, qt.HasLen, 0)
}

func TestTableColumns_EdgeCases(t *testing.T) {
	c := qt.New(t)

	// Test with column modifications
	genTable := schemamodel.Table{StructName: "User", Name: "users"}
	dbTable := catalog.Table{
		Name: "users",
		Columns: []catalog.Column{
			{Name: "id", DataType: "integer", IsPrimaryKey: true, IsAutoIncrement: true, ColumnDefault: new("nextval('users_id_seq'::regclass)")},
			{Name: "name", DataType: "VARCHAR(100)", IsNullable: "YES"},
		},
	}

	desired := &schemamodel.Database{
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "User", Name: "name", Type: "VARCHAR(255)", Nullable: false}, // Type and nullable change
		},
		EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
	}

	result := on(c, platform.Postgres).table(c, genTable, dbTable, desired)

	c.Assert(result.TableName, qt.Equals, "users")
	c.Assert(result.ColumnsModified, qt.HasLen, 1)
	c.Assert(result.ColumnsModified[0].ColumnName, qt.Equals, "name")
	c.Assert(result.ColumnsModified[0].Changes, qt.HasLen, 2) // nullable tightens and the varchar length widens 100 -> 255
	c.Assert(result.ColumnsModified[0].Changes["nullable"], qt.Equals, "true -> false")
	c.Assert(result.ColumnsModified[0].Changes["type"], qt.Equals, "VARCHAR(100) -> VARCHAR(255)")
}

func TestTablesAndColumns_SortingConsistency(t *testing.T) {
	c := qt.New(t)

	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "zebra_table"},
			{StructName: "Post", Name: "alpha_table"},
		},
		Fields:         make([]schemamodel.Field, 0),
		EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
	}

	database := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "zebra_old_table"},
			{Name: "alpha_old_table"},
		},
	}

	diff := &difftypes.SchemaDiff{}
	on(c, platform.Postgres).tables(c, desired, database, diff)

	// Check that results are sorted alphabetically
	c.Assert(diff.TablesAdded.Names(), qt.DeepEquals, []string{"alpha_table", "zebra_table"})
	c.Assert(diff.TablesRemoved.Names(), qt.DeepEquals, []string{"alpha_old_table", "zebra_old_table"})
}

func TestTablesAndColumns_UsesSchemaQualifiedTableIdentity(t *testing.T) {
	c := qt.New(t)

	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "AuthUser", Name: "users", Schema: "auth"},
			{StructName: "BillingUser", Name: "users", Schema: "billing"},
		},
		Fields: []schemamodel.Field{
			{StructName: "AuthUser", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "BillingUser", Name: "id", Type: "INTEGER", Primary: true},
		},
		EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
	}
	database := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name:   "users",
				Schema: "auth",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
				},
			},
		},
	}

	diff := &difftypes.SchemaDiff{}
	on(c, platform.Postgres).tables(c, desired, database, diff)

	c.Assert(diff.TablesAdded.Names(), qt.DeepEquals, []string{"billing.users"})
	c.Assert(diff.TablesRemoved.Names(), qt.HasLen, 0)
	c.Assert(diff.TablesModified, qt.HasLen, 0)
}

func TestTablesAndColumns_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "new table added",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "User", Name: "users"},
				},
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			database: &catalog.Database{
				Tables: make([]catalog.Table, 0),
			},
			expected: &difftypes.SchemaDiff{
				TablesAdded: difftypes.TableChanges{{Name: "users"}},
			},
		},
		{
			name: "table removed",
			desired: &schemamodel.Database{
				Tables:         make([]schemamodel.Table, 0),
				Fields:         make([]schemamodel.Field, 0),
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			database: &catalog.Database{
				Tables: []catalog.Table{
					{Name: "old_table"},
				},
			},
			expected: &difftypes.SchemaDiff{
				TablesRemoved: difftypes.TableRemovals{{Name: "old_table"}},
			},
		},
		{
			name: "table modified - column added",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "User", Name: "users"},
				},
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
					{StructName: "User", Name: "email", Type: "VARCHAR(255)", Nullable: false},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			database: &catalog.Database{
				Tables: []catalog.Table{
					{
						Name: "users",
						Columns: []catalog.Column{
							{Name: "id", DataType: "integer", IsPrimaryKey: true},
						},
					},
				},
			},
			expected: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{
					{
						TableName:    "users",
						ColumnsAdded: difftypes.ColumnChanges{{StructName: "User", Name: "email", Type: "VARCHAR(255)", Nullable: false}},
					},
				},
			},
		},
		{
			name: "multiple changes",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "User", Name: "users"},
					{StructName: "Post", Name: "posts"},
				},
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
					{StructName: "Post", Name: "id", Type: "SERIAL", Primary: true},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			database: &catalog.Database{
				Tables: []catalog.Table{
					{
						Name: "users",
						Columns: []catalog.Column{
							{Name: "id", DataType: "integer", IsPrimaryKey: true},
							{Name: "legacy_field", DataType: "varchar"},
						},
					},
					{Name: "old_table"},
				},
			},
			expected: &difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{{Name: "posts"}},
				TablesRemoved: difftypes.TableRemovals{{Name: "old_table"}},
				TablesModified: []difftypes.TableDiff{
					{
						TableName:      "users",
						ColumnsRemoved: difftypes.ColumnChanges{{Name: "legacy_field", Type: "varchar"}},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).tables(c, tt.desired, tt.database, diff)

			// The names rather than the whole creations: these rows are about
			// WHICH tables the comparison reports, and the bundle each one
			// carries has its own test (stokaro/ptah#2315).
			c.Assert(diff.TablesAdded.Names(), qt.DeepEquals, tt.expected.TablesAdded.Names())
			c.Assert(diff.TablesRemoved.Names(), qt.DeepEquals, tt.expected.TablesRemoved.Names())
			c.Assert(diff.TablesModified, qt.HasLen, len(tt.expected.TablesModified))

			for i, expectedTableDiff := range tt.expected.TablesModified {
				c.Assert(diff.TablesModified[i].TableName, qt.Equals, expectedTableDiff.TableName)
				c.Assert(diff.TablesModified[i].ColumnsAdded.Names(), qt.DeepEquals, expectedTableDiff.ColumnsAdded.Names())
				c.Assert(diff.TablesModified[i].ColumnsRemoved.Names(), qt.DeepEquals, expectedTableDiff.ColumnsRemoved.Names())
			}
		})
	}
}

func TestTablesAndColumns_UnhappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
	}{
		{
			name: "empty schemas",
			desired: &schemamodel.Database{
				Tables:         make([]schemamodel.Table, 0),
				Fields:         make([]schemamodel.Field, 0),
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			database: &catalog.Database{
				Tables: make([]catalog.Table, 0),
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			name: "nil embedded fields",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "User", Name: "users"},
				},
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
				},
				EmbeddedFields: nil,
			},
			database: &catalog.Database{
				Tables: make([]catalog.Table, 0),
			},
			expected: &difftypes.SchemaDiff{
				TablesAdded: difftypes.TableChanges{{Name: "users"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).tables(c, tt.desired, tt.database, diff)

			// The names rather than the whole creations: these rows are about
			// WHICH tables the comparison reports, and the bundle each one
			// carries has its own test (stokaro/ptah#2315).
			c.Assert(diff.TablesAdded.Names(), qt.DeepEquals, tt.expected.TablesAdded.Names())
			c.Assert(diff.TablesRemoved.Names(), qt.DeepEquals, tt.expected.TablesRemoved.Names())
			c.Assert(diff.TablesModified, qt.HasLen, len(tt.expected.TablesModified))
		})
	}
}

func TestTableColumns_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		genTable schemamodel.Table
		dbTable  catalog.Table
		desired  *schemamodel.Database
		expected difftypes.TableDiff
	}{
		{
			name:     "column added",
			genTable: schemamodel.Table{StructName: "User", Name: "users"},
			dbTable: catalog.Table{
				Name: "users",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer", IsPrimaryKey: true},
				},
			},
			desired: &schemamodel.Database{
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
					{StructName: "User", Name: "email", Type: "VARCHAR(255)", Nullable: false},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			expected: difftypes.TableDiff{
				TableName:    "users",
				ColumnsAdded: difftypes.ColumnChanges{{StructName: "User", Name: "email", Type: "VARCHAR(255)", Nullable: false}},
			},
		},
		{
			name:     "column removed",
			genTable: schemamodel.Table{StructName: "User", Name: "users"},
			dbTable: catalog.Table{
				Name: "users",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer", IsPrimaryKey: true},
					{Name: "legacy_field", DataType: "varchar"},
				},
			},
			desired: &schemamodel.Database{
				Fields: []schemamodel.Field{
					{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
				},
				EmbeddedFields: make([]schemamodel.EmbeddedField, 0),
			},
			expected: difftypes.TableDiff{
				TableName:      "users",
				ColumnsRemoved: difftypes.ColumnChanges{{Name: "legacy_field", Type: "varchar"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := on(c, platform.Postgres).table(c, tt.genTable, tt.dbTable, tt.desired)

			c.Assert(result.TableName, qt.Equals, tt.expected.TableName)
			// Compared by name: these rows are about WHICH columns the
			// comparison reports, and the definitions each one carries are
			// covered where they are rendered (stokaro/ptah#2315).
			c.Assert(result.ColumnsAdded.Names(), qt.DeepEquals, tt.expected.ColumnsAdded.Names())
			c.Assert(result.ColumnsRemoved.Names(), qt.DeepEquals, tt.expected.ColumnsRemoved.Names())
		})
	}
}

func TestTableColumns_WithEmbeddedFields(t *testing.T) {
	c := qt.New(t)

	genTable := schemamodel.Table{StructName: "User", Name: "users"}
	dbTable := catalog.Table{
		Name: "users",
		Columns: []catalog.Column{
			{Name: "id", DataType: "integer", IsPrimaryKey: true},
		},
	}

	desired := &schemamodel.Database{
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "Timestamps", Name: "created_at", Type: "TIMESTAMP", Nullable: false},
			{StructName: "Timestamps", Name: "updated_at", Type: "TIMESTAMP", Nullable: false},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{
				StructName:       "User",
				Mode:             "inline",
				EmbeddedTypeName: "Timestamps",
			},
		},
	}

	result := on(c, platform.Postgres).table(c, genTable, dbTable, desired)

	c.Assert(result.TableName, qt.Equals, "users")
	c.Assert(result.ColumnsAdded.Names(), qt.DeepEquals, []string{"created_at", "updated_at"})
}
