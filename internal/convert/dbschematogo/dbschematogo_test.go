package dbschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/convert/dbschematogo"
)

// extensionRead is a PostgreSQL read whose extensions are the extension
// owner's observations, keyed by name.
func extensionRead(db *catalog.Database, extensions map[string]pgextension.ObservedExtension) *catalog.Database {
	objects := make([]schemaext.Object, 0, len(extensions))
	for name, extension := range extensions {
		objects = append(objects, must.Must(pgextension.ObservedObject(pgextension.Ref(name), extension)))
	}
	db.FeatureObjects = must.Must(schemaext.NewObjects(objects...))
	db.FeatureCoverage = must.Must(pgextension.CompleteCoverage(schemaext.Observed))
	return db
}

// convertedExtensions is the declaration the conversion made of each
// extension, keyed by name.
func convertedExtensions(db *schemamodel.Database) map[string]pgextension.DesiredExtension {
	declared := make(map[string]pgextension.DesiredExtension)
	for _, object := range must.Must(db.FeatureObjects.All()) {
		if extension, ok := object.Value.(*pgextension.DesiredExtension); ok {
			declared[pgextension.Name(object.Ref)] = *extension
		}
	}
	return declared
}

// TestConvertDBSchemaToGoSchema_Extensions pins the declaration a read
// extension becomes: its schema, version and comment as read, guarded by IF
// NOT EXISTS so a rollback that recreates it does not fail on a server that
// still has it.
func TestConvertDBSchemaToGoSchema_Extensions(t *testing.T) {
	tests := []struct {
		name     string
		read     map[string]pgextension.ObservedExtension
		expected map[string]pgextension.DesiredExtension
	}{
		{
			name:     "single extension without comment",
			read:     map[string]pgextension.ObservedExtension{"pg_trgm": {Schema: "public", Version: "1.6"}},
			expected: map[string]pgextension.DesiredExtension{"pg_trgm": {Schema: "public", Version: "1.6", IfNotExists: true}},
		},
		{
			name: "single extension with comment",
			read: map[string]pgextension.ObservedExtension{"postgis": {Schema: "public", Version: "3.0", Comment: new("Geographic data support")}},
			expected: map[string]pgextension.DesiredExtension{
				"postgis": {Schema: "public", Version: "3.0", IfNotExists: true, Comment: "Geographic data support"},
			},
		},
		{
			name: "multiple extensions",
			read: map[string]pgextension.ObservedExtension{
				"pg_trgm":   {Schema: "public", Version: "1.6"},
				"btree_gin": {Schema: "public", Version: "1.3", Comment: new("Enable GIN indexes on btree types")},
			},
			expected: map[string]pgextension.DesiredExtension{
				"pg_trgm":   {Schema: "public", Version: "1.6", IfNotExists: true},
				"btree_gin": {Schema: "public", Version: "1.3", IfNotExists: true, Comment: "Enable GIN indexes on btree types"},
			},
		},
		{
			name:     "no extensions",
			read:     make(map[string]pgextension.ObservedExtension),
			expected: make(map[string]pgextension.DesiredExtension),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), extensionRead(&catalog.Database{}, tt.read), "postgres", must.Must(builtin.New())))

			c.Assert(convertedExtensions(result), qt.DeepEquals, tt.expected)
		})
	}
}

func TestConvertDBSchemaToGoSchema_ExtensionsWithOtherElements(t *testing.T) {
	c := qt.New(t)

	// Test that extensions are properly converted alongside other schema elements
	dbSchema := extensionRead(&catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "users",
				Columns: []catalog.Column{
					{
						Name:     "id",
						DataType: "integer",
					},
				},
			},
		},
		Enums: []catalog.Enum{
			{
				Name:   "status_type",
				Values: []string{"active", "inactive"},
			},
		},
	}, map[string]pgextension.ObservedExtension{"pg_trgm": {Schema: "public", Version: "1.6"}})

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	// Verify extensions are converted
	c.Assert(convertedExtensions(result), qt.DeepEquals, map[string]pgextension.DesiredExtension{
		"pg_trgm": {Schema: "public", Version: "1.6", IfNotExists: true},
	})

	// Verify other elements are also converted
	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Name, qt.Equals, "users")
	c.Assert(result.Enums, qt.HasLen, 1)
	c.Assert(result.Enums[0].Name, qt.Equals, "status_type")
}

func TestConvertDBSchemaToGoSchema_Schemas(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Schemas: []catalog.Schema{
			{Name: "auth", Comment: "Authentication objects"},
			{Name: "billing", Charset: "utf8mb4", Collate: "utf8mb4_0900_ai_ci"},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Schemas, qt.DeepEquals, []schemamodel.Schema{
		{Name: "auth", Comment: "Authentication objects"},
		{Name: "billing", Charset: "utf8mb4", Collate: "utf8mb4_0900_ai_ci"},
	})
}

func TestConvertDBSchemaToGoSchema_GeneratedColumns(t *testing.T) {
	c := qt.New(t)
	expression := "lower(name)"
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "users",
				Columns: []catalog.Column{
					{
						Name:                "slug",
						DataType:            "text",
						GeneratedExpression: &expression,
						GeneratedKind:       "STORED",
					},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 1)
	c.Assert(result.Fields[0].GeneratedExpression, qt.Equals, "lower(name)")
	c.Assert(result.Fields[0].GeneratedKind, qt.Equals, "STORED")
}

func TestConvertDBSchemaToGoSchema_PostgresUserDefinedColumnUsesUDTName(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "products",
				Columns: []catalog.Column{
					{
						Name:     "status",
						DataType: "USER-DEFINED",
						UDTName:  "enum_product_status",
					},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 1)
	c.Assert(result.Fields[0].Type, qt.Equals, "enum_product_status")
}

// A PostgreSQL array column reaches the converter as the bare category "ARRAY"
// -- information_schema carries no element type for one, and no length either
// -- so the reader asks the server directly and the converter has to prefer
// that answer (stokaro/ptah#1138).
//
// The rows are the three ways this can go wrong, and the last one is why the
// obvious narrow fix is not enough: reconstructing the type from UDTName yields
// "varchar[]" from a "varchar(100)[]" column, which parses and plans and is
// still the wrong type.
func TestConvertDBSchemaToGoSchema_PostgresArrayColumnUsesTheServerSpelling(t *testing.T) {
	tests := []struct {
		name     string
		column   catalog.Column
		wantType string
	}{
		{
			name: "a sized element type keeps its length",
			column: catalog.Column{
				Name:          "records",
				DataType:      "ARRAY",
				UDTName:       "_varchar",
				FormattedType: "character varying(100)[]",
			},
			wantType: "character varying(100)[]",
		},
		{
			name: "an unsized element type",
			column: catalog.Column{
				Name:          "tags",
				DataType:      "ARRAY",
				UDTName:       "_text",
				FormattedType: "text[]",
			},
			wantType: "text[]",
		},
		{
			name: "an enum element type is spelled by its own name",
			column: catalog.Column{
				Name:          "statuses",
				DataType:      "ARRAY",
				UDTName:       "_status",
				FormattedType: "status[]",
			},
			wantType: "status[]",
		},
		{
			name: "a column the server did not have to spell is untouched",
			column: catalog.Column{
				Name:               "title",
				DataType:           "character varying",
				CharacterMaxLength: new(64),
			},
			wantType: "VARCHAR(64)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbSchema := &catalog.Database{
				Tables: []catalog.Table{{Name: "logs", Columns: []catalog.Column{test.column}}},
			}

			result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

			c.Assert(result.Fields, qt.HasLen, 1)
			c.Assert(result.Fields[0].Type, qt.Equals, test.wantType)
		})
	}
}

// A PostgreSQL domain is reported by information_schema under its BASE type, so
// a converter that branches on the base decides a domain's fate by it: one over
// a built-in base survives, one over a user-defined base is flattened to that
// base and the CHECK it carries goes with it (stokaro/ptah#1138).
//
// The catalog rows are copied from PostgreSQL 17, one cluster, four columns:
//
//	column      data_type      udt_name   domain_name   format_type
//	c_domain    integer        int4       positive_int  positive_int
//	c_point3d   USER-DEFINED   cube       point3d       point3d
//	c_tags      ARRAY          _text      tags          tags
//	c_cube      USER-DEFINED   cube       (null)        (not read)
//
// The reader fills FormattedType for the first three and leaves it empty for
// the fourth, which is what keeps the last row a control rather than a
// duplicate: an ordinary user-defined column is not a domain and must still be
// named by UDTName.
func TestConvertDBSchemaToGoSchema_PostgresDomainColumnKeepsTheDomain(t *testing.T) {
	tests := []struct {
		name     string
		column   catalog.Column
		wantType string
	}{
		{
			name: "a domain over a built-in base",
			column: catalog.Column{
				Name:          "c_domain",
				DataType:      "integer",
				UDTName:       "int4",
				FormattedType: "positive_int",
			},
			wantType: "positive_int",
		},
		{
			name: "a domain over a user-defined base",
			column: catalog.Column{
				Name:          "c_point3d",
				DataType:      "USER-DEFINED",
				UDTName:       "cube",
				FormattedType: "point3d",
			},
			wantType: "point3d",
		},
		{
			name: "a domain over an array",
			column: catalog.Column{
				Name:          "c_tags",
				DataType:      "ARRAY",
				UDTName:       "_text",
				FormattedType: "tags",
			},
			wantType: "tags",
		},
		{
			name: "a user-defined column that is not a domain still uses UDTName",
			column: catalog.Column{
				Name:     "c_cube",
				DataType: "USER-DEFINED",
				UDTName:  "cube",
			},
			wantType: "cube",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbSchema := &catalog.Database{
				Tables: []catalog.Table{{Name: "scalars", Columns: []catalog.Column{test.column}}},
			}

			result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

			c.Assert(result.Fields, qt.HasLen, 1)
			c.Assert(result.Fields[0].Type, qt.Equals, test.wantType)
		})
	}
}

// TestConvertDBSchemaToGoSchema_PostgresDomainColumnKeepsItsDomain pins the
// desired-state side of stokaro/ptah#1242.
//
// information_schema reports a domain column's BASE type in data_type and puts
// the domain in domain_name, so a conversion that trusts data_type rebuilds the
// column as `integer` and drops every constraint the domain carries. Measured
// on the pinned community binary v1.3.0 against PostgreSQL 17.10, the binary
// reports `type = sql("positive")` for such a column.
//
// The SERIAL row is the case where two rules meet. A domain column that also
// draws from an owned sequence satisfies the SERIAL detection -- data_type is
// the domain's base type and pg_get_serial_sequence answers -- and SERIAL only
// ever builds an integer column, so the shorthand would silently undo the
// domain. The domain wins, and the sequence default it was folding away is
// carried explicitly instead.
//
// The enum, composite and range rows are the shape where a domain does NOT put
// its base type in data_type. When the base type is itself user-defined the
// catalog reports data_type = 'USER-DEFINED' with udt_name naming the BASE type
// -- measured on PostgreSQL 17.10, `c d_enum` where `CREATE DOMAIN d_enum AS
// color` reads back as data_type 'USER-DEFINED', udt_name 'color', domain_name
// 'd_enum', format_type 'd_enum'. Answering udt_name there rebuilds the column
// as the bare enum and drops the domain's CHECK, which is the same loss the
// `positive` rows above pin, on the branch that reaches USER-DEFINED first.
// TestConvertDBSchemaToGoSchema_PostgresUserDefinedColumnUsesUDTName is the
// control: a USER-DEFINED column with no domain still answers with udt_name.
func TestConvertDBSchemaToGoSchema_PostgresDomainColumnKeepsItsDomain(t *testing.T) {
	nextval := "nextval('s'::regclass)"

	tests := []struct {
		name            string
		column          catalog.Column
		wantType        string
		wantDefaultExpr string
	}{
		{
			name: "domain column keeps the domain, not its base type",
			column: catalog.Column{
				Name:          "qty",
				DataType:      "integer",
				UDTName:       "int4",
				FormattedType: "positive",
				DomainName:    "positive",
			},
			wantType: "positive",
		},
		{
			name: "a domain outside the search path keeps its qualifier",
			column: catalog.Column{
				Name:          "qty",
				DataType:      "integer",
				UDTName:       "int4",
				FormattedType: "doms.positive",
				DomainName:    "positive",
			},
			wantType: "doms.positive",
		},
		{
			name: "a domain column drawing from a sequence is not a SERIAL",
			column: catalog.Column{
				Name:            "id",
				DataType:        "integer",
				UDTName:         "int4",
				FormattedType:   "positive",
				DomainName:      "positive",
				ColumnDefault:   &nextval,
				IsAutoIncrement: true,
			},
			wantType:        "positive",
			wantDefaultExpr: nextval,
		},
		{
			name: "a domain over an enum keeps the domain, not the enum",
			column: catalog.Column{
				Name:          "c",
				DataType:      "USER-DEFINED",
				UDTName:       "color",
				FormattedType: "d_enum",
				DomainName:    "d_enum",
			},
			wantType: "d_enum",
		},
		{
			name: "a domain over a composite type keeps the domain",
			column: catalog.Column{
				Name:          "a",
				DataType:      "USER-DEFINED",
				UDTName:       "addr",
				FormattedType: "d_comp",
				DomainName:    "d_comp",
			},
			wantType: "d_comp",
		},
		{
			name: "a domain over a range type keeps the domain",
			column: catalog.Column{
				Name:          "r",
				DataType:      "USER-DEFINED",
				UDTName:       "myrange",
				FormattedType: "d_range",
				DomainName:    "d_range",
			},
			wantType: "d_range",
		},
		{
			name: "a domain over an enum outside the search path keeps its qualifier",
			column: catalog.Column{
				Name:          "c",
				DataType:      "USER-DEFINED",
				UDTName:       "color",
				FormattedType: "doms.d_enum",
				DomainName:    "d_enum",
			},
			wantType: "doms.d_enum",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbSchema := &catalog.Database{
				Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{test.column}}},
			}

			result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

			c.Assert(result.Fields, qt.HasLen, 1)
			c.Assert(result.Fields[0].Type, qt.Equals, test.wantType)
			c.Assert(result.Fields[0].DefaultExpr, qt.Equals, test.wantDefaultExpr)
		})
	}
}

// TestConvertDBSchemaToGoSchema_SerialDetectionSurvivesTheDomainRule is the
// control for the SERIAL row above: a plain integer column with the same
// sequence default must still be written back as the SERIAL shorthand, with the
// default folded into it rather than restated.
func TestConvertDBSchemaToGoSchema_SerialDetectionSurvivesTheDomainRule(t *testing.T) {
	c := qt.New(t)
	nextval := "nextval('t_id_seq'::regclass)"

	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{{
			Name:            "id",
			DataType:        "integer",
			UDTName:         "int4",
			ColumnDefault:   &nextval,
			IsAutoIncrement: true,
		}}}},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 1)
	c.Assert(result.Fields[0].Type, qt.Equals, "SERIAL")
	c.Assert(result.Fields[0].DefaultExpr, qt.Equals, "")
}

func TestConvertDBSchemaToGoSchema_SchemaQualifiedObjectOwnersUseTableStructName(t *testing.T) {
	c := qt.New(t)
	checkClause := "tenant_id > 0"
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Schema: "tenant_a",
				Name:   "orders",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer"},
				},
			},
		},
		Indexes: []catalog.Index{
			{
				Schema:    "tenant_a",
				TableName: "orders",
				Name:      "idx_orders_id",
				Columns:   []string{"id"},
			},
			{
				Schema:    "tenant_a",
				TableName: "orders",
				Name:      "orders_id_unique",
				Columns:   []string{"id"},
				IsUnique:  true,
			},
		},
		Constraints: []catalog.Constraint{
			{
				Schema:      "tenant_a",
				TableName:   "orders",
				Name:        "orders_tenant_check",
				Type:        "CHECK",
				CheckClause: &checkClause,
			},
			{
				Schema:    "tenant_a",
				TableName: "orders",
				Name:      "orders_id_not_null",
				Type:      "CHECK",
			},
			{
				Schema:    "tenant_a",
				TableName: "orders",
				Name:      "orders_id_unique",
				Type:      "UNIQUE",
				ColumnNames: []string{
					"id",
				},
			},
		},
		RLSPolicies: []catalog.RLSPolicy{
			{
				Name:            "orders_tenant_policy",
				Table:           "tenant_a.orders",
				PolicyFor:       "ALL",
				ToRoles:         "PUBLIC",
				UsingExpression: "tenant_id > 0",
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].StructName, qt.Equals, "Orders")
	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].StructName, qt.Equals, "Orders")
	c.Assert(result.Indexes[0].Name, qt.Equals, "idx_orders_id")
	// Two, and the second is the point of the fixture's UNIQUE row: the name
	// `orders_id_unique` is not one PostgreSQL would have generated -- that
	// would be `orders_id_key` -- so it is a name somebody chose and the
	// description keeps it. Dropping it leaves the column's `unique = true`
	// carrying the constraint without its name (stokaro/ptah#2102).
	c.Assert(result.Constraints, qt.HasLen, 2)
	c.Assert(result.Constraints[0].StructName, qt.Equals, "Orders")
	c.Assert(result.Constraints[0].Name, qt.Equals, "orders_tenant_check")
	c.Assert(result.Constraints[1].Name, qt.Equals, "orders_id_unique")
	c.Assert(result.Constraints[1].StructName, qt.Equals, "Orders")
	c.Assert(result.RLSPolicies, qt.HasLen, 1)
	c.Assert(result.RLSPolicies[0].StructName, qt.Equals, "Orders")
}

func TestConvertDBSchemaToGoSchema_DuplicateTableNamesUseSchemaQualifiedStructNames(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Schema: "auth",
				Name:   "users",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer"},
					{Name: "email", DataType: "text"},
				},
			},
			{
				Schema: "billing",
				Name:   "users",
				Columns: []catalog.Column{
					{Name: "id", DataType: "integer"},
					{Name: "external_id", DataType: "text"},
				},
			},
		},
		Indexes: []catalog.Index{
			{Schema: "auth", TableName: "users", Name: "users_email_key", Columns: []string{"email"}, IsUnique: true},
			{Schema: "billing", TableName: "users", Name: "users_external_id_key", Columns: []string{"external_id"}, IsUnique: true},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Tables, qt.DeepEquals, []schemamodel.Table{
		{StructName: "AuthUsers", Schema: "auth", Name: "users"},
		{StructName: "BillingUsers", Schema: "billing", Name: "users"},
	})
	c.Assert(result.Fields, qt.DeepEquals, []schemamodel.Field{
		{StructName: "AuthUsers", FieldName: "Id", Name: "id", Type: "integer", Nullable: false},
		{StructName: "AuthUsers", FieldName: "Email", Name: "email", Type: "text", Nullable: false},
		{StructName: "BillingUsers", FieldName: "Id", Name: "id", Type: "integer", Nullable: false},
		{StructName: "BillingUsers", FieldName: "ExternalId", Name: "external_id", Type: "text", Nullable: false},
	})
	c.Assert(result.Indexes, qt.DeepEquals, []schemamodel.Index{
		{StructName: "AuthUsers", Name: "users_email_key", TableName: "auth.users", Fields: []string{"email"}, Unique: true},
		{StructName: "BillingUsers", Name: "users_external_id_key", TableName: "billing.users", Fields: []string{"external_id"}, Unique: true},
	})
}

func TestConvertDBSchemaToGoSchema_PreservesIndexPartDirection(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "dbo", Name: "users"},
		},
		Indexes: []catalog.Index{
			{
				Schema:    "dbo",
				TableName: "users",
				Name:      "idx_users_lookup",
				Columns:   []string{"email", "status"},
				Parts: []catalog.IndexPart{
					{Name: "email", Desc: true},
					{Name: "status"},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].Fields, qt.DeepEquals, []string{"email", "status"})
	c.Assert(result.Indexes[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{
		{Name: "email", Desc: true},
		{Name: "status"},
	})
}

func TestConvertDBSchemaToGoSchema_PreservesIndexPartExpression(t *testing.T) {
	c := qt.New(t)
	// An expression key must arrive in the model as an expression. Dropping it
	// into Name makes the renderer quote it, and CREATE INDEX ... ("lower(name)")
	// is rejected by PostgreSQL with `column "lower(name)" does not exist`.
	// See #1242.
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "public", Name: "users"},
		},
		Indexes: []catalog.Index{
			{
				Schema:    "public",
				TableName: "users",
				Name:      "idx_users_lower_name",
				Columns:   []string{"tenant_id", "lower(name)"},
				Parts: []catalog.IndexPart{
					{Name: "tenant_id"},
					{Expr: "lower(name)"},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{
		{Name: "tenant_id"},
		{Expr: "lower(name)"},
	})
}

// TestConvertDBSchemaToGoSchema_PreservesImplicitExtensionRequirements pins the
// one edge in the model that no text carries.
//
// The reader resolves an index's operator classes and access method against
// pg_depend because PostgreSQL prints neither when the class is the default for
// its type: a GIN index over an integer column needs btree_gin and says so
// nowhere. Dropping the answer here loses it just as completely as never asking
// (stokaro/ptah#1286).
//
// The exclusion constraint is the second half. Its backing index is skipped
// above so the constraint renders once, and the requirement it carries has to
// arrive on the constraint or it goes with the index that was skipped.
func TestConvertDBSchemaToGoSchema_PreservesImplicitExtensionRequirements(t *testing.T) {
	c := qt.New(t)
	ref := pgtable.ExclusionRef("public.booking", "booking_room_during_excl", identifier.ForDialect("postgres"))
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{Schema: "public", Name: "booking"}},
		Indexes: []catalog.Index{
			{
				Schema:    "public",
				TableName: "booking",
				Name:      "booking_room_gin",
				Columns:   []string{"room"},
				Method:    "gin",
				Requires:  []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gin"))},
			},
			{
				Schema:    "public",
				TableName: "booking",
				Name:      "booking_room_during_excl",
				ManagedBy: ref,
				Columns:   []string{"room", "during"},
				Method:    "gist",
				Requires:  []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gist"))},
			},
		},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: ref, Value: &pgtable.ObservedExclusion{
				UsingMethod: "gist", Elements: "room WITH =, during WITH &&",
				Dependencies: []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gist"))},
			},
		})),
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].Name, qt.Equals, "booking_room_gin")
	c.Assert(result.Indexes[0].Requires, qt.DeepEquals, []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gin"))})
	c.Assert(result.Constraints, qt.HasLen, 0)
	objects, err := result.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Value.(*pgtable.DesiredExclusion).Dependencies, qt.DeepEquals, []objectidentity.ID{pgextension.Subject(pgextension.Ref("btree_gist"))},
		qt.Commentf("the constraint-backed index is dropped here, so its requirement rides the constraint"))
}

func TestConvertDBSchemaToGoSchema_DBDefaultExpression(t *testing.T) {
	c := qt.New(t)
	statusDefault := "'draft'::enum_product_status"
	nameDefault := "'unnamed'"
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "products",
				Columns: []catalog.Column{
					{
						Name:          "status",
						DataType:      "USER-DEFINED",
						UDTName:       "enum_product_status",
						ColumnDefault: &statusDefault,
					},
					{
						Name:          "name",
						DataType:      "text",
						ColumnDefault: &nameDefault,
					},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 2)
	c.Assert(result.Fields[0].Default, qt.Equals, "")
	c.Assert(result.Fields[0].DefaultExpr, qt.Equals, "'draft'::enum_product_status")
	c.Assert(result.Fields[1].Default, qt.Equals, "'unnamed'")
	c.Assert(result.Fields[1].DefaultExpr, qt.Equals, "")
}

func TestConvertDBSchemaToGoSchema_PostgresSequenceSemantics(t *testing.T) {
	c := qt.New(t)
	serialDefault := "nextval('items_id_seq'::regclass)"
	standaloneSequenceDefault := "nextval('shared_ids'::regclass)"
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "items",
				Columns: []catalog.Column{
					{
						Name:            "id",
						DataType:        "bigint",
						ColumnDefault:   &serialDefault,
						IsAutoIncrement: true,
					},
					{
						Name:          "external_id",
						DataType:      "bigint",
						ColumnDefault: &standaloneSequenceDefault,
					},
					{
						Name:               "identity_id",
						DataType:           "bigint",
						IdentityGeneration: "ALWAYS",
					},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 3)
	c.Assert(result.Fields[0].Type, qt.Equals, "BIGSERIAL")
	c.Assert(result.Fields[0].AutoInc, qt.IsTrue)
	c.Assert(result.Fields[0].DefaultExpr, qt.Equals, "")
	c.Assert(result.Fields[1].Type, qt.Equals, "bigint")
	c.Assert(result.Fields[1].AutoInc, qt.IsFalse)
	c.Assert(result.Fields[1].DefaultExpr, qt.Equals, standaloneSequenceDefault)
	c.Assert(result.Fields[2].Type, qt.Equals, "bigint")
	c.Assert(result.Fields[2].IdentityGeneration, qt.Equals, "ALWAYS")
}

func TestConvertDBSchemaToGoSchema_CompositeForeignKeyBecomesTableConstraint(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "orders",
				Columns: []catalog.Column{
					{Name: "tenant_id", DataType: "integer"},
					{Name: "owner_id", DataType: "integer"},
				},
			},
		},
		Constraints: []catalog.Constraint{
			{
				Name:           "fk_orders_accounts",
				TableName:      "orders",
				Type:           "FOREIGN KEY",
				ColumnName:     "tenant_id",
				ColumnNames:    []string{"tenant_id", "owner_id"},
				ForeignTable:   new("accounts"),
				ForeignColumn:  new("tenant_id"),
				ForeignColumns: []string{"tenant_id", "id"},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 2)
	for _, field := range result.Fields {
		c.Assert(field.Foreign, qt.Equals, "")
		c.Assert(field.ForeignKeyName, qt.Equals, "")
	}
	c.Assert(result.Constraints, qt.DeepEquals, []schemamodel.Constraint{{
		StructName:     "Orders",
		Name:           "fk_orders_accounts",
		Type:           "FOREIGN KEY",
		Table:          "orders",
		Columns:        []string{"tenant_id", "owner_id"},
		ForeignTable:   "accounts",
		ForeignColumn:  "tenant_id",
		ForeignColumns: []string{"tenant_id", "id"},
	}})
}

func TestConvertDBSchemaToGoSchema_TableLevelConstraintsAndSizedTypes(t *testing.T) {
	c := qt.New(t)
	varcharLen := 255
	precision := 10
	scale := 2
	checkClause := "price > 0"
	nullsDistinct := false
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{
			Name: "order_items",
			Columns: []catalog.Column{
				{Name: "tenant_id", DataType: "integer", IsPrimaryKey: true},
				{Name: "order_id", DataType: "integer", IsPrimaryKey: true},
				{Name: "sku", DataType: "character varying", CharacterMaxLength: &varcharLen},
				{Name: "price", DataType: "numeric", NumericPrecision: &precision, NumericScale: &scale},
			},
		}},
		Constraints: []catalog.Constraint{
			{
				Name:        "order_items_pkey",
				TableName:   "order_items",
				Type:        "PRIMARY KEY",
				ColumnNames: []string{"tenant_id", "order_id"},
			},
			{
				Name:           "order_items_sku_unique",
				TableName:      "order_items",
				Type:           "UNIQUE",
				ColumnNames:    []string{"tenant_id", "sku"},
				IncludeColumns: []string{"created_at"},
				NullsDistinct:  &nullsDistinct,
			},
			{
				Name:        "order_items_price_check",
				TableName:   "order_items",
				Type:        "CHECK",
				CheckClause: &checkClause,
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].PrimaryKey, qt.DeepEquals, []string{"tenant_id", "order_id"})
	c.Assert(result.Fields[0].Primary, qt.IsFalse)
	c.Assert(result.Fields[1].Primary, qt.IsFalse)
	c.Assert(result.Fields[2].Type, qt.Equals, "VARCHAR(255)")
	c.Assert(result.Fields[3].Type, qt.Equals, "NUMERIC(10,2)")
	c.Assert(result.Constraints, qt.DeepEquals, []schemamodel.Constraint{
		{
			StructName:     "OrderItems",
			Name:           "order_items_sku_unique",
			Type:           "UNIQUE",
			Table:          "order_items",
			Columns:        []string{"tenant_id", "sku"},
			IncludeColumns: []string{"created_at"},
			NullsDistinct:  &nullsDistinct,
		},
		{
			StructName:      "OrderItems",
			Name:            "order_items_price_check",
			Type:            "CHECK",
			Table:           "order_items",
			CheckExpression: "price > 0",
		},
	})
}

func TestConvertDBSchemaToGoSchema_ColumnCharsetCollate(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "users",
				Columns: []catalog.Column{
					{
						Name:     "name",
						DataType: "varchar(255)",
						Facets: must.Must(mysqlschema.WithObservedColumnSettings(schemaext.Facets{},
							mysqlschema.ColumnSettings{Charset: "hebrew"})),
						Collate:          "hebrew_general_ci",
						EffectiveCollate: "hebrew_general_ci",
					},
				},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "mysql", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 1)
	declared, found, err := schemaext.FacetAs[*mysqlschema.DesiredColumnSettings](result.Fields[0].Facets, mysqlschema.ColumnSettingsKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(*declared, qt.Equals, mysqlschema.DesiredColumnSettings{Charset: "hebrew"})
	c.Assert(result.Fields[0].Collate, qt.Equals, "hebrew_general_ci")
}

// A MySQL table's collation and the character set the read observed become
// the declaration's, so a description built from the read creates the table
// as the server holds it.
func TestConvertDBSchemaToGoSchema_TableCharsetCollate(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{
			Name:    "users",
			Charset: "latin1",
			Collate: "latin1_swedish_ci",
			Facets:  must.Must(mysqlschema.WithObservedTable(schemaext.Facets{}, "latin1")),
			Columns: []catalog.Column{{Name: "id", DataType: "int"}},
		}},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "mysql", must.Must(builtin.New())))

	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Collate, qt.Equals, "latin1_swedish_ci")
	declared, found, err := schemaext.FacetAs[*mysqlschema.DesiredTable](result.Tables[0].Facets, mysqlschema.TableKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(*declared, qt.Equals, mysqlschema.DesiredTable{Charset: "latin1"})
}

// TestConvertDBSchemaToGoSchema_InheritedColumnCollation describes a MySQL
// column that inherits its table's collation with that collation. A column
// written without the one it inherits takes the default of whatever table it
// is replayed into, which need not be the one the read observed.
func TestConvertDBSchemaToGoSchema_InheritedColumnCollation(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{
			Name:    "users",
			Collate: "utf8mb4_bin",
			Columns: []catalog.Column{{
				Name:             "name",
				DataType:         "varchar(255)",
				EffectiveCollate: "utf8mb4_bin",
			}},
		}},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "mysql", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 1)
	c.Assert(result.Fields[0].Collate, qt.Equals, "utf8mb4_bin")
}

func TestConvertDBSchemaToGoSchema_SQLiteTableOptions(t *testing.T) {
	c := qt.New(t)
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{{
			Name:   "users",
			Facets: must.Must(schemaext.NewFacets(&sqlitetable.ObservedTable{Options: sqlitetable.Options{Strict: true, WithoutRowID: true}})),
			Columns: []catalog.Column{{
				Name:         "id",
				DataType:     "TEXT",
				IsPrimaryKey: true,
			}},
		}},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "sqlite", must.Must(builtin.New())))

	c.Assert(result.Tables, qt.HasLen, 1)
	declared, found, err := schemaext.FacetAs[*sqlitetable.DesiredTable](result.Tables[0].Facets, sqlitetable.TableKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(declared.Options, qt.Equals, sqlitetable.Options{Strict: true, WithoutRowID: true})
}

func TestConvertDBSchemaToGoSchema_PreservesStructuralMemberIdentity(t *testing.T) {
	c := qt.New(t)
	foreignTable := "targets"
	foreignColumn := "id"
	dbSchema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Name: "tenant.data",
				Columns: []catalog.Column{{
					Name:     "payload.id",
					DataType: "INTEGER",
				}},
			},
			{
				Schema: "tenant.data",
				Name:   "payload",
				Columns: []catalog.Column{{
					Name:     "id",
					DataType: "INTEGER",
				}},
			},
		},
		Indexes: []catalog.Index{
			{Name: "payload.lookup", TableName: "tenant.data", Columns: []string{"payload.id"}},
			{Name: "lookup", Schema: "tenant.data", TableName: "payload", Columns: []string{"id"}},
		},
		Constraints: []catalog.Constraint{
			{
				Name:           "fk_literal",
				TableName:      "tenant.data",
				Type:           "FOREIGN KEY",
				ColumnName:     "payload.id",
				ColumnNames:    []string{"payload.id"},
				ForeignTable:   &foreignTable,
				ForeignColumn:  &foreignColumn,
				ForeignColumns: []string{"id"},
			},
			{
				Name:           "fk_qualified",
				Schema:         "tenant.data",
				TableName:      "payload",
				Type:           "FOREIGN KEY",
				ColumnName:     "id",
				ColumnNames:    []string{"id"},
				ForeignTable:   &foreignTable,
				ForeignColumn:  &foreignColumn,
				ForeignColumns: []string{"id"},
			},
			{
				Name:        "payload.lookup",
				TableName:   "tenant.data",
				Type:        "UNIQUE",
				ColumnName:  "payload.id",
				ColumnNames: []string{"payload.id"},
			},
		},
	}

	result := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), dbSchema, "postgres", must.Must(builtin.New())))

	c.Assert(result.Fields, qt.HasLen, 2)
	c.Assert(result.Fields[0].ForeignKeyName, qt.Equals, "fk_literal")
	c.Assert(result.Fields[1].ForeignKeyName, qt.Equals, "fk_qualified")
	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].TableName, qt.Equals, `"tenant.data".payload`)
	c.Assert(result.Indexes[0].Name, qt.Equals, "lookup")
}

// TestConvertDBSchemaToGoSchema_GrantsDescribeTheTargetTheSharedContractNames
// pins which field a described grant reads its target out of.
//
// A SCHEMA-typed row carries the schema in ObjectName with Schema empty, and a
// TABLE-typed row carries the schema in Schema. Reading them positionally
// produces a declaration naming the wrong object, and on ClickHouse that made
// every database-scoped grant compare unequal to the row it had just created.
func TestConvertDBSchemaToGoSchema_GrantsDescribeTheTargetTheSharedContractNames(t *testing.T) {
	tests := []struct {
		name         string
		grant        catalog.Grant
		wantOnSchema string
		wantOnTable  string
	}{
		{
			name:         "a schema grant",
			grant:        catalog.Grant{Role: "reader", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "shop"},
			wantOnSchema: "shop",
		},
		{
			name:        "a table grant",
			grant:       catalog.Grant{Role: "reader", Privilege: "SELECT", ObjectType: "TABLE", Schema: "shop", ObjectName: "orders"},
			wantOnTable: "shop.orders",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(
				t.Context(), &catalog.Database{Grants: []catalog.Grant{test.grant}},
				"postgres", must.Must(builtin.New()),
			))

			c.Assert(converted.Grants, qt.HasLen, 1)
			c.Assert(converted.Grants[0].OnSchema, qt.Equals, test.wantOnSchema)
			c.Assert(converted.Grants[0].OnTable, qt.Equals, test.wantOnTable)
		})
	}
}

// TestConvertDBSchemaToGoSchema_SequenceGrantIsNotDescribedAsATableGrant pins
// where a SEQUENCE-typed row puts its target.
//
// PostgreSQL reports a grant on a standalone sequence with object type
// SEQUENCE. The comparator keys a declared grant by the field its target sits
// in, so a sequence described under OnTable is keyed as a TABLE grant and never
// meets the SEQUENCE row it was made from: comparing a database with its own
// description plans the grant again on every run. The table row in the same
// read is the control, so the test measures the sequence arm and not the
// conversion as a whole.
func TestConvertDBSchemaToGoSchema_SequenceGrantIsNotDescribedAsATableGrant(t *testing.T) {
	c := qt.New(t)

	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), &catalog.Database{
		Grants: []catalog.Grant{
			{Role: "writer", Privilege: "USAGE", ObjectType: "SEQUENCE", Schema: "shop", ObjectName: "order_seq"},
			{Role: "writer", Privilege: "SELECT", ObjectType: "TABLE", Schema: "shop", ObjectName: "orders"},
		},
	}, "postgres", must.Must(builtin.New())))

	c.Assert(converted.Grants, qt.DeepEquals, []schemamodel.Grant{
		{Role: "writer", Privileges: []string{"USAGE"}, OnSequence: "shop.order_seq"},
		{Role: "writer", Privileges: []string{"SELECT"}, OnTable: "shop.orders"},
	})
}

// TestConvertDBSchemaToGoSchema_PartialRevokeIsNotDescribedAsAGrant pins the
// one row shape that means the OPPOSITE of a grant.
//
// ClickHouse records `GRANT SELECT ON db.* TO r; REVOKE SELECT ON db.t FROM r`
// as two rows, the second with is_partial_revoke set. Describing that second
// row as a Grant would produce a document stating the role HOLDS a privilege
// the server records it as having lost, and applying that document would grant
// it for real. The broader grant stays, because dropping it too would make a
// comparison plan a GRANT that wipes the exception out.
func TestConvertDBSchemaToGoSchema_PartialRevokeIsNotDescribedAsAGrant(t *testing.T) {
	c := qt.New(t)

	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), &catalog.Database{
		Grants: []catalog.Grant{
			{Role: "reader", Privilege: "SELECT", ObjectType: "SCHEMA", ObjectName: "shop"},
			{
				Role: "reader", Privilege: "SELECT", ObjectType: "TABLE",
				Schema: "shop", ObjectName: "orders", IsPartialRevoke: true,
			},
		},
	}, "postgres", must.Must(builtin.New())))

	c.Assert(converted.Grants, qt.HasLen, 1)
	c.Assert(converted.Grants[0].OnSchema, qt.Equals, "shop")
	c.Assert(converted.Grants[0].OnTable, qt.Equals, "")
}

func TestModelNamesPreserveMultibyteInitials(t *testing.T) {
	c := qt.New(t)
	db := &catalog.Database{Tables: []catalog.Table{
		{Name: "дом", Columns: []catalog.Column{{Name: "имя", DataType: "integer"}}},
		{Name: "ром", Columns: []catalog.Column{{Name: "ключ", DataType: "integer"}}},
		{Name: "états", Columns: []catalog.Column{{Name: "Über_maß", DataType: "integer"}}},
	}}
	result, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), db, "postgres", must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	tables, fields := make(map[string]string), make(map[string]string)
	for _, table := range result.Tables {
		tables[table.Name] = table.StructName
	}
	for _, field := range result.Fields {
		fields[field.Name] = field.FieldName
	}
	c.Assert(tables, qt.DeepEquals, map[string]string{"дом": "Дом", "ром": "Ром", "états": "États"})
	c.Assert(fields, qt.DeepEquals, map[string]string{"имя": "Имя", "ключ": "Ключ", "Über_maß": "ÜberMaß"})
}
