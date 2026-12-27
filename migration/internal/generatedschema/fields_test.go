package generatedschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/migration/internal/generatedschema"
)

func TestFieldsForTable_NilDatabase(t *testing.T) {
	c := qt.New(t)

	got := generatedschema.FieldsForTable(
		nil,
		schemamodel.Table{StructName: "User"},
	)

	c.Assert(got, qt.IsNil)
}

func TestFieldsForTable_DirectAndEmbeddedFields(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Fields: []schemamodel.Field{
			{StructName: "User", FieldName: "ID", Name: "id", Type: "BIGINT"},
			{
				StructName: "Timestamps",
				FieldName:  "CreatedAt",
				Name:       "created_at",
				Type:       "TIMESTAMP",
			},
			{
				StructName: "Audit",
				FieldName:  "Actor",
				Name:       "actor",
				Type:       "VARCHAR(64)",
			},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{
				StructName:       "User",
				Mode:             "inline",
				Prefix:           "ts_",
				EmbeddedTypeName: "Timestamps",
			},
			{
				StructName:       "Timestamps",
				Mode:             "inline",
				Prefix:           "audit_",
				EmbeddedTypeName: "Audit",
			},
			{
				StructName:       "User",
				Mode:             "json",
				Name:             "metadata",
				Type:             "JSONB",
				Nullable:         true,
				Comment:          "User metadata",
				EmbeddedTypeName: "Metadata",
			},
			{
				StructName:       "User",
				Mode:             "relation",
				Field:            "company_id",
				Ref:              "companies(id)",
				OnDelete:         "CASCADE",
				OnUpdate:         "NO ACTION",
				Comment:          "Owning company",
				EmbeddedTypeName: "Company",
			},
			{
				StructName:       "User",
				Mode:             "skip",
				EmbeddedTypeName: "Ignored",
			},
		},
	}

	got := generatedschema.FieldsForTable(
		database,
		schemamodel.Table{StructName: "User"},
	)

	c.Assert(got, qt.DeepEquals, []schemamodel.Field{
		{StructName: "User", FieldName: "ID", Name: "id", Type: "BIGINT"},
		{
			StructName:            "User",
			FieldName:             "CreatedAt",
			Name:                  "ts_created_at",
			GeneratedFromEmbedded: true,
			Type:                  "TIMESTAMP",
		},
		{
			StructName:            "User",
			FieldName:             "Actor",
			Name:                  "ts_audit_actor",
			GeneratedFromEmbedded: true,
			Type:                  "VARCHAR(64)",
		},
		{
			StructName:            "User",
			FieldName:             "Metadata",
			Name:                  "metadata",
			GeneratedFromEmbedded: true,
			Type:                  "JSONB",
			Nullable:              true,
			Comment:               "User metadata",
		},
		{
			StructName:            "User",
			FieldName:             "Company",
			ForeignKeyName:        "fk_user_company_id",
			Name:                  "company_id",
			GeneratedFromEmbedded: true,
			Type:                  "INTEGER",
			Foreign:               "companies(id)",
			OnDelete:              "CASCADE",
			OnUpdate:              "NO ACTION",
			Comment:               "Owning company",
			Overrides: map[string]map[string]string{
				"mysql":   {"type": "INT"},
				"mariadb": {"type": "INT"},
			},
		},
	})
}

func TestFieldsForTable_UnspecifiedModeIsInline(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Fields: []schemamodel.Field{
			{
				StructName: "Address",
				FieldName:  "City",
				Name:       "city",
				Type:       "VARCHAR(128)",
			},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{
				StructName:       "User",
				Prefix:           "billing_",
				EmbeddedTypeName: "Address",
			},
		},
	}

	got := generatedschema.FieldsForTable(
		database,
		schemamodel.Table{StructName: "User"},
	)

	c.Assert(got, qt.DeepEquals, []schemamodel.Field{
		{
			StructName:            "User",
			FieldName:             "City",
			Name:                  "billing_city",
			GeneratedFromEmbedded: true,
			Type:                  "VARCHAR(128)",
		},
	})
}

func TestFieldsForTable_UsesTheSameEmbeddedColumnsAsFinalization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		embedded schemamodel.EmbeddedField
	}{
		{"prefixed relation", schemamodel.EmbeddedField{Mode: "relation", Prefix: "x_", Field: "owner_id", Ref: "nodes(id)", Nullable: true}},
		{"incomplete relation", schemamodel.EmbeddedField{Mode: "relation"}},
		{"default JSON name", schemamodel.EmbeddedField{Mode: "json", EmbeddedTypeName: "Meta"}},
		{"prefixed JSON name", schemamodel.EmbeddedField{Mode: "json", Name: "data", Prefix: "x_"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			table := schemamodel.Table{StructName: "Node", Name: "nodes"}
			tc.embedded.StructName = table.StructName
			raw := &schemamodel.Database{
				Tables:         []schemamodel.Table{table},
				Fields:         []schemamodel.Field{{StructName: "Node", Name: "id", Type: "INTEGER", Primary: true}},
				EmbeddedFields: []schemamodel.EmbeddedField{tc.embedded},
			}
			finalized, err := schemamodel.Merge(raw)
			c.Assert(err, qt.IsNil)
			c.Check(generatedschema.FieldsForTable(raw, table), qt.DeepEquals, finalized.Fields)
			c.Check(generatedschema.FieldsForTable(finalized, table), qt.DeepEquals, finalized.Fields)
		})
	}
}
