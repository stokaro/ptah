package modelast_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/modelast"
)

func TestCollectDatabase_SQLServerModeRequiresTransactSQL(t *testing.T) {
	c := qt.New(t)
	db := schemamodel.Database{Tables: []schemamodel.Table{{StructName: "T", Name: "events", Mode: &schemaext.TableMode{Graph: "NODE"}}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "int"}}}
	lowering := modelast.Lowering{Context: t.Context()}
	_, err := modelast.CollectDatabase(db, platform.Postgres, lowering)
	c.Assert(err, qt.ErrorMatches, ".*SQL Server table mode on events is unsupported for postgres")
	statements, err := modelast.CollectDatabase(db, platform.SQLServer, lowering)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL(platform.SQLServer, statements)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "AS NODE")
}

func TestFromField_SQLServerTypeConversions(t *testing.T) {
	tests := []struct {
		name     string
		field    schemamodel.Field
		expected string
	}{
		{
			name:     "serial",
			field:    schemamodel.Field{Name: "id", Type: "SERIAL", AutoInc: true},
			expected: "INT",
		},
		{
			name:     "bigserial",
			field:    schemamodel.Field{Name: "id", Type: "BIGSERIAL", AutoInc: true},
			expected: "BIGINT",
		},
		{
			name:     "text",
			field:    schemamodel.Field{Name: "body", Type: "TEXT"},
			expected: "NVARCHAR(MAX)",
		},
		{
			name:     "lowercase bare varchar",
			field:    schemamodel.Field{Name: "body", Type: "varchar"},
			expected: "NVARCHAR(MAX)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			column := modelast.FromField(tt.field, nil, platform.SQLServer)

			c.Assert(column.Type, qt.Equals, tt.expected)
		})
	}
}

func TestFromField_SQLServerEnumUsesTextWithCheck(t *testing.T) {
	c := qt.New(t)

	field := schemamodel.Field{Name: "status", Type: "enum_status"}
	enums := []schemamodel.Enum{{Name: "enum_status", Values: []string{"active", "blocked"}}}

	column := modelast.FromField(field, enums, platform.SQLServer)

	c.Assert(column.Type, qt.Equals, "NVARCHAR(255)")
	c.Assert(column.Check, qt.Equals, "[status] IN ('active', 'blocked')")
}

func TestCollectDatabase_SQLServerIncludesViewsAndTriggers(t *testing.T) {
	c := qt.New(t)

	database := schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Schema: "dbo", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "SERIAL", Primary: true, AutoInc: true},
		},
		Views: []schemamodel.View{{
			Name: "dbo.active_users",
			Body: "SELECT [id] FROM [dbo].[users]",
		}},
		Triggers: []schemamodel.Trigger{{
			Name:  "dbo.tr_users_touch",
			Table: "dbo.users",
			Event: "UPDATE",
			Body:  "AS SELECT 1",
		}},
	}

	statements := must.Must(modelast.CollectDatabase(database, platform.SQLServer, modelast.Lowering{Context: context.Background()}))
	sql, err := builtin.RenderSQL(platform.SQLServer, statements)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE VIEW [dbo].[active_users] AS")
	c.Assert(sql, qt.Contains, "CREATE TRIGGER [dbo].[tr_users_touch] ON [dbo].[users] AFTER UPDATE AS SELECT 1;")
}
