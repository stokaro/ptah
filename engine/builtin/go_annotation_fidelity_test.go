package builtin_test

import (
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

func TestRenderGoTablePrimaryKeyOfOneColumn(t *testing.T) {
	c := qt.New(t)
	database, err := goschema.ParseFS(annotation.None(), fstest.MapFS{"accounts.go": {Data: []byte(`package models
//ptah:schema:table name="accounts" primary_key="id"
type Account struct {
//ptah:schema:field name="id" type="INTEGER" not_null
ID int
//ptah:schema:field name="value" type="VARCHAR(20)"
Value string
}
`)}}, ".")
	c.Assert(err, qt.IsNil)
	for _, tc := range []struct{ dialect, key string }{
		{platform.Postgres, "PRIMARY KEY"},
		{platform.CockroachDB, "PRIMARY KEY"},
		{platform.YugabyteDB, "PRIMARY KEY"},
		{platform.MySQL, "PRIMARY KEY"},
		{platform.MariaDB, "PRIMARY KEY"},
		{platform.SQLite, "PRIMARY KEY"},
		{platform.SQLServer, "PRIMARY KEY"},
		{platform.Oracle, "PRIMARY KEY"},
		{platform.ClickHouse, "ORDER BY (`id`)"},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(database, tc.dialect)
			c.Assert(err, qt.IsNil)
			c.Check(strings.Join(statements, "\n"), qt.Contains, tc.key)
		})
	}
}

func TestRenderAndValidateRefuseColumnWithoutHost(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "order_id", Type: "INTEGER", Primary: true},
		},
	}
	merged, mergeErr := schemamodel.Merge(database)
	c.Check(merged, qt.IsNil)
	c.Check(mergeErr, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	statements, renderErr := builtin.GetOrderedCreateStatements(database, platform.SQLite)
	c.Check(statements, qt.IsNil)
	for _, err := range []error{mergeErr, renderErr, builtin.ValidateSchema(database, platform.SQLite)} {
		c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
		c.Check(err.Error(), qt.Contains, `column "order_id" on struct "Order"`)
	}
}
