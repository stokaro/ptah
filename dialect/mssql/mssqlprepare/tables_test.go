package mssqlprepare_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/dialect/mssql/mssqlprepare"
)

// request is one table of fields in a read of a database whose default
// collation is collation.
func request(target, collation string, fields ...schemamodel.Field) schemapreparation.Request {
	return schemapreparation.Request{
		Target:            target,
		Tables:            []schemapreparation.Table{{Desired: schemacapture.TableDeclaration{Table: schemamodel.Table{Name: "t"}, Fields: fields}}},
		DatabaseCollation: collation,
	}
}

// TestPrepareTables_HappyPath resolves the database's collation for each
// column that inherits its collation, and nothing where the read
// reports no database collation.
func TestPrepareTables_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		collation string
		want      map[string]string
	}{
		{name: "a read of a database", collation: "SQL_Latin1_General_CP1_CI_AS",
			want: map[string]string{"id": "SQL_Latin1_General_CP1_CI_AS", "plain": "SQL_Latin1_General_CP1_CI_AS", "restated": "SQL_Latin1_General_CP1_CI_AS"}},
		{name: "no database collation", collation: "", want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			input := request("sqlserver", test.collation,
				schemamodel.Field{Name: "id", Type: "int"},
				schemamodel.Field{Name: "plain", Type: "nvarchar(20)"},
				schemamodel.Field{Name: "restated", Type: "nvarchar(20)", Collate: "database_default"},
				schemamodel.Field{Name: "named", Type: "nvarchar(20)", Collate: "Latin1_General_BIN"},
				schemamodel.Field{Name: "computed", Type: "nvarchar(20)", GeneratedExpression: "N'x'"},
			)

			result, err := (mssqlprepare.Service{}).PrepareTables(c.Context(), input)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Tables, qt.HasLen, 1)
			c.Assert(result.Tables[0].InheritedCollations, qt.DeepEquals, test.want)
			_, err = schemapreparation.Accept(input, result)
			c.Assert(err, qt.IsNil)
			c.Assert(input.Tables[0].InheritedCollations, qt.IsNil)
		})
	}
}

// TestPrepareTables_FailurePath refuses a target other than SQL Server and a
// canceled context.
func TestPrepareTables_FailurePath(t *testing.T) {
	t.Run("another target", func(t *testing.T) {
		c := qt.New(t)
		result, err := (mssqlprepare.Service{}).PrepareTables(c.Context(), request("mysql", "utf8mb4_bin"))
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
		c.Assert(result.Complete, qt.IsFalse)
	})
	t.Run("canceled", func(t *testing.T) {
		c := qt.New(t)
		ctx, cancel := context.WithCancel(c.Context())
		cancel()
		result, err := (mssqlprepare.Service{}).PrepareTables(ctx, request("sqlserver", "SQL_Latin1_General_CP1_CI_AS"))
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(result.Complete, qt.IsFalse)
	})
}
