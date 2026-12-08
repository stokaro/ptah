package engine_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/engine"
	"ptah.run/migration/schemadiff"
)

// typeChangingColumns answers every column type as changed from held to
// declared, the way a provider that owns the type aspect answers a change.
type typeChangingColumns struct {
	held, declared string
}

func (s typeChangingColumns) CompareColumns(_ context.Context, r schemacomparison.ColumnsRequest) (schemacomparison.ColumnsResult, error) {
	result := schemacomparison.ColumnsResult{Complete: true}
	for _, table := range r.Tables {
		output := schemacomparison.ColumnTableReceipt{Desired: table.DesiredSubject, Current: table.CurrentSubject}
		for _, pair := range table.Pairs {
			receipt := schemacomparison.ColumnReceipt{Desired: pair.Desired, Current: pair.Current}
			for _, aspect := range pair.Aspects {
				value := schemacomparison.ColumnAspectReceipt{Aspect: aspect}
				switch aspect {
				case schemacomparison.ColumnType:
					value.Difference = &schemacomparison.ColumnDifference{Relation: schemacomparison.ColumnChanged, Current: s.held, Desired: s.declared}
				case schemacomparison.ColumnDefault:
					value.Difference = &schemacomparison.ColumnDifference{Relation: schemacomparison.ColumnSame}
				case schemacomparison.ColumnNullability:
					value.Nullable = new(true)
				case schemacomparison.ColumnSequence:
					value.Sequence = &schemacomparison.ColumnSequenceChanges{}
				}
				receipt.Aspects = append(receipt.Aspects, value)
			}
			output.Columns = append(output.Columns, receipt)
		}
		result.Tables = append(result.Tables, output)
	}
	return result, nil
}

func (typeChangingColumns) ReadColumnDefaults(_ context.Context, r schemacomparison.ColumnDefaultsRequest) (schemacomparison.ColumnDefaultsResult, error) {
	result := schemacomparison.ColumnDefaultsResult{Complete: true}
	for _, column := range r.Columns {
		result.Columns = append(result.Columns, schemacomparison.ColumnDefaultReceipt{Subject: column.Subject, Kind: schemacomparison.DefaultAbsent})
	}
	return result, nil
}

// TestColumnTypeReceiptCarriesTheRoundingOfEachDirection reads a type change a
// column owner answers as the comparison reads its own: a lower scale rounds
// the values forward, the rollback of a higher one rounds them back, and the
// rollback of a wider integer holds fewer values than the column does. The
// value scan reads nothing else, so without it a provider's server rounded
// every value unread. YDB's unsigned integers are read by their width and
// sign, and a plain numeric the column holds, whose size no descriptor of the
// provider's engine states, as a decimal that may hold any fraction.
func TestColumnTypeReceiptCarriesTheRoundingOfEachDirection(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		declared string
		forward  *difftypes.Rounding
		reverse  *difftypes.Rounding
	}{
		{"a lower scale", "Decimal(22,9)", "Decimal(22,2)",
			&difftypes.Rounding{HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)"}, nil},
		{"a higher scale", "Decimal(22,2)", "Decimal(22,9)",
			nil, &difftypes.Rounding{HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)"}},
		{"a type name the recognition does not know", "Timestamp64(6)", "Timestamp64(3)", nil, nil},
		{"a wider integer, whose rollback holds fewer values", "Int32", "Int64",
			nil, &difftypes.Rounding{HeldType: "Int64", DeclaredType: "Int32"}},
		{"a type that rounds nothing", "FixedString(8)", "String", nil, nil},
		{"a narrower unsigned integer", "Uint64", "Uint32",
			&difftypes.Rounding{HeldType: "Uint64", DeclaredType: "Uint32"}, nil},
		{"a signed integer made unsigned", "Int64", "Uint64",
			&difftypes.Rounding{HeldType: "Int64", DeclaredType: "Uint64"}, &difftypes.Rounding{HeldType: "Uint64", DeclaredType: "Int64"}},
		{"a plain numeric under bigint", "numeric", "bigint",
			&difftypes.Rounding{HeldType: "numeric", DeclaredType: "bigint"}, nil},
		{"a sized numeric made plain, whose rollback lowers the scale", "numeric(10,2)", "numeric",
			nil, &difftypes.Rounding{HeldType: "numeric", DeclaredType: "numeric(10,2)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			service := typeChangingColumns{held: test.held, declared: test.declared}
			runtime := acceptedRuntime{Runtime: mustRuntime(c, engine.Provider{ID: "example.org/columns", Targets: []engine.Target{{
				Name: "custom", Preparation: schemapreparation.Identity{}, Comparison: schemacomparison.Rules{ColumnService: service},
			}}})}
			desired := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "prices", StructName: "Price"}}, Fields: []schemamodel.Field{
				{Name: "amount", StructName: "Price", Type: test.declared, Nullable: true},
			}}
			current := &catalog.Database{Tables: []catalog.Table{{Name: "prices", Type: "TABLE", Columns: []catalog.Column{
				{Name: "amount", DataType: test.held, IsNullable: "YES"},
			}}}}

			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, catalog.ServerInfo{Dialect: "custom"}, nil, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Changes["type"], qt.Equals, test.held+" -> "+test.declared)
			c.Assert(column.Rounding, qt.DeepEquals, test.forward)
			c.Assert(column.ReverseRounding, qt.DeepEquals, test.reverse)
		})
	}
}
