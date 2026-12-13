package engine_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/engine"
	"ptah.run/internal/roundingrules"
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

			column := receiptColumn(c, "custom", test.held, test.declared)

			c.Assert(column.Changes["type"], qt.Equals, test.held+" -> "+test.declared)
			c.Assert(column.Rounding, qt.DeepEquals, test.forward)
			c.Assert(column.ReverseRounding, qt.DeepEquals, test.reverse)
		})
	}
}

// receiptColumn compares a column held as held and declared as declared on
// dialect, whose provider owns the type aspect and answers the change, and
// returns the column's difference.
func receiptColumn(c *qt.C, dialect, held, declared string) difftypes.ColumnDiff {
	c.Helper()
	service := typeChangingColumns{held: held, declared: declared}
	runtime := acceptedRuntime{Runtime: mustRuntime(c, engine.Provider{ID: "example.org/columns", Targets: []engine.Target{{
		Name: dialect, Preparation: schemapreparation.Identity{}, Comparison: schemacomparison.Rules{ColumnService: service},
	}}})}
	desired := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "prices", StructName: "Price"}}, Fields: []schemamodel.Field{
		{Name: "amount", StructName: "Price", Type: declared, Nullable: true},
	}}
	current := &catalog.Database{Tables: []catalog.Table{{Name: "prices", Type: "TABLE", Columns: []catalog.Column{
		{Name: "amount", DataType: held, IsNullable: "YES"},
	}}}}

	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, catalog.ServerInfo{Dialect: dialect}, nil, runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	return diff.TablesModified[0].ColumnsModified[0]
}

// receiptRules are the rounding conditions of YDB's provider, each a round
// trip in the type the column holds, and receiptReadings the readings it
// states for its type names.
var (
	receiptRules = descriptor.Rounding{
		Decimal:   "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
		Temporal:  "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
		RoundTrip: "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
		Domains:   map[string]string{"decimal": "Decimal{args}"},
	}
	receiptReadings = map[string]string{
		"float": "float4", "double": "float8", "timestamp": "timestamp(6)", "datetime": "timestamp(0)", "utf8": "text",
	}
)

// TestColumnTypeReceiptReadsTheProvidersReadings reads a type change a column
// owner answers with the readings its provider states. Double under Float and
// Timestamp under Datetime round the values, Int32 under Utf8 keeps them, and
// Int32 under a name with no reading is recorded as a conversion whose values
// nothing reads, which the apply refuses. The rollback is read the same way:
// text cast back to Float or Int32 is a conversion nothing reads, so the down
// file carries a check. Without it, Float declared Utf8 wrote a down file that
// cast the text back unread, and YDB cut 0.1234567891 to 0.12345679
// (stokaro/ptah#7416).
func TestColumnTypeReceiptReadsTheProvidersReadings(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		declared string
		forward  *difftypes.Rounding
		reverse  *difftypes.Rounding
	}{
		{"a double under a 32-bit float", "Double", "Float", &difftypes.Rounding{HeldType: "Double", DeclaredType: "Float"}, nil},
		{"a timestamp under a datetime of whole seconds", "Timestamp", "Datetime",
			&difftypes.Rounding{Temporal: true, HeldType: "Timestamp", DeclaredType: "Datetime"}, nil},
		{"an integer under text", "Int32", "Utf8", nil, &difftypes.Rounding{HeldType: "Utf8", DeclaredType: "Int32", Unread: true}},
		{"a float under text", "Float", "Utf8", nil, &difftypes.Rounding{HeldType: "Utf8", DeclaredType: "Float", Unread: true}},
		{"an integer under a name with no reading", "Int32", "Json",
			&difftypes.Rounding{HeldType: "Int32", DeclaredType: "Json", Unread: true},
			&difftypes.Rounding{HeldType: "Json", DeclaredType: "Int32", Unread: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			rules := receiptRules
			rules.Readings = receiptReadings
			release, err := roundingrules.Declare(rules, "custom-read")
			c.Assert(err, qt.IsNil)
			c.Cleanup(release)

			column := receiptColumn(c, "custom-read", test.held, test.declared)

			c.Assert(column.Rounding, qt.DeepEquals, test.forward)
			c.Assert(column.ReverseRounding, qt.DeepEquals, test.reverse)
		})
	}
}

// TestColumnTypeReceiptPlansWhatAProviderWithoutReadingsCannotSay plans a
// change the host cannot read on the engine of a provider that states no
// readings, whether or not it states rounding conditions, as the owner
// answered it: without readings nothing tells a name the engine spells its own
// way, such as Utf8, from one whose values nothing reads, and recorded unread
// every such change would be refused.
func TestColumnTypeReceiptPlansWhatAProviderWithoutReadingsCannotSay(t *testing.T) {
	stated := []descriptor.Rounding{receiptRules}
	tests := []struct {
		name     string
		rules    []descriptor.Rounding
		held     string
		declared string
	}{
		{"an integer under text, with conditions", stated, "Int32", "Utf8"},
		{"an integer under text, with no conditions", nil, "Int32", "Utf8"},
		{"a double under a float, with conditions", stated, "Double", "Float"},
		{"an integer under a name nothing reads, with conditions", stated, "Int32", "Json"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			for _, rules := range test.rules {
				release, err := roundingrules.Declare(rules, "custom-unread")
				c.Assert(err, qt.IsNil)
				c.Cleanup(release)
			}

			column := receiptColumn(c, "custom-unread", test.held, test.declared)

			c.Assert(column.Changes["type"], qt.Equals, test.held+" -> "+test.declared)
			c.Assert(column.Rounding, qt.IsNil)
		})
	}
}
