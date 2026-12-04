package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// groupedTupleSource declares the table events with the column c as given
// beside a key column id and the columns a and b c may read. An HCL, YAML or
// Go source declares a default or a computed expression in these fields, and
// none of them reaches the SQL parser.
func groupedTupleSource(column schemamodel.Field) *schemamodel.Database {
	column.Name, column.StructName, column.Type = "c", "Event", "Tuple(UInt8, UInt8)"
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "Event", Type: "UInt64", Primary: true},
			{Name: "a", StructName: "Event", Type: "UInt8"},
			{Name: "b", StructName: "Event", Type: "UInt8"},
			column,
		},
	}
}

// A tuple, a call that holds a tuple and a tuple of names each plan as
// written, whichever expression of the column holds them.
func TestClickHouseGroupedTupleExpression_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		column schemamodel.Field
		want   string
	}{
		{name: "a tuple default", column: schemamodel.Field{DefaultExpr: "(1, 2)"}, want: "DEFAULT (1, 2)"},
		{name: "a call that holds the tuple", column: schemamodel.Field{DefaultExpr: "tuple((1, 2))"}, want: "DEFAULT tuple((1, 2))"},
		{name: "a materialized tuple of names", column: schemamodel.Field{GeneratedExpression: "(a, b)", GeneratedKind: "MATERIALIZED"}, want: "MATERIALIZED (a, b)"},
		{name: "a group around one value", column: schemamodel.Field{DefaultExpr: "((1), 2)"}, want: "DEFAULT ((1), 2)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			diff, err := schemadiff.CompareWithDialect(t.Context(), groupedTupleSource(test.column), &catalog.Database{}, "clickhouse", runtime)
			c.Assert(err, qt.IsNil)
			statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), runtime, diff, "clickhouse", planext.Options{})
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.HasLen, 1)
			c.Assert(statements[0], qt.Contains, test.want)
		})
	}
}

// A default, a MATERIALIZED, an ALIAS or an EPHEMERAL expression that writes
// a tuple in a group of its own is refused before anything is planned, in the
// words the parser refuses it with in a SQL file. ClickHouse 24.10 stores
// ((1, 2)) as tuple((1, 2)) and 26.3 and 26.11 store (1, 2), so the plan would
// mean a different value on each line and never settle on 24.10.
func TestClickHouseGroupedTupleExpression_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		column  schemamodel.Field
		wantErr string
	}{
		{
			name:    "a default",
			column:  schemamodel.Field{DefaultExpr: "((1, 2))"},
			wantErr: `invalid feature value: ClickHouse column events\.c DEFAULT \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: write \(1, 2\) for the tuple, or tuple\(\(1, 2\)\) for a tuple that holds it; ClickHouse 24\.10 reads .*`,
		},
		{
			name:    "a default after IN",
			column:  schemamodel.Field{DefaultExpr: "if(a IN ((1, 2)), (1, 1), (2, 2))"},
			wantErr: `invalid feature value: ClickHouse column events\.c DEFAULT if\(a IN \(\(1, 2\)\), \(1, 1\), \(2, 2\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a materialized expression",
			column:  schemamodel.Field{GeneratedExpression: "((a, b))", GeneratedKind: "MATERIALIZED"},
			wantErr: `invalid feature value: ClickHouse column events\.c MATERIALIZED \(\(a, b\)\) writes the tuple \(a, b\) in a group of its own: .*`,
		},
		{
			name:    "an alias",
			column:  schemamodel.Field{GeneratedExpression: "((a, b))", GeneratedKind: "ALIAS"},
			wantErr: `invalid feature value: ClickHouse column events\.c ALIAS \(\(a, b\)\) writes the tuple \(a, b\) in a group of its own: .*`,
		},
		{
			name:    "an ephemeral expression",
			column:  schemamodel.Field{GeneratedExpression: "((1, 2))", GeneratedKind: "EPHEMERAL"},
			wantErr: `invalid feature value: ClickHouse column events\.c EPHEMERAL \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a stored expression in the standard spelling",
			column:  schemamodel.Field{GeneratedExpression: "((a, b))", GeneratedKind: "STORED"},
			wantErr: `invalid feature value: ClickHouse column events\.c MATERIALIZED \(\(a, b\)\) writes the tuple \(a, b\) in a group of its own: .*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff, err := schemadiff.CompareWithDialect(t.Context(), groupedTupleSource(test.column), &catalog.Database{}, "clickhouse", must.Must(builtin.New()))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(diff, qt.IsNil)
		})
	}
}
