package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// conditionSchema is table t with condition as its named CHECK, as the
// predicate of an index and as the expression of a generated column.
func conditionSchema(condition string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "n", Type: "NUMERIC", Nullable: true},
			{StructName: "T", Name: "v1", Type: "TEXT", Nullable: true},
			{StructName: "T", Name: "v", Type: "INTEGER", Nullable: true},
			{StructName: "T", Name: "V", Type: "INTEGER", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{StructName: "T", Table: "t", Name: "c", Type: "CHECK", CheckExpression: condition}},
		Indexes:     []schemamodel.Index{{StructName: "T", Name: "i", Fields: []string{"n"}, Condition: condition}},
	}
}

func compareConditions(c *qt.C, from, to string) *difftypes.SchemaDiff {
	c.Helper()
	return must.Must(schemadiff.CompareSchemas(c.Context(), conditionSchema(to), conditionSchema(from), platform.Postgres, must.Must(builtin.New())))
}

// TestCompareSchemas_ACastThatChangesAConditionIsPlanned compares two
// documents, where no server spells either condition: each pair answers
// differently for some row, and both the CHECK and the partial index are
// planned.
func TestCompareSchemas_ACastThatChangesAConditionIsPlanned(t *testing.T) {
	for _, test := range []struct{ name, from, to string }{
		{name: "a cast on a number", from: "n > 5::numeric/2", to: "n > 5/2"},
		{name: "a cast on a column whose name ends in a digit", from: "v1::int > 5", to: "v1::numeric > 5"},
		{name: "a cast taken off such a column", from: "v1::varchar > '5'", to: "v1 > '5'"},
		{name: "two casts of one string", from: "n > '5'::numeric/2", to: "n > '5'::integer/2"},
		{name: "a second cast changes division", from: "n > '5'::numeric::integer/2", to: "n > '5'::numeric/2"},
		{name: "adding a second cast", from: "n > '5'::numeric/2", to: "n > '5'::numeric::integer/2"},
		{name: "a cast truncates the string", from: "v1 = 'abcdef'::varchar(3)", to: "v1 = 'abcdef'"},
		{name: "adding a length limit", from: "v1 = 'abcdef'", to: "v1 = 'abcdef'::varchar(3)"},
		{
			name: "the same literal at two positions",
			from: "n > '5'::numeric/2 AND n < '5'::integer/2",
			to:   "n > '5'::integer/2 AND n < '5'::numeric/2",
		},
		{name: "a word after a string's cast", from: "v1 = '5'::text OR n > 1", to: "v1 = '5'::text AND n > 1"},
		{name: "a quoted name in another case", from: `"V" > 0`, to: `"v" > 0`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareConditions(c, test.from, test.to)

			c.Assert(diff.ConstraintsAdded, qt.HasLen, 1)
			c.Assert(diff.IndexesAdded, qt.HasLen, 1)
		})
	}
}

// TestCompareSchemas_ACastThatKeepsTheValueIsNotAChange compares spellings of
// one condition, which plan nothing.
func TestCompareSchemas_ACastThatKeepsTheValueIsNotAChange(t *testing.T) {
	for _, test := range []struct{ name, from, to string }{
		{name: "the cast a server adds to a string", from: "v1 = 'a'::text", to: "v1 = 'a'"},
		{name: "two names of one type", from: "v1 = 'a'::character varying(10)", to: "v1 = 'a'::varchar(10)"},
		{name: "an integer cast to integer", from: "v > 5::integer", to: "v > 5"},
		{name: "a decimal cast to numeric", from: "n > 5.5::numeric", to: "n > 5.5"},
		{name: "spacing and case", from: "N  >  5", to: "n > 5"},
		{name: "a quoted name in one case", from: `"V">0`, to: `"V" > 0`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareConditions(c, test.from, test.to)

			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.IndexesAdded, qt.HasLen, 0)
		})
	}
}

// TestCompareSchemas_AGeneratedExpressionAroundACast compares a generated
// column between two documents. The cast is left out of the comparison, and the
// words after its type are part of the expression.
func TestCompareSchemas_AGeneratedExpressionAroundACast(t *testing.T) {
	generated := func(expression string) *schemamodel.Database {
		return &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "G", Name: "g"}},
			Fields: []schemamodel.Field{
				{StructName: "G", Name: "a", Type: "TEXT", Nullable: true},
				{StructName: "G", Name: "c", Type: "INTEGER", Nullable: true, GeneratedExpression: expression, GeneratedKind: "STORED"},
			},
		}
	}
	for _, test := range []struct {
		name, from, to string
		changed        int
	}{
		{name: "the branches after a cast", from: "CASE WHEN (a)::boolean THEN 1 ELSE 2 END", to: "CASE WHEN (a)::boolean THEN 100 ELSE 200 END", changed: 1},
		{name: "the test after a cast", from: "(a::text IS NULL)::int", to: "(a::text IS NOT NULL)::int", changed: 1},
		{name: "a string after an escape string", from: `length(replace(a, E'\'', 'x::y'))`, to: `length(replace(a, E'\'', 'x::z'))`, changed: 1},
		{name: "the cast alone", from: "length(a::character varying)", to: "length(a)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := must.Must(schemadiff.CompareSchemas(t.Context(), generated(test.to), generated(test.from), platform.Postgres, must.Must(builtin.New())))

			c.Assert(diff.TablesModified, qt.HasLen, test.changed)
		})
	}
}
