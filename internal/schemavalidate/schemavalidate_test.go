package schemavalidate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemavalidate"
)

// The renderer refuses a schema it cannot render, but it refuses the first
// problem it meets and says nothing at all about indexes: an index on a column,
// or a table, that no declaration mentions rendered happily (stokaro/ptah#1711).

// ordersSchema is a one-table schema every case below indexes.
func ordersSchema(indexes ...schemamodel.Index) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
		Fields: []schemamodel.Field{
			{StructName: "Order", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "total", Type: "INTEGER"},
		},
		Indexes: indexes,
	}
}

// messages reduces a problem list to its rendered lines.
func messages(problems []schemavalidate.Problem) []string {
	lines := make([]string, 0, len(problems))
	for _, problem := range problems {
		lines = append(lines, problem.String())
	}
	return lines
}

func TestCollect_IndexNamingAnUndeclaredColumnIsAProblem(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "Order",
		Name:       "idx_missing",
		Fields:     []string{"nosuchcolumn"},
	}), "postgres"))

	c.Assert(problems, qt.HasLen, 1)
	c.Assert(problems[0].Kind, qt.Equals, "index")
	c.Assert(problems[0].Object, qt.Equals, "idx_missing")
	c.Assert(problems[0].Message, qt.Contains, `names column "nosuchcolumn"`)
}

// TestCollect_IndexPartSpellingIsCheckedToo holds the other spelling. A
// declaration can name its columns through Fields or through Parts, and a
// fixture using only one accepts a checker that reads only that one.
func TestCollect_IndexPartSpellingIsCheckedToo(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "Order",
		Name:       "idx_parts",
		Parts:      []schemamodel.IndexPart{{Name: "total"}, {Name: "nosuchcolumn"}},
	}), "postgres"))

	c.Assert(problems, qt.HasLen, 1)
	c.Assert(problems[0].Message, qt.Contains, `names column "nosuchcolumn"`)
}

// TestCollect_ExpressionPartsNameNoColumn is the negative control for the
// spelling above: an expression part carries no column name, so checking it as
// one would refuse every functional index.
//
// Both shapes are held. Every constructor today writes an expression key with
// Name empty, so the empty-name skip alone would pass the first case; the
// second states the precedence rule directly, so a part that ever carries both
// is read as the expression it is rather than as a column named after one.
func TestCollect_ExpressionPartsNameNoColumn(t *testing.T) {
	c := qt.New(t)

	exprOnly := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "Order",
		Name:       "idx_expr",
		Parts:      []schemamodel.IndexPart{{Expr: "lower(total)"}},
	}), "postgres"))
	exprAndName := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "Order",
		Name:       "idx_expr_named",
		Parts:      []schemamodel.IndexPart{{Name: "nosuchcolumn", Expr: "lower(total)"}},
	}), "postgres"))

	c.Assert(exprOnly, qt.HasLen, 0)
	c.Assert(exprAndName, qt.HasLen, 0)
}

func TestCollect_IncludeColumnsAreChecked(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName:     "Order",
		Name:           "idx_include",
		Fields:         []string{"total"},
		IncludeColumns: []string{"nosuchcolumn"},
	}), "postgres"))

	c.Assert(problems, qt.HasLen, 1)
	c.Assert(problems[0].Message, qt.Contains, `names column "nosuchcolumn"`)
}

func TestCollect_IndexNamingAnUndeclaredTableIsAProblem(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "NoSuchStruct",
		TableName:  "nosuchtable",
		Name:       "idx_orphan",
		Fields:     []string{"id"},
	}), "postgres"))

	c.Assert(problems, qt.HasLen, 1)
	c.Assert(problems[0].Message, qt.Contains, `names table "nosuchtable"`)
}

// TestCollect_ReportsEveryProblemNotTheFirst is what separates this verb from
// reading the renderer's error: three faults produce three lines.
func TestCollect_ReportsEveryProblemNotTheFirst(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(
		schemamodel.Index{StructName: "Order", Name: "a", Fields: []string{"missing_one"}},
		schemamodel.Index{StructName: "Order", Name: "b", Fields: []string{"missing_two"}},
		schemamodel.Index{StructName: "Order", Name: "c", Fields: []string{"missing_three"}},
	), "postgres"))

	c.Assert(problems, qt.HasLen, 3)
	c.Assert(messages(problems), qt.Contains, `postgres: index "b": names column "missing_two", which table "orders" does not declare`)
}

// TestCollect_AValidSchemaHasNoProblems is the control that keeps the checks
// from being satisfied by refusing everything.
func TestCollect_AValidSchemaHasNoProblems(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), ordersSchema(schemamodel.Index{
		StructName: "Order",
		Name:       "idx_total",
		Fields:     []string{"total"},
	}), "postgres"))

	c.Assert(problems, qt.HasLen, 0)
}

// TestCollect_AnIndexOnAScopedAwayMaterializedViewIsAnOrphan is the case that
// looked like a false positive and is not.
//
// Materialized views are scoped per dialect and indexes are not, so an index
// on a view the target was not given keeps pointing at nothing. The renderer
// does not refuse it: for MySQL it emits CREATE INDEX `idx_summary` ON
// `Summary`, falling back to the Go struct name, which the server answers with
// "relation does not exist" at apply time. That is the shape stokaro/ptah#1725
// found on the render side, and it is exactly what this verb exists to catch
// before a database is involved.
func TestCollect_AnIndexOnAScopedAwayMaterializedViewIsAnOrphan(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
		Fields: []schemamodel.Field{{StructName: "Order", Name: "id", Type: "INTEGER", Primary: true}},
		MaterializedViews: []schemamodel.MaterializedView{{
			StructName: "Summary",
			Name:       "summary",
			Body:       "SELECT id FROM orders",
			Dialects:   []string{"postgres"},
		}},
		Indexes: []schemamodel.Index{{StructName: "Summary", Name: "idx_summary", Fields: []string{"id"}}},
	}

	postgresProblems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), database, "postgres"))
	mysqlProblems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), database, "mysql"))

	// PostgreSQL was given the view, so the index has an owner and the columns
	// of a view are not checkable here.
	c.Assert(postgresProblems, qt.HasLen, 0)
	c.Assert(mysqlProblems, qt.HasLen, 1)
	c.Assert(mysqlProblems[0].Message, qt.Contains, "which no declaration defines")
}

func TestCollect_ANilSchemaIsReportedRatherThanPanicking(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), nil, "postgres"))

	c.Assert(problems, qt.HasLen, 1)
	c.Assert(problems[0].Kind, qt.Equals, "schema")
}

func TestDialects_NormalizesAndDeduplicatesPreservingOrder(t *testing.T) {
	c := qt.New(t)

	got := must.Must(schemavalidate.Dialects([]string{"postgres", " mysql ", "postgres", "mysql"}, must.Must(builtin.New())))

	c.Assert(got, qt.DeepEquals, []string{"postgres", "mysql"})
}

// servedFixture resolves the one name a provider would serve.
type servedFixture struct{}

func (servedFixture) ResolveTarget(string) (schemaext.TargetSelection, error) {
	return schemaext.NewTargetSelection("fixture", "fix")
}

// A name no built-in dialect has is kept when the runtime serves it, as the
// target it resolves to, and a name nothing serves is still left out.
func TestDialects_KeepsATargetTheRuntimeServes(t *testing.T) {
	c := qt.New(t)

	got := must.Must(schemavalidate.Dialects([]string{"fix", "postgres", "fixture"}, servedFixture{}))

	c.Assert(got, qt.DeepEquals, []string{"fixture", "postgres"})
}

func partitionSchema(indexes ...schemamodel.Index) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Event", Name: "events"},
			{StructName: "E1", Name: "e1", Facets: must.Must(schemaext.NewFacets(&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{Parent: "events", Bound: "DEFAULT"}}))},
		},
		Fields:  []schemamodel.Field{{StructName: "Event", Name: "id", Type: "INTEGER"}},
		Indexes: indexes,
	}
}

// TestCollect_PartitionColumnsAreItsParents checks an index on a partition against
// the columns the partition will have, which only its parent states.
func TestCollect_PartitionColumnsAreItsParents(t *testing.T) {
	c := qt.New(t)

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), partitionSchema(
		schemamodel.Index{StructName: "E1", Name: "idx_e1", Fields: []string{"id"}},
		schemamodel.Index{StructName: "E1", Name: "idx_e1_missing", Fields: []string{"nosuchcolumn"}},
	), "postgres"))

	c.Assert(messages(problems), qt.DeepEquals, []string{`postgres: index "idx_e1_missing": names column "nosuchcolumn", which table "e1" does not declare`})
}

// TestCollect_PartitionOfAnUndeclaredParentIsAProblem reports a parent nothing
// defines, and asks nothing of an index on the partition, whose columns nothing
// states.
func TestCollect_PartitionOfAnUndeclaredParentIsAProblem(t *testing.T) {
	c := qt.New(t)
	schema := partitionSchema(schemamodel.Index{StructName: "E1", Name: "idx_e1", Fields: []string{"anything"}})
	schema.Tables, schema.Fields = schema.Tables[1:], nil

	problems := must.Must(schemavalidate.Collect(c.Context(), must.Must(builtin.New()), schema, "postgres"))

	c.Assert(messages(problems), qt.DeepEquals, []string{`postgres: table "e1": names parent table "events", which no declaration defines`})
}

// ClickHouse stores each element of a Nested column as a column of its own, so
// an index can name one. No other engine reads the declaration that way.
func TestCollect_AnIndexOnAPartOfANestedColumn(t *testing.T) {
	schema := func(column string) *schemamodel.Database {
		return &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
			Fields: []schemamodel.Field{
				{StructName: "Event", Name: "id", Type: "UInt64", Primary: true},
				{StructName: "Event", Name: "tags", Type: "Nested(name String, value UInt32)"},
			},
			Indexes: []schemamodel.Index{{StructName: "Event", Name: "by_tag", Type: "bloom_filter", Fields: []string{column}}},
		}
	}
	tests := []struct {
		name, column string
		want         []string
	}{
		{name: "a part", column: "tags.name", want: make([]string, 0)},
		{name: "no part", column: "tags.nme", want: []string{`clickhouse: index "by_tag": names column "tags.nme", which table "events" does not declare`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			problems, err := schemavalidate.CollectTargetColumnReferenceProblems(must.Must(builtin.New()), schema(test.column), "clickhouse")

			c.Assert(err, qt.IsNil)
			c.Assert(messages(problems), qt.DeepEquals, test.want)
		})
	}
}
