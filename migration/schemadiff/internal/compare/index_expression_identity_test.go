package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/exprkey"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestIndexes_TwoIndexesDifferingOnlyByCaseKeepTheirOwnPredicate pins that a
// resolved index predicate belongs to the index it was resolved for.
//
// PostgreSQL keeps index names in the schema namespace and preserves their
// case, so `Idx` and `idx` are two indexes. A key that folds the name with
// strings.ToLower spells one key for both, so the predicate the server resolved
// for one answers the lookup for the other, and a genuine difference on the
// second is reported as no change.
func TestIndexes_TwoIndexesDifferingOnlyByCaseKeepTheirOwnPredicate(t *testing.T) {
	c := qt.New(t)

	// What PostgreSQL stores for `unit >= 0` over a numeric column.
	const stored = "(unit >= (0)::numeric)"

	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "unit", Type: "NUMERIC"}},
		Indexes: []schemamodel.Index{
			{StructName: "T", Name: "Idx", Fields: []string{"unit"}, Condition: "unit >= 0"},
			// Genuinely different from what the catalog holds, so this pair has
			// to be reported.
			{StructName: "T", Name: "idx", Fields: []string{"unit"}, Condition: "unit >= 5"},
		},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Schema: "public"}},
		Indexes: []catalog.Index{
			{Name: "Idx", TableName: "t", Schema: "public", Columns: []string{"unit"}, Condition: stored},
			{Name: "idx", TableName: "t", Schema: "public", Columns: []string{"unit"}, Condition: stored},
		},
	}

	// Only `Idx` was resolved, and it agrees with the catalog.
	indexes := map[string]config.IndexExpression{
		indexKey("Idx"): {Predicate: stored, Resolved: true},
	}

	diff := &difftypes.SchemaDiff{}
	compare.IndexesWithSemantics(desired, current, diff, platform.Postgres, indexSemantics(), indexes, capability.Postgres17(), builtinRules(c, platform.Postgres), nil)

	c.Assert(indexNames(diff.IndexAdditions()), qt.DeepEquals, []string{"idx"},
		qt.Commentf("idx's declared predicate differs from its catalog one and must be reported"))
}

func indexNames(refs []difftypes.IndexRef) []string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	return names
}

func indexSemantics() identifier.Semantics {
	semantics := identifier.ForDialect(platform.Postgres)
	semantics.DefaultSchema = "public"
	return semantics
}

// indexKey builds a [config.CompareOptions.IndexExpressions] key the way the
// resolver that fills that map does. The spelling is an opaque identity, so a
// literal here would pin the encoding rather than the behavior.
func indexKey(name string) string {
	return exprkey.Index(indexSemantics(), "public.t", name)
}

// TestIndexes_EachExpressionKeyIsComparedInTheServersSpelling compares an index
// over two expressions with the spelling the server gave each of them. Over
// varchar columns PostgreSQL stores lower(a) as lower(a::text), so a second key
// compared as written differs on every run, and one the declaration changed has
// to differ still.
func TestIndexes_EachExpressionKeyIsComparedInTheServersSpelling(t *testing.T) {
	declared := func(second string) *schemamodel.Database {
		return &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
			Indexes: []schemamodel.Index{{StructName: "T", Name: "idx", Parts: []schemamodel.IndexPart{
				{Expr: "lower(a)"}, {Name: "id"}, {Expr: second},
			}}},
		}
	}
	held := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Schema: "public"}},
		Indexes: []catalog.Index{{Name: "idx", TableName: "t", Schema: "public", Parts: []catalog.IndexPart{
			{Expr: "lower(a::text)"}, {Name: "id"}, {Expr: "lower(b::text)"},
		}}},
	}
	tests := []struct {
		name     string
		second   string
		resolved []string
		want     []string
	}{
		{name: "unchanged", second: "lower(b)", resolved: []string{"lower(a::text)", "lower(b::text)"}, want: make([]string, 0)},
		{name: "a changed second expression", second: "upper(b)", resolved: []string{"lower(a::text)", "upper(b::text)"}, want: []string{"idx"}},
		{name: "an answer for one key alone", second: "lower(b)", resolved: []string{"lower(a::text)"}, want: []string{"idx"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}

			compare.IndexesWithSemantics(declared(test.second), held, diff, platform.Postgres, indexSemantics(),
				map[string]config.IndexExpression{indexKey("idx"): {Expressions: test.resolved, Resolved: true}},
				capability.Postgres17(), builtinRules(c, platform.Postgres), nil)

			c.Assert(indexNames(diff.IndexAdditions()), qt.DeepEquals, test.want)
		})
	}
}

// TestIndexesWithSemantics_ATextTheServerPrintsIsKept compares an index with
// the text a server printed for it, which the server prints in another way when
// it reads it again: PostgreSQL 18 casts a varchar array as a whole and then
// each of its elements. The two texts are one, so the answer is not asked.
func TestIndexesWithSemantics_ATextTheServerPrintsIsKept(t *testing.T) {
	const printed = "((b)::text = ANY ((ARRAY['x'::character varying])::text[]))"
	const again = "((b)::text = ANY (ARRAY[('x'::character varying)::text]))"
	held := &catalog.Database{
		Tables:  []catalog.Table{{Name: "t", Schema: "public"}},
		Indexes: []catalog.Index{{Name: "idx", TableName: "t", Schema: "public", Condition: printed, Parts: []catalog.IndexPart{{Expr: printed}}}},
	}
	for _, test := range []struct {
		name, declared string
		want           []string
	}{
		{name: "the text of the server", declared: printed, want: make([]string, 0)},
		{name: "another text", declared: "b = 'y'", want: []string{"idx"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "public"}},
				Indexes: []schemamodel.Index{{
					StructName: "T", Name: "idx", Condition: test.declared, Parts: []schemamodel.IndexPart{{Expr: test.declared}},
				}},
			}

			compare.IndexesWithSemantics(desired, held, diff, platform.Postgres, indexSemantics(),
				map[string]config.IndexExpression{indexKey("idx"): {Expressions: []string{again}, Predicate: again, Resolved: true}},
				capability.Postgres17(), builtinRules(c, platform.Postgres), nil)

			c.Assert(indexNames(diff.IndexAdditions()), qt.DeepEquals, test.want)
		})
	}
}
