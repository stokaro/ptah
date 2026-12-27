package indexkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
)

// TestText_ReadsBack writes a key with its clauses as one text and reads the
// text as the key it was. The direction, the operator class and the NULLS
// ordering are not in the text: the document that holds it has a place for
// them, and the key read back keeps what stands there.
func TestText_ReadsBack(t *testing.T) {
	for _, test := range []struct {
		name, dialect, want string
		part                schemamodel.IndexPart
	}{
		{name: "a column under a collation", dialect: "postgres", want: `"a" COLLATE "C"`, part: schemamodel.IndexPart{Name: "a", Collation: "C"}},
		{name: "a column whose name needs quotes", dialect: "postgres", want: `"The ""A""" COLLATE "C"`,
			part: schemamodel.IndexPart{Name: `The "A"`, Collation: "C"}},
		{name: "every other clause", dialect: "postgres", want: `"a" COLLATE "app"."Mixed"`,
			part: schemamodel.IndexPart{Name: "a", Collation: `"app"."Mixed"`, Operator: "text_pattern_ops", Desc: true, NullsOrder: "LAST"}},
		{name: "a call", dialect: "postgres", want: `(lower(a)) COLLATE "C"`, part: schemamodel.IndexPart{Expr: "lower(a)", Collation: "C"}},
		{name: "an expression with an operator", dialect: "postgres", want: `(a || 'x'::text) COLLATE "C"`,
			part: schemamodel.IndexPart{Expr: "a || 'x'::text", Collation: "C"}},
		{name: "a hash key", dialect: "yugabytedb", want: `"a" HASH`, part: schemamodel.IndexPart{Name: "a", Sharding: "HASH"}},
		{name: "a range key under a collation", dialect: "yugabytedb", want: `"a" COLLATE "C" ASC`,
			part: schemamodel.IndexPart{Name: "a", Collation: "C", Sharding: "RANGE"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			text, stated := indexkey.Text(test.part)
			c.Assert(stated, qt.IsTrue)
			c.Assert(text, qt.Equals, test.want)
			held := test.part
			held.Name, held.Expr, held.Collation, held.Sharding = "", text, "", ""
			indexes := []schemamodel.Index{{Name: "i", Fields: []string{text}, Parts: []schemamodel.IndexPart{held}}}

			read := indexkey.ReadTexts(indexes, test.dialect)

			c.Assert(read, qt.HasLen, 1)
			c.Assert(read[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{test.part})
			c.Assert(read[0].Fields, qt.DeepEquals, []string{test.part.Name + test.part.Expr})
			c.Assert(indexes[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{held})
		})
	}
}

// TestText_HasNoneForAKeyWithoutAClause leaves a key every document has a place
// for to its own attributes.
func TestText_HasNoneForAKeyWithoutAClause(t *testing.T) {
	for _, test := range []struct {
		name string
		part schemamodel.IndexPart
	}{
		{name: "a column", part: schemamodel.IndexPart{Name: "a", Desc: true, NullsOrder: "FIRST"}},
		{name: "an expression", part: schemamodel.IndexPart{Expr: "lower(a)", Operator: "text_pattern_ops"}},
		{name: "a descending key on YugabyteDB", part: schemamodel.IndexPart{Name: "a", Desc: true, Sharding: "RANGE"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			text, stated := indexkey.Text(test.part)

			c.Assert(stated, qt.IsFalse)
			c.Assert(text, qt.Equals, "")
		})
	}
}

// TestReadTexts_ReadsAHandWrittenText reads a text an author wrote, whose words
// may be bare, and one hash over two columns.
func TestReadTexts_ReadsAHandWrittenText(t *testing.T) {
	for _, test := range []struct {
		name, dialect, text string
		want                []schemamodel.IndexPart
	}{
		{name: "a bare column", dialect: "postgres", text: `Name collate "C"`, want: []schemamodel.IndexPart{{Name: "name", Collation: "C"}}},
		{name: "a clause the document has a place for", dialect: "postgres", text: `a COLLATE "C" text_pattern_ops DESC NULLS LAST`,
			want: []schemamodel.IndexPart{{Name: "a", Collation: "C", Operator: "text_pattern_ops", Desc: true, NullsOrder: "LAST"}}},
		{name: "a column in parentheses", dialect: "postgres", text: "(a)", want: []schemamodel.IndexPart{{Name: "a"}}},
		{name: "one hash over two columns", dialect: "yugabytedb", text: "(a, b) HASH",
			want: []schemamodel.IndexPart{{Name: "a", Sharding: "HASH"}, {Name: "b", Sharding: "HASH"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read := indexkey.ReadTexts([]schemamodel.Index{{Name: "i", Parts: []schemamodel.IndexPart{{Expr: test.text}}}}, test.dialect)

			c.Assert(read[0].Parts, qt.DeepEquals, test.want)
		})
	}
}

// TestReadTexts_LeavesAnExpression keeps every expression that is not the text
// of a whole key, and each key of a dialect that has no such clause.
func TestReadTexts_LeavesAnExpression(t *testing.T) {
	for _, test := range []struct{ name, dialect, text string }{
		{name: "a call", dialect: "postgres", text: "lower(a)"},
		{name: "a constant", dialect: "postgres", text: "(true)"},
		{name: "an operator with one operand", dialect: "postgres", text: "NOT b"},
		{name: "a collation of the last operand", dialect: "postgres", text: `a || b COLLATE "C"`},
		{name: "a SQLite collation", dialect: "sqlite", text: "a COLLATE NOCASE"},
		{name: "HASH on PostgreSQL", dialect: "postgres", text: "a HASH"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			indexes := []schemamodel.Index{{Name: "i", Parts: []schemamodel.IndexPart{{Expr: test.text}}}}

			c.Assert(indexkey.ReadTexts(indexes, test.dialect), qt.DeepEquals, indexes)
		})
	}
}

func TestReadTexts_ExpressionDirection(t *testing.T) {
	for _, test := range []struct{ dialect, key, expr string }{
		{"sqlite", "ifnull(x, 0) DESC", "ifnull(x, 0)"},
		{"sqlite", "lower(x) desc /* direction */", "lower(x)"},
		{"postgres", "lower(x) DESC", "lower(x)"},
	} {
		t.Run(test.dialect+"/"+test.key, func(t *testing.T) {
			c := qt.New(t)
			indexes := []schemamodel.Index{{Name: "i", Parts: []schemamodel.IndexPart{{Expr: test.key}}}}

			read := indexkey.ReadTexts(indexes, test.dialect)

			c.Assert(read[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{{Expr: test.expr, Desc: true}})
			c.Assert(read[0].Fields, qt.DeepEquals, []string{test.expr})
			c.Assert(indexes[0].Parts[0].Expr, qt.Equals, test.key)
		})
	}
}
