package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// TestToIndex_EachKeyOfAMixedList reads a list where one key is a column with a
// direction and another is not a plain column. Each row holds the keys the
// catalog reader of the engine gives for the index: a column by its name with
// its direction, and an expression as its text. A key kept as text because of
// its neighbor names no column, so the index was built again by every apply.
func TestToIndex_EachKeyOfAMixedList(t *testing.T) {
	descending := schemamodel.IndexPart{Name: "b", Desc: true}
	for _, test := range []struct {
		dialect, keys string
		want          []schemamodel.IndexPart
	}{
		{dialect: "mysql", keys: "(lower(a)), b DESC", want: []schemamodel.IndexPart{{Expr: "lower(a)"}, descending}},
		{dialect: "mysql", keys: "b DESC, (a + 1) DESC", want: []schemamodel.IndexPart{descending, {Expr: "a + 1", Desc: true}}},
		{dialect: "mariadb", keys: "a, b DESC", want: []schemamodel.IndexPart{{Name: "a"}, descending}},
		{dialect: "sqlserver", keys: "[a], [b] DESC", want: []schemamodel.IndexPart{{Name: "a"}, descending}},
		{dialect: "sqlserver", keys: "b DESC, a ASC", want: []schemamodel.IndexPart{descending, {Name: "a"}}},
		{dialect: "oracle", keys: "UPPER(a), b DESC", want: []schemamodel.IndexPart{{Expr: "UPPER(a)"}, descending}},
		{dialect: "oracle", keys: "b DESC, 1", want: []schemamodel.IndexPart{descending, {Expr: "1"}}},
		{dialect: "oracle", keys: "a, NULL", want: []schemamodel.IndexPart{{Name: "a"}, {Expr: "NULL"}}},
		{dialect: "oracle", keys: "b DESC, a", want: []schemamodel.IndexPart{descending, {Name: "a"}}},
		{dialect: "sqlite", keys: "a COLLATE NOCASE, b DESC", want: []schemamodel.IndexPart{{Expr: "a COLLATE NOCASE"}, descending}},
		{dialect: "sqlite", keys: "b DESC, a COLLATE RTRIM ASC", want: []schemamodel.IndexPart{descending, {Expr: "a COLLATE RTRIM"}}},
		{dialect: "sqlite", keys: "lower(a) COLLATE NOCASE, b DESC", want: []schemamodel.IndexPart{{Expr: "lower(a) COLLATE NOCASE"}, descending}},
		{dialect: "cockroachdb", keys: "lower(a), b DESC", want: []schemamodel.IndexPart{{Expr: "lower(a)"}, descending}},
		{dialect: "postgres", keys: `(lower(a) COLLATE "C"), b DESC`, want: []schemamodel.IndexPart{{Expr: "lower(a)", Collation: "C"}, descending}},
		{dialect: "yugabytedb", keys: "(a) HASH, b DESC", want: []schemamodel.IndexPart{{Name: "a", Sharding: "HASH"}, {Name: "b", Desc: true, Sharding: "RANGE"}}},
	} {
		t.Run(test.dialect+" "+test.keys, func(t *testing.T) {
			c := qt.New(t)
			statements := must.Must(parser.NewParser("CREATE INDEX i ON t ("+test.keys+")", parser.WithDialect(test.dialect)).Parse())
			node, ok := statements.Statements[0].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)

			c.Assert(sqlschema.ToIndex(node, test.dialect).Parts, qt.DeepEquals, test.want)
		})
	}
}
