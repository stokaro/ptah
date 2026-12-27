package viewcolumns_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// sameEverywhere are expressions each engine that reads one reads alike.
var sameEverywhere = []string{
	"1.5e3", "w * 1.5e3", "1e6", "1E-3", "1.5e+10", "w * 2.0E-3 + 1", "-1.5e3", ".5e2", "1.e3", "5.", "w*.5", "0x1F", "1_000", "1_000.5",
	"a IS NULL", "a IS NOT NULL", "a IS NOT TRUE", "a IS FALSE OR b", "a AND b IS TRUE", "NOT a", "- a", "a LIKE b ESCAPE 'x'", "a NOT LIKE b",
	"a BETWEEN 1 AND b", "a NOT IN (1, 2)", "EXISTS (SELECT 1 FROM u)", "a = ANY (SELECT 1)", "CASE WHEN a THEN b END", "CASE a WHEN 1 THEN 2 ELSE c END",
	"count(*)", "sum(a) OVER (ORDER BY b)", "sum(a) OVER w", "(a)", "(SELECT max(x) FROM u)", "a.b.c", "'x' 'y'", "DATE '2020-01-01'", "x'41'",
	"a || ' FROM '", "CAST(a AS double precision)", "current_user", "a IS DISTINCT FROM b", "a COLLATE nocase",
}

// expressionsByDialect are expressions whose last word belongs to them on the
// engine, so leaving it out would give another value.
var expressionsByDialect = map[string][]string{
	"postgres": {
		"a IS JSON", "a IS JSON OBJECT", "a IS JSON SCALAR", "a IS JSON VALUE", "a IS JSON ARRAY", "a IS NOT JSON OBJECT", "NOT a IS JSON OBJECT",
		"a IS JSON WITH UNIQUE", "a IS JSON WITH UNIQUE KEYS", "a IS JSON OBJECT WITH UNIQUE KEYS", "a IS JSON WITHOUT UNIQUE KEYS",
		"a IS NORMALIZED", "a IS NFC NORMALIZED", "a IS NFD NORMALIZED", "a IS NFKC NORMALIZED", "a IS NOT NFKD NORMALIZED", "a IS NOT NORMALIZED",
		"a IS UNKNOWN", "a IS DOCUMENT", "a IS NOT DOCUMENT", "a IS OF (int)", "a ISNULL", "a NOTNULL",
		"a::double precision", "a::character varying", "a::bit varying(3)", "a::national character varying(3)", "a::int[]", "a::int ARRAY",
		"a::timestamp with time zone", "a::time(3) without time zone", "a::interval day to second", "a::interval hour", "a::interval(3)", `a::public."T y"`, `a::"char"`,
		"a::numeric(10,2)", "1.5e3::numeric", "a::int8range * b", "INTERVAL '1' DAY", "INTERVAL '1' WEEK", "INTERVAL '1' DAY TO SECOND(3)", "interval(3) '1'",
		"interval '1 day' * a", "a AT TIME ZONE 'UTC'", "a AT TIME ZONE b", "a AT LOCAL", "time '10:00' AT TIME ZONE 'x'", `a COLLATE "C"`, `a COLLATE pg_catalog."C"`,
		"a OPERATOR(pg_catalog.+) b", "a SIMILAR TO b", "a OVERLAPS b", "(a, b) OVERLAPS (c, d)", "a BETWEEN SYMMETRIC 1 AND b", "a[1]", "(a).b", "ARRAY[1, 2]",
		"ARRAY(SELECT 1)", "count(*) FILTER (WHERE a > 1)", "percentile_cont(0.5) WITHIN GROUP (ORDER BY a)", `U&"x" UESCAPE '!'`, `E'x\'y'`, "$$x FROM$$",
		"t.* IS NOT NULL", "t.*::text", "t.* NOT IN (SELECT 1)", "t.* = u.*", "COLLATION FOR (a)", "a -> 'x' ->> 'y'", "a ?| b", "a @@ b", "|/ a", "a ^ b", "GROUPING(a)", "xmlparse(document a)", "a IS NOT DISTINCT FROM b",
	},
	"mysql": {
		"a + INTERVAL 1 WEEK", "a + INTERVAL b QUARTER", "a + INTERVAL (b+1) WEEK", "a - INTERVAL 5 MICROSECOND", "a - INTERVAL -5 DAY", "a + INTERVAL b+1 MONTH",
		"a + INTERVAL '1:2' HOUR_MINUTE", "a + INTERVAL 1 DAY_SECOND", "a + INTERVAL '1' + 1 DAY", "a + INTERVAL 1 SQL_TSI_WEEK", "INTERVAL(a, 1, 2)",
		"a COLLATE utf8mb4_bin", "_utf8mb4 'x'", `_utf8mb4 "x"`, `'x' "y"`, "_utf8mb4'x' COLLATE utf8mb4_bin", "BINARY a", "a DIV b", "a MOD b", "a SOUNDS LIKE b",
		"a MEMBER OF ('[1]')", "a REGEXP b", "a RLIKE b", "a XOR b", "a->'$.x'", "a <=> b", "@@version", "MATCH(a) AGAINST ('x' IN BOOLEAN MODE)",
		"CONVERT(a USING utf8mb4)", "`a`.`b`", "b'1'", "CURRENT_TIMESTAMP", "offset", "offset + 1", "`offset`", "minus", "MOD(a, 2)", "NOT MOD(a, 2)", "a AND MOD(offset, 2)",
		"CASE WHEN offset > 5 THEN limit ELSE window END", "a BETWEEN offset AND limit", "NEXT VALUE FOR s",
	},
	"sqlite": {"a IS NOT 5", "a IS b", "a IS NOT b", "a NOT NULL", "a GLOB b", "a MATCH b", "a COLLATE NOCASE", "offset", "x'00'"},
	"sqlserver": {
		"a COLLATE Latin1_General_CI_AS", "[a]", "[a b].[c]", "N'x'", "a AT TIME ZONE 'UTC'", "$5", "IIF(a = 1, 1, 2)", "NEXT VALUE FOR s", "NEXT VALUE FOR dbo.s OVER (ORDER BY a)", "1.5e3",
	},
	"oracle": {
		"CONNECT_BY_ROOT a", "PRIOR a", "INTERVAL '1' DAY(3)", "INTERVAL '1' DAY(3) TO SECOND", "MAX(a) KEEP (DENSE_RANK FIRST ORDER BY b)",
		"FIRST_VALUE(a) IGNORE NULLS OVER (ORDER BY b)", "a MULTISET UNION b", "a MULTISET EXCEPT DISTINCT b", "a IS A SET", "a IS NOT EMPTY", "a IS NAN",
		"a IS OF TYPE (t)", "a IS JSON STRICT", "a IS JSON FORMAT JSON", "a IS JSON FORMAT JSON STRICT", "a.extract('/x').getStringVal()", "1.5f", "1.5e3d", "q'[x, FROM y]'", "SYSDATE",
	},
	"clickhouse": {
		"a + INTERVAL 1 WEEK", "now() - INTERVAL 1 QUARTER", "INTERVAL 5 NANOSECOND", "a::Nullable(String)", "a::Int8 Unsigned", "a ? b : c", "x -> x + 1", "[1, 2][1]",
		"tuple(1, 2).1", "quantile(0.5)(a)", "a.b.:Int64", "a.1.2", "a GLOBAL IN b", "a GLOBAL NOT IN b", "0x1.8p1", "1.5e-3",
	},
	"": {"a IS JSON OBJECT", "a + INTERVAL 1 WEEK", "w * 1.5e3", "CONNECT_BY_ROOT a"},
}

// TestWithAliases_KeepsTheExpression_HappyPath pins that the declared name is
// added to an expression and nothing is taken from it. A name after an
// expression is often a part of it, and without that part the view returns
// other values, which no diagnostic would report.
func TestWithAliases_KeepsTheExpression_HappyPath(t *testing.T) {
	for dialect, expressions := range expressionsByDialect {
		t.Run("dialect "+dialect, func(t *testing.T) {
			c := qt.New(t)
			for _, expression := range slices.Concat(sameEverywhere, expressions) {
				alone, aloneErr := viewcolumns.WithAliases("SELECT "+expression, dialect, []string{"n"})
				between, betweenErr := viewcolumns.WithAliases("SELECT a, "+expression+", b FROM t", dialect, []string{"n", "m", "k"})

				c.Check(aloneErr, qt.IsNil, qt.Commentf("%s", expression))
				c.Check(alone, qt.Equals, "SELECT "+expression+" AS n")
				c.Check(betweenErr, qt.IsNil, qt.Commentf("%s", expression))
				c.Check(between, qt.Equals, "SELECT a AS n, "+expression+" AS m, b AS k FROM t")
			}
		})
	}
}

// TestWithAliases_ReplacesAnAliasWithoutAS_HappyPath pins the items whose last
// name is an alias of its own for certain: the tokens before it are an
// expression that no word of that kind goes on with.
func TestWithAliases_ReplacesAnAliasWithoutAS_HappyPath(t *testing.T) {
	for _, row := range []struct{ dialect, item, want string }{
		{dialect: "postgres", item: "a lbl", want: "a"},
		{dialect: "postgres", item: `a "Lbl"`, want: "a"},
		{dialect: "postgres", item: "1.5e3 lbl", want: "1.5e3"},
		{dialect: "postgres", item: "w * 1e6 lbl", want: "w * 1e6"},
		{dialect: "postgres", item: "a IS JSON OBJECT lbl", want: "a IS JSON OBJECT"},
		{dialect: "postgres", item: "a IS NULL lbl", want: "a IS NULL"},
		{dialect: "postgres", item: `a COLLATE "C" lbl`, want: `a COLLATE "C"`},
		{dialect: "postgres", item: "a::double precision lbl", want: "a::double precision"},
		{dialect: "postgres", item: "a::timestamp with time zone lbl", want: "a::timestamp with time zone"},
		{dialect: "postgres", item: "INTERVAL '1' DAY lbl", want: "INTERVAL '1' DAY"},
		{dialect: "postgres", item: "(a).b lbl", want: "(a).b"},
		{dialect: "postgres", item: "E'a' lbl", want: "E'a'"},
		{dialect: "postgres", item: "CASE a WHEN 1 THEN 2 END lbl", want: "CASE a WHEN 1 THEN 2 END"},
		{dialect: "postgres", item: "sum(a) FILTER (WHERE a > 0) OVER w lbl", want: "sum(a) FILTER (WHERE a > 0) OVER w"},
		{dialect: "mysql", item: "NOW() + INTERVAL 1 WEEK lbl", want: "NOW() + INTERVAL 1 WEEK"},
		{dialect: "mysql", item: "a week", want: "a"},
		{dialect: "mysql", item: "a `lbl`", want: "a"},
		{dialect: "mysql", item: "a offset", want: "a"},
		{dialect: "sqlserver", item: "[a] [lbl]", want: "[a]"},
		{dialect: "oracle", item: "FIRST_VALUE(a) IGNORE NULLS OVER (ORDER BY b) lbl", want: "FIRST_VALUE(a) IGNORE NULLS OVER (ORDER BY b)"},
		{dialect: "clickhouse", item: "INTERVAL 1 HOUR lbl", want: "INTERVAL 1 HOUR"},
	} {
		t.Run(row.dialect+" "+row.item, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases("SELECT "+row.item+" FROM t", row.dialect, []string{"n"})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, "SELECT "+row.want+" AS n FROM t")
		})
	}
}

// TestWithAliases_RefusesADoubt_FailurePath pins the items in which the last
// name can be an alias or a part of an expression this reader does not know.
// The error quotes the item and says how to write it.
func TestWithAliases_RefusesADoubt_FailurePath(t *testing.T) {
	for _, row := range []struct{ dialect, item string }{
		{dialect: "postgres", item: "a IS SOMETHING ELSE_"},
		{dialect: "postgres", item: "a WHATEVER b"},
		{dialect: "postgres", item: "a PRECISION"},
		{dialect: "mysql", item: "a + INTERVAL 1 FORTNIGHT"},
		{dialect: "clickhouse", item: "a APPLY b"},
	} {
		t.Run(row.item, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases("SELECT "+row.item+" FROM t", row.dialect, []string{"n"})

			c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
			c.Assert(err.Error(), qt.Contains, "cannot tell the expression from its alias in \""+row.item+"\"; write AS before the alias")
			c.Assert(got, qt.Equals, "")
		})
	}
}
