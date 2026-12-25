package clickhouse_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
)

// A table without ORDER BY takes its sorting key from its primary-key columns,
// written quoted, and a PRIMARY KEY the declaration states bare is read as the
// same columns: `id` and id name one column, so the key is a prefix of itself.
func TestCreateTable_ABarePrimaryKeyIsAPrefixOfTheQuotedDerivedKey(t *testing.T) {
	c := qt.New(t)
	tbl := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
		AddColumn(ast.NewColumn("v", "BIGINT").SetNotNull())
	tbl.SetOption("ENGINE", "MergeTree")
	tbl.SetOption("PRIMARY_KEY", "id")

	c.Assert(render(t, tbl), qt.Equals, "CREATE TABLE `t` (\n  `id` Int64,\n  `v` Int64\n) ENGINE = MergeTree ORDER BY (`id`) PRIMARY KEY (id);\n\n")
}

// A nullable column a sorting key names quoted is refused as a key column that
// must be NOT NULL, as the same column named bare is. The quoted name is read
// as one entry of the key even where it holds a comma or a parenthesis.
func TestCreateTable_AQuotedKeyColumnMustBeNotNull(t *testing.T) {
	for _, test := range []struct {
		name, column, quoted string
	}{
		{name: "a comment marker", column: "c -- d", quoted: "`c -- d`"},
		{name: "a comma", column: "a, b", quoted: "`a, b`"},
		{name: "a parenthesis", column: "a)b", quoted: "`a)b`"},
		{name: "a backtick", column: "a`b", quoted: "`a``b`"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
				AddColumn(ast.NewColumn(test.column, "BIGINT"))
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", "id, "+test.quoted)

			c.Assert(renderErr(tbl), qt.ErrorMatches, regexp.QuoteMeta(`clickhouse: rendering column "`+test.column+`" on table "t": clickhouse: column "`+test.column+
				`" is part of the sorting/primary key and must be NOT NULL (add not_null="true" or remove it from order_by/primary_key)`))
		})
	}
}

// A DROP INDEX with no table is written as a comment, and a line ending in
// the index name stays inside it: the writer escapes every text argument of a
// -- line, so the newline is written as \n. Written as it is,
// i<newline>DROP TABLE t would end the comment and leave a statement after it.
func TestDropIndex_ANameIsWrittenInsideTheSkippedComment(t *testing.T) {
	c := qt.New(t)
	drop := ast.NewDropIndex("i\nDROP TABLE t")

	c.Assert(render(t, drop), qt.Equals,
		"-- CLICKHOUSE: DROP INDEX i\\nDROP TABLE t skipped (no target table; ClickHouse requires ALTER TABLE ... DROP INDEX)\n")
}

// notRefusal is the refusal of a clause of table t that names the column
// written, which the server would store in a form it cannot read back.
func notRefusal(clause, written string) string {
	return regexp.QuoteMeta(`unsupported feature: ClickHouse: the `+clause+` of table "t" names `+written+
		`; releases before 26.11 store that name as the bare word not, the NOT operator`) + `.*`
}

// The sorting key derived from the primary-key columns quotes every name, so
// a primary-key column named not, in any case, is a column there, and the
// table is refused before anything is written.
func TestCreateTable_ADerivedKeyOverNotIsRefused(t *testing.T) {
	for _, column := range []string{"not", "NOT", "Not"} {
		t.Run(column, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
				AddColumn(ast.NewColumn(column, "BIGINT").SetPrimary())
			tbl.SetOption("ENGINE", "MergeTree")

			err := renderErr(tbl)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, notRefusal("ORDER BY", "`"+column+"`"))
		})
	}
}

// A stated storage clause that names a column called not, alone or nested,
// is refused the same way, the arguments of the engine among them.
func TestCreateTable_AQuotedNotInAStorageClauseIsRefused(t *testing.T) {
	for _, test := range []struct {
		name, option, value, clause, written string
	}{
		{name: "engine arguments", option: "ENGINE", value: "SummingMergeTree((`not`))", clause: "ENGINE", written: "`not`"},
		{name: "a double-quoted engine argument", option: "ENGINE", value: `ReplacingMergeTree("not")`, clause: "ENGINE", written: `"not"`},
		{name: "an ORDER BY tuple", option: "ORDER_BY", value: "(id, `not`)", clause: "ORDER BY", written: "`not`"},
		{name: "a PRIMARY KEY", option: "PRIMARY_KEY", value: "`not`", clause: "PRIMARY KEY", written: "`not`"},
		{name: "a PARTITION BY call", option: "PARTITION_BY", value: "abs(`not`)", clause: "PARTITION BY", written: "`not`"},
		{name: "a SAMPLE BY", option: "SAMPLE_BY", value: "intHash32(`not`)", clause: "SAMPLE BY", written: "`not`"},
		{name: "a TTL", option: "TTL", value: "toDate('2100-01-01') + `not`", clause: "TTL", written: "`not`"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
				AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull())
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption(test.option, test.value)

			err := renderErr(tbl)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, notRefusal(test.clause, test.written))
		})
	}
}

// An engine whose arguments name another column of a table holding a column
// not renders: the refusal reads the names a clause writes, not the columns
// the table holds.
func TestCreateTable_AnEngineThatNamesAnotherColumnRenders(t *testing.T) {
	c := qt.New(t)
	tbl := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
		AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull()).
		AddColumn(ast.NewColumn("ver", "BIGINT").SetNotNull())
	tbl.SetOption("ENGINE", "ReplacingMergeTree(ver)")

	c.Assert(render(t, tbl), qt.Equals, "CREATE TABLE `t` (\n  `id` Int64,\n  `not` Int64,\n  `ver` Int64\n) ENGINE = ReplacingMergeTree(ver) ORDER BY (`id`);\n\n")
}

// A skipping index, a CHECK and a MATERIALIZED column over a column not are
// refused the same way, and a column not that no expression names renders.
func TestCreateTable_AQuotedNotInAnExpressionIsRefused(t *testing.T) {
	c := qt.New(t)
	index := &ast.IndexNode{Name: "i", Table: "t", Columns: []string{"not"}}
	c.Assert(renderErr(index), qt.ErrorMatches, "unsupported feature: ClickHouse: the key of index \"i\" on table \"t\" names `not`; .*")

	checked := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull())
	checked.SetOption("ENGINE", "MergeTree")
	checked.AddConstraint(&ast.ConstraintNode{Type: ast.CheckConstraint, Name: "c", Expression: "`not` > 0"})
	c.Assert(renderErr(checked), qt.ErrorMatches, "unsupported feature: ClickHouse: the CHECK \"c\" of table \"t\" names `not`; .*")

	materialized := ast.NewColumn("v", "BIGINT").SetNotNull()
	materialized.GeneratedExpression, materialized.GeneratedKind = "`not` * 2", "MATERIALIZED"
	computed := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
		AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull()).AddColumn(materialized)
	computed.SetOption("ENGINE", "MergeTree")
	c.Assert(renderErr(computed), qt.ErrorMatches, "(?s).*unsupported feature: ClickHouse: the MATERIALIZED expression of column \"v\" names `not`; .*")

	plain := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull())
	plain.SetOption("ENGINE", "MergeTree")
	c.Assert(render(t, plain), qt.Equals, "CREATE TABLE `t` (\n  `id` Int64,\n  `not` Int64\n) ENGINE = MergeTree ORDER BY (`id`);\n\n")
}

// A view or a materialized view whose body names not is refused before
// anything is written, as a table expression is. Measured on 24.10 and
// 26.10, a body that selects the quoted column not is stored as SELECT not
// FROM t, which the server cannot read back, and an alias spelled not that the
// body names again reads back as NOT.
func TestCreateView_AQuotedNotInTheBodyIsRefused(t *testing.T) {
	for _, test := range []struct {
		name string
		node ast.Node
		want string
	}{
		{
			name: "a view",
			node: ast.NewCreateView("v").SetBody("SELECT `not` FROM t"),
			want: "unsupported feature: ClickHouse: the body of view \"v\" names `not`; .*",
		},
		{
			name: "an alias a view names again",
			node: ast.NewCreateView("v").SetBody("SELECT id AS `NOT`, `NOT` + 1 AS y FROM t"),
			want: "unsupported feature: ClickHouse: the body of view \"v\" names `NOT`; .*",
		},
		{
			name: "a materialized view",
			node: ast.NewCreateMaterializedView("mv").SetBody(`SELECT "not" FROM t`),
			want: "unsupported feature: ClickHouse: the body of materialized view \"mv\" names \"not\"; .*",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(renderErr(test.node), qt.ErrorMatches, test.want)
		})
	}
}

// A body that names other columns, the NOT operator or a string 'not' renders
// as written.
func TestCreateView_ABodyWithoutAQuotedNotRenders(t *testing.T) {
	c := qt.New(t)
	body := "SELECT id, 'not' AS s FROM t WHERE NOT (id > 0)"

	c.Assert(render(t, ast.NewCreateView("v").SetBody(body)), qt.Equals, "CREATE VIEW `v` AS\n"+body+"\n;\n")
	c.Assert(render(t, ast.NewCreateMaterializedView("mv").SetBody(body)), qt.Equals,
		"CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() AS\n"+body+"\n;\n")
}

// A nullable column the sorting key reads inside an expression, or holds on
// its own on a table that turns allow_nullable_key on, is written Nullable:
// measured on 26.3, the server accepts both, and only a Nullable key element
// on a table without the setting is refused.
func TestCreateTable_ANullableColumnTheKeyAcceptsIsWrittenNullable(t *testing.T) {
	for _, test := range []struct {
		name, orderBy, settings, want string
	}{
		{
			name: "inside ifNull", orderBy: "(id, ifNull(d, toDate('1970-01-01')))",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, ifNull(d, toDate('1970-01-01')));\n\n",
		},
		{
			name: "on its own with allow_nullable_key", orderBy: "(id, d)", settings: "allow_nullable_key = 1",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, d) SETTINGS allow_nullable_key = 1;\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).
				AddColumn(ast.NewColumn("d", "DATE"))
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", test.orderBy)
			tbl.SetOption("SETTINGS", test.settings)

			c.Assert(render(t, tbl), qt.Equals, test.want)
		})
	}
}

// A key element whose raw type holds NULL is refused like a nullable
// declaration: measured on 26.3, the server answers `Sorting key contains
// nullable columns` for Nullable(Int32) and LowCardinality(Nullable(String))
// on their own, and accepts both inside ifNull or with allow_nullable_key.
func TestCreateTable_RefusesAKeyElementWhoseTypeHoldsNull(t *testing.T) {
	for _, columnType := range []string{"Nullable(Int32)", "LowCardinality(Nullable(String))"} {
		t.Run(columnType, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("k", columnType).SetNotNull()
			column.TypeRawSQL = true
			tbl := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).AddColumn(column)
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", "(id, k)")

			err := renderErr(tbl)

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(`clickhouse: rendering column "k" on table "t": clickhouse: column "k" is part of the sorting/primary key and its type `+
				columnType+` holds NULL, which ClickHouse refuses in a key element unless the table sets allow_nullable_key = 1`))
		})
	}
}

// The same raw type renders where the key does not hold it on its own.
func TestCreateTable_RendersARawNullableTypeTheKeyAccepts(t *testing.T) {
	for _, test := range []struct {
		name, orderBy, settings, want string
	}{
		{
			name: "inside ifNull", orderBy: "(id, ifNull(k, 0))",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `k` Nullable(Int32)\n) ENGINE = MergeTree ORDER BY (id, ifNull(k, 0));\n\n",
		},
		{
			name: "on its own with allow_nullable_key", orderBy: "(id, k)", settings: "allow_nullable_key = 1",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `k` Nullable(Int32)\n) ENGINE = MergeTree ORDER BY (id, k) SETTINGS allow_nullable_key = 1;\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("k", "Nullable(Int32)").SetNotNull()
			column.TypeRawSQL = true
			tbl := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).AddColumn(column)
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", test.orderBy)
			tbl.SetOption("SETTINGS", test.settings)

			c.Assert(render(t, tbl), qt.Equals, test.want)
		})
	}
}

// A key element whose value can be NULL is refused when the table is rendered,
// as the server refuses it: a Nullable column an expression passes on to the
// element, and an element that introduces NULL itself. Measured on 26.3, the
// server answers `Sorting key contains nullable columns` to each.
func TestCreateTable_RefusesAKeyElementThatCanBeNull(t *testing.T) {
	for _, test := range []struct {
		name, orderBy, want string
	}{
		{
			name: "a Nullable column under a function", orderBy: "(id, toYYYYMM(d))",
			want: `clickhouse: rendering column "d" on table "t": clickhouse: column "d" is Nullable and the sorting/primary key reads it where its NULL reaches a key element, ` +
				`which ClickHouse refuses unless the table sets allow_nullable_key = 1; read it through ifNull, coalesce, isNull or assumeNotNull, or declare it NOT NULL`,
		},
		{
			name: "nullIf over a NOT NULL column", orderBy: "(id, nullIf(k, 0))",
			want: `unsupported feature: ClickHouse: the key of table "t" reads nullIf, which makes a key element Nullable; ` +
				`ClickHouse refuses a Nullable key element unless the table sets allow_nullable_key = 1`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).
				AddColumn(ast.NewColumn("d", "DATE")).
				AddColumn(ast.NewColumn("k", "INTEGER").SetNotNull())
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", test.orderBy)

			c.Assert(renderErr(tbl), qt.ErrorMatches, regexp.QuoteMeta(test.want))
		})
	}
}

// The same keys render where NULL cannot reach the element: the column is
// tested with IS NULL, read in a condition or cast to a type that is not
// Nullable, or the table turns allow_nullable_key on. Measured on 26.3, the
// server accepts each. A NULL-safe comparison renders on 25.10 and newer
// (TestRenderStoredNullSafeComparison_HappyPath).
func TestCreateTable_RendersAKeyElementThatCannotBeNull(t *testing.T) {
	for _, test := range []struct {
		name, orderBy, settings, want string
	}{
		{
			name: "IS NULL", orderBy: "(id, d IS NULL)",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, d IS NULL);\n\n",
		},
		{
			name: "the condition of if", orderBy: "(id, if(d > toDate(0), 1, 0))",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, if(d > toDate(0), 1, 0));\n\n",
		},
		{
			name: "a CASE condition", orderBy: "(id, CASE WHEN d > toDate(0) THEN 1 ELSE 0 END)",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, CASE WHEN d > toDate(0) THEN 1 ELSE 0 END);\n\n",
		},
		{
			name: "a cast to a type that is not Nullable", orderBy: "(id, d::Date)",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, d::Date);\n\n",
		},
		{
			name: "a function with allow_nullable_key", orderBy: "(id, toYYYYMM(d))", settings: "allow_nullable_key = 1",
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `d` Nullable(Date)\n) ENGINE = MergeTree ORDER BY (id, toYYYYMM(d)) SETTINGS allow_nullable_key = 1;\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).AddColumn(ast.NewColumn("d", "DATE"))
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption("ORDER_BY", test.orderBy)
			tbl.SetOption("SETTINGS", test.settings)

			c.Assert(render(t, tbl), qt.Equals, test.want)
		})
	}
}

// A key element whose value holds NULL inside an array or a tuple is refused
// when the table is rendered, as the server refuses it: measured on 26.3, the
// server answers `Sorting key contains nullable columns` for arr, arr[1] and
// t.1 over arr Array(Nullable(Int32)) and t Tuple(a Nullable(Int32), b Int32).
func TestCreateTable_RefusesAKeyElementThatHoldsNullInside(t *testing.T) {
	for _, test := range []struct {
		name, orderBy, element string
	}{
		{name: "an array that holds NULL", orderBy: "(id, arr)", element: "arr"},
		{name: "an element of it", orderBy: "(id, arr[1])", element: "arr[1]"},
		{name: "the Nullable element of a tuple", orderBy: "(id, t.1)", element: "t.1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := renderErr(nestedNullTable(test.orderBy))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(`unsupported feature: ClickHouse: the key of table "t" holds `+test.element+
				`, whose value holds NULL inside it; ClickHouse refuses such a key element unless the table sets allow_nullable_key = 1`))
		})
	}
}

// The same columns render in a key that reads them through a function, or
// reads the element of the tuple that holds no NULL: measured on 26.3, the
// server accepts length(arr) and t.2.
func TestCreateTable_RendersAKeyElementOverAValueThatHoldsNull(t *testing.T) {
	c := qt.New(t)

	got := render(t, nestedNullTable("(id, length(arr), t.2)"))

	c.Assert(got, qt.Equals, "CREATE TABLE `t` (\n  `id` Int64,\n  `arr` Array(Nullable(Int32)),\n  `t` Tuple(a Nullable(Int32), b Int32)\n"+
		") ENGINE = MergeTree ORDER BY (id, length(arr), t.2);\n\n")
}

// nestedNullTable is table t with an array and a tuple that hold NULL, sorted
// by orderBy.
func nestedNullTable(orderBy string) *ast.CreateTableNode {
	arr := ast.NewColumn("arr", "Array(Nullable(Int32))").SetNotNull()
	arr.TypeRawSQL = true
	tuple := ast.NewColumn("t", "Tuple(a Nullable(Int32), b Int32)").SetNotNull()
	tuple.TypeRawSQL = true
	tbl := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).AddColumn(arr).AddColumn(tuple)
	tbl.SetOption("ENGINE", "MergeTree")
	tbl.SetOption("ORDER_BY", orderBy)
	return tbl
}

// A target that keeps a quoted not quoted, as ClickHouse 26.11 does
// (capability.StoredQuotedNot), takes every expression the refusals above
// stop: each renders with the name as written. The same nodes are refused
// under ClickHouse2510, so the key, not the node, decides.
func TestRender_AQuotedNotRendersWhereTheTargetKeepsIt(t *testing.T) {
	sorted := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
		AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull())
	sorted.SetOption("ENGINE", "MergeTree")
	sorted.SetOption("ORDER_BY", "(id, `not`)")

	checked := ast.NewCreateTable("t").AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).AddColumn(ast.NewColumn("not", "BIGINT").SetNotNull())
	checked.SetOption("ENGINE", "MergeTree")
	checked.AddConstraint(&ast.ConstraintNode{Type: ast.CheckConstraint, Name: "c", Expression: "`not` > 0"})

	for _, test := range []struct {
		name string
		node ast.Node
		want string
	}{
		{
			name: "an ORDER BY tuple",
			node: sorted,
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `not` Int64\n) ENGINE = MergeTree ORDER BY (id, `not`);\n\n",
		},
		{
			name: "a CHECK",
			node: checked,
			want: "CREATE TABLE `t` (\n  `id` Int64,\n  `not` Int64,\n  CONSTRAINT `c` CHECK (`not` > 0)\n) ENGINE = MergeTree ORDER BY (`id`);\n\n",
		},
		{
			name: "a view body",
			node: ast.NewCreateView("v").SetBody("SELECT `not` FROM t"),
			want: "CREATE VIEW `v` AS\nSELECT `not` FROM t\n;\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := clickhouse.NewWithCapabilities(capability.ClickHouse2611()).Render(test.node)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			_, refused := clickhouse.NewWithCapabilities(capability.ClickHouse2510()).Render(test.node)
			c.Assert(refused, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		})
	}
}

// Each part of a dotted name may have its own quotes: `n`.`v` and n.v name one
// column, so the primary key is a prefix of the sorting key.
func TestCreateTable_ADottedKeyNameInOtherQuotesIsAPrefix(t *testing.T) {
	c := qt.New(t)
	tbl := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "BIGINT").SetNotNull()).
		AddColumn(ast.NewColumn("n", "Nested(v UInt8)").SetNotNull())
	tbl.SetOption("ENGINE", "MergeTree")
	tbl.SetOption("ORDER_BY", "(n.v, id)")
	tbl.SetOption("PRIMARY_KEY", "`n`.`v`")

	c.Assert(render(t, tbl), qt.Contains, "ORDER BY (n.v, id) PRIMARY KEY (`n`.`v`)")
}
