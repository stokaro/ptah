package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// A view whose body holds an expression the server stores in a spelling of
// its own plans nothing when the declaration asks the same query. The held
// bodies are those MySQL 26.10 and MariaDB 12.3 store for the declared one on
// a session in utf8mb4, read from one database: a unary minus over its operand in parentheses
// (stokaro/ptah#7082), a derived table's columns named by the server
// (stokaro/ptah#7085), and COUNT(*), a condition in parentheses, EXTRACT,
// SUBSTRING, CAST and a named window (stokaro/ptah#7059).
func TestMySQLViewExpression_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, declared, mysql, mariadb string }{
		{
			name:     "a negative number in a call",
			declared: "SELECT id, ABS(-3) AS b FROM t",
			mysql:    "select `t`.`id` AS `id`,abs(-(3)) AS `b` from `t`",
			mariadb:  "select `t`.`id` AS `id`,abs(-3) AS `b` from `t`",
		},
		{
			name:     "a negated column, a negative number and a subtraction",
			declared: "SELECT -a AS x, - a AS y, -1.5e3 AS v, 1 - -3 AS m, GREATEST(-1, -2) AS g FROM t",
			mysql:    "select -(`t`.`a`) AS `x`,-(`t`.`a`) AS `y`,-(1.5e3) AS `v`,(1 - -(3)) AS `m`,greatest(-(1),-(2)) AS `g` from `t`",
			mariadb:  "select -`t`.`a` AS `x`,-`t`.`a` AS `y`,-1.5e3 AS `v`,1 - -3 AS `m`,greatest(-1,-2) AS `g` from `t`",
		},
		{
			name:     "a negative number in a condition",
			declared: "SELECT id FROM t WHERE a > -3",
			mysql:    "select `t`.`id` AS `id` from `t` where (`t`.`a` > -(3))",
			mariadb:  "select `t`.`id` AS `id` from `t` where `t`.`a` > -3",
		},
		{
			name:     "a derived table with a column list",
			declared: "SELECT d.c FROM (SELECT 4) AS d (c)",
			mysql:    "select `d`.`c` AS `c` from (select 4 AS `4`) `d` (`c`)",
			mariadb:  "select `d`.`c` AS `c` from (select 4 AS `4`) `d`(`c`)",
		},
		{
			name:     "a derived table of two columns without AS",
			declared: "SELECT d.c, d.e FROM (SELECT 1, 2) d (c, e)",
			mysql:    "select `d`.`c` AS `c`,`d`.`e` AS `e` from (select 1 AS `1`,2 AS `2`) `d` (`c`,`e`)",
			mariadb:  "select `d`.`c` AS `c`,`d`.`e` AS `e` from (select 1 AS `1`,2 AS `2`) `d`(`c`,`e`)",
		},
		{
			name:     "a derived table whose query names its column",
			declared: "SELECT d.c FROM (SELECT id AS k FROM t) AS d (c)",
			mysql:    "select `d`.`c` AS `c` from (select `t`.`id` AS `k` from `t`) `d` (`c`)",
			mariadb:  "select `d`.`c` AS `c` from (select `t`.`id` AS `k` from `t`) `d`(`c`)",
		},
		{
			name:     "a derived table of an expression and a string",
			declared: "SELECT d.c, d.e FROM (SELECT 1 + 2, 'x') AS d (c, e)",
			mysql:    "select `d`.`c` AS `c`,`d`.`e` AS `e` from (select (1 + 2) AS `1 + 2`,'x' AS `x`) `d` (`c`,`e`)",
			mariadb:  "select `d`.`c` AS `c`,`d`.`e` AS `e` from (select 1 + 2 AS `1 + 2`,'x' AS `x`) `d`(`c`,`e`)",
		},
		{
			name:     "COUNT(*) under an alias and in a HAVING",
			declared: "SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 1 AND a > 0",
			mysql:    "select `t`.`a` AS `a`,count(0) AS `n` from `t` group by `t`.`a` having ((count(0) > 1) and (`t`.`a` > 0))",
			mariadb:  "select `t`.`a` AS `a`,count(0) AS `n` from `t` group by `t`.`a` having count(0) > 1 and `t`.`a` > 0",
		},
		{
			name:     "an AND of comparisons",
			declared: "SELECT id FROM t WHERE a > 1 AND id < 5",
			mysql:    "select `t`.`id` AS `id` from `t` where ((`t`.`a` > 1) and (`t`.`id` < 5))",
			mariadb:  "select `t`.`id` AS `id` from `t` where `t`.`a` > 1 and `t`.`id` < 5",
		},
		{
			name:     "an OR grouped under an AND",
			declared: "SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5",
			mysql:    "select `t`.`id` AS `id` from `t` where (((`t`.`a` > 1) or (`t`.`a` < 0)) and (`t`.`id` < 5))",
			mariadb:  "select `t`.`id` AS `id` from `t` where (`t`.`a` > 1 or `t`.`a` < 0) and `t`.`id` < 5",
		},
		{
			name:     "an AND under an OR",
			declared: "SELECT id FROM t WHERE a > 1 OR a < 0 AND id < 5",
			mysql:    "select `t`.`id` AS `id` from `t` where ((`t`.`a` > 1) or ((`t`.`a` < 0) and (`t`.`id` < 5)))",
			mariadb:  "select `t`.`id` AS `id` from `t` where `t`.`a` > 1 or `t`.`a` < 0 and `t`.`id` < 5",
		},
		{
			name:     "an IN list and a LIKE",
			declared: "SELECT id FROM t WHERE a IN (1, 2) AND s LIKE 'x%'",
			mysql:    "select `t`.`id` AS `id` from `t` where ((`t`.`a` in (1,2)) and (`t`.`s` like 'x%'))",
			mariadb:  "select `t`.`id` AS `id` from `t` where `t`.`a` in (1,2) and `t`.`s` like 'x%'",
		},
		{
			name:     "a subquery in IN and SUBSTRING of a CAST",
			declared: "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE d IS NULL) AND SUBSTRING(CAST(d AS CHAR) FROM 2) <> 'x'",
			mysql: "select `t`.`id` AS `id` from `t` where (`t`.`id` in (select `t`.`id` from `t` where (`t`.`d` is null)) " +
				"and (substr(cast(`t`.`d` as char charset utf8mb4),2) <> 'x'))",
			mariadb: "select `t`.`id` AS `id` from `t` where `t`.`id` in (select `t`.`id` from `t` where `t`.`d` is null) " +
				"and substr(cast(`t`.`d` as char charset utf8mb4),2) <> 'x'",
		},
		{
			name:     "SUBSTRING, SUBSTR and MID",
			declared: "SELECT SUBSTRING(s, 2) AS x1, SUBSTRING(s FROM 2 FOR 3) AS x2, SUBSTR(s, 2, 3) AS x3, MID(s, 2, 3) AS x4 FROM t",
			mysql:    "select substr(`t`.`s`,2) AS `x1`,substr(`t`.`s`,2,3) AS `x2`,substr(`t`.`s`,2,3) AS `x3`,substr(`t`.`s`,2,3) AS `x4` from `t`",
			mariadb:  "select substr(`t`.`s`,2) AS `x1`,substr(`t`.`s`,2,3) AS `x2`,substr(`t`.`s`,2,3) AS `x3`,substr(`t`.`s`,2,3) AS `x4` from `t`",
		},
		{
			name:     "a CAST to CHAR, CONVERT and a CAST to another type",
			declared: "SELECT CAST(d AS CHAR) AS c1, CAST(d AS CHAR(10)) AS c2, CAST(d AS CHAR CHARACTER SET latin1) AS c3, CONVERT(d, CHAR) AS c4, CAST(a AS SIGNED) AS c5 FROM t",
			mysql: "select cast(`t`.`d` as char charset utf8mb4) AS `c1`,cast(`t`.`d` as char(10) charset utf8mb4) AS `c2`," +
				"cast(`t`.`d` as char charset latin1) AS `c3`,cast(`t`.`d` as char charset utf8mb4) AS `c4`,cast(`t`.`a` as signed) AS `c5` from `t`",
			mariadb: "select cast(`t`.`d` as char charset utf8mb4) AS `c1`,cast(`t`.`d` as char(10) charset utf8mb4) AS `c2`," +
				"cast(`t`.`d` as char charset latin1) AS `c3`,cast(`t`.`d` as char charset utf8mb4) AS `c4`,cast(`t`.`a` as signed) AS `c5` from `t`",
		},
		{
			name:     "EXTRACT, TRIM and POSITION",
			declared: "SELECT EXTRACT(YEAR FROM d) AS y, TRIM(LEADING 'x' FROM s) AS tr, POSITION('a' IN s) AS po FROM t",
			mysql:    "select extract(year from `t`.`d`) AS `y`,trim(leading 'x' from `t`.`s`) AS `tr`,locate('a',`t`.`s`) AS `po` from `t`",
			mariadb:  "select extract(year from `t`.`d`) AS `y`,trim(leading 'x' from `t`.`s`) AS `tr`,locate('a',`t`.`s`) AS `po` from `t`",
		},
		{
			name:     "a named window",
			declared: "SELECT id, ROW_NUMBER() OVER w AS rn FROM t WINDOW w AS (ORDER BY id)",
			mysql:    "select `t`.`id` AS `id`,row_number() OVER `w` AS `rn` from `t` window `w` AS (ORDER BY `t`.`id` ) ",
			mariadb:  "select `t`.`id` AS `id`,row_number() over ( order by `t`.`id`) AS `rn` from `t`",
		},
		{
			name: "a named window with a frame beside an inline one",
			declared: "SELECT id, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id) AS rn, SUM(a) OVER w AS sa FROM t " +
				"WINDOW w AS (PARTITION BY a ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
			mysql: "select `t`.`id` AS `id`,row_number() OVER (PARTITION BY `t`.`a` ORDER BY `t`.`id` )  AS `rn`,sum(`t`.`a`) OVER `w` AS `sa` " +
				"from `t` window `w` AS (PARTITION BY `t`.`a` ORDER BY `t`.`id` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ",
			mariadb: "select `t`.`id` AS `id`,row_number() over ( partition by `t`.`a` order by `t`.`id`) AS `rn`,sum(`t`.`a`) over " +
				"( partition by `t`.`a` order by `t`.`id` rows between  unbounded  preceding  and  current row ) AS `sa` from `t`",
		},
		{
			name:     "a window that adds to a named one",
			declared: "SELECT id, RANK() OVER (w ORDER BY id) AS r FROM t WINDOW w AS (PARTITION BY a)",
			mysql:    "select `t`.`id` AS `id`,rank() OVER (`w` ORDER BY `t`.`id` )  AS `r` from `t` window `w` AS (PARTITION BY `t`.`a` ) ",
			mariadb:  "select `t`.`id` AS `id`,rank() over ( partition by `t`.`a` order by `t`.`id`) AS `r` from `t`",
		},
	} {
		for _, engine := range []struct{ dialect, held string }{{"mysql", test.mysql}, {"mariadb", test.mariadb}} {
			t.Run(engine.dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				desired, held := mysqlLocalViewBodies(test.declared, engine.held)

				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions(engine.dialect, "utf8mb4", "utf8mb4_general_ci"),
					must.Must(builtin.New()))

				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, 0)
				c.Assert(diff.HasChanges(), qt.IsFalse)
			})
		}
	}
}

// A declaration that asks another query than the stored one is still a
// change, whatever spelling the server stores it in. Each held body is one
// MySQL 26.10 or MariaDB 12.3 stores for another declaration: an operand the
// minus does not reach alone, another count, a group an OR needs, a derived
// table whose query reads the name the server gave a column, the last operand
// of a derived table's expression, which is not a name the server gave it,
// the outer table's column in a correlated subquery, another window, another character set, and a number the qualifier walk must
// not read as a name in front of a dot.
func TestMySQLViewExpression_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "another negative number", dialect: "mysql",
			declared: "SELECT id, ABS(-3) AS b FROM t",
			held:     "select `t`.`id` AS `id`,abs(-(4)) AS `b` from `t`",
		},
		{
			name: "a minus over a sum against one over its first operand", dialect: "mariadb",
			declared: "SELECT -(a + 1) AS z FROM t",
			held:     "select -`t`.`a` + 1 AS `z` from `t`",
		},
		{
			name: "a subtraction against a negative number", dialect: "mysql",
			declared: "SELECT 1 - 3 AS m FROM t",
			held:     "select (1 - -(3)) AS `m` from `t`",
		},
		{
			name: "COUNT of a column against COUNT(*)", dialect: "mysql",
			declared: "SELECT COUNT(id) AS n FROM t",
			held:     "select count(0) AS `n` from `t`",
		},
		{
			name: "an OR grouped under an AND against an AND under an OR", dialect: "mysql",
			declared: "SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5",
			held:     "select `t`.`id` AS `id` from `t` where ((`t`.`a` > 1) or ((`t`.`a` < 0) and (`t`.`id` < 5)))",
		},
		{
			name: "an OR grouped under an AND against an AND under an OR", dialect: "mariadb",
			declared: "SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5",
			held:     "select `t`.`id` AS `id` from `t` where `t`.`a` > 1 or `t`.`a` < 0 and `t`.`id` < 5",
		},
		{
			name: "a derived table of another number", dialect: "mysql",
			declared: "SELECT d.c FROM (SELECT 4) AS d (c)",
			held:     "select `d`.`c` AS `c` from (select 5 AS `5`) `d` (`c`)",
		},
		{
			name: "a derived table ordered by the name of another column", dialect: "mysql",
			declared: "SELECT d.c FROM (SELECT a AS k, id FROM t ORDER BY k LIMIT 1) AS d (c, e)",
			held:     "select `d`.`c` AS `c` from (select `t`.`a` AS `a`,`t`.`id` AS `k` from `t` order by `k` limit 1) `d` (`c`,`e`)",
		},
		{
			name: "a derived table of another sum", dialect: "mysql",
			declared: "SELECT q.c FROM (SELECT a + 2 FROM t) AS q (c)",
			held:     "select `q`.`c` AS `c` from (select (`t`.`a` + 1) AS `a + 1` from `t`) `q` (`c`)",
		},
		{
			name: "a derived table of another product", dialect: "mariadb",
			declared: "SELECT q.c FROM (SELECT a * 3 FROM t) AS q (c)",
			held:     "select `q`.`c` AS `c` from (select `t`.`a` * 2 AS `a * 2` from `t`) `q`(`c`)",
		},
		{
			name: "a derived table subtracting another column", dialect: "mysql",
			declared: "SELECT q.c FROM (SELECT a - k FROM t) AS q (c)",
			held:     "select `q`.`c` AS `c` from (select (`t`.`a` - `t`.`b`) AS `a - b` from `t`) `q` (`c`)",
		},
		{
			name: "a derived table of another IS test", dialect: "mariadb",
			declared: "SELECT q.c FROM (SELECT a IS TRUE FROM t) AS q (c)",
			held:     "select `q`.`c` AS `c` from (select `t`.`a` is null AS `a IS NULL` from `t`) `q`(`c`)",
		},
		{
			name: "a derived table of another interval unit", dialect: "mysql",
			declared: "SELECT q.c FROM (SELECT d + INTERVAL 1 MONTH FROM t) AS q (c)",
			held:     "select `q`.`c` AS `c` from (select (`t`.`d` + interval 1 day) AS `d + INTERVAL 1 DAY` from `t`) `q` (`c`)",
		},
		{
			name: "a derived union whose first branch adds another number", dialect: "mariadb",
			declared: "SELECT q.c FROM (SELECT a + 5 FROM t UNION ALL SELECT b FROM u) AS q (c)",
			held: "select `q`.`c` AS `c` from (select `t`.`a` + 1 AS `a + 1` from `t` union all " +
				"select `u`.`b` AS `b` from `u`) `q`(`c`)",
		},
		{
			name: "a correlated count of the subquery's own column against the outer one", dialect: "mysql",
			declared: "SELECT (SELECT COUNT(*) FROM u WHERE u.k = b) AS n FROM t",
			held:     "select (select count(0) from `u` where (`u`.`k` = `t`.`b`)) AS `n` from `t`",
		},
		{
			name: "a window of another order", dialect: "mariadb",
			declared: "SELECT id, ROW_NUMBER() OVER w AS rn FROM t WINDOW w AS (ORDER BY id)",
			held:     "select `t`.`id` AS `id`,row_number() over ( order by `t`.`a`) AS `rn` from `t`",
		},
		{
			name: "a CAST to CHAR against one to latin1", dialect: "mysql",
			declared: "SELECT CAST(d AS CHAR) AS c1 FROM t",
			held:     "select cast(`t`.`d` as char charset latin1) AS `c1` from `t`",
		},
		{
			name: "SUBSTRING from another position", dialect: "mariadb",
			declared: "SELECT SUBSTRING(s FROM 2) AS x FROM t",
			held:     "select substr(`t`.`s`,3) AS `x` from `t`",
		},
		{
			name: "EXTRACT of another unit", dialect: "mysql",
			declared: "SELECT EXTRACT(MONTH FROM d) AS y FROM t",
			held:     "select extract(year from `t`.`d`) AS `y` from `t`",
		},
		{
			name: "a column named COUNT(*) against one named count(0)", dialect: "mysql",
			declared: "SELECT a AS `COUNT(*)` FROM t",
			held:     "select `t`.`a` AS `count(0)` from `t`",
		},
		{
			name: "a decimal whose whole part the declaration writes elsewhere", dialect: "mysql",
			declared: "SELECT 3.5 AS x, 5 AS y FROM t",
			held:     "select 3.5 AS `x`,1.5 AS `y` from `t`",
		},
	} {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions(test.dialect, "utf8mb4", "utf8mb4_general_ci"),
				must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}

// PostgreSQL states no expression spelling of its own, so the expression
// fold does not read its bodies: a declaration in MySQL's stored form is still
// a change.
func TestMySQLViewExpression_IsTheMySQLFamilysAlone(t *testing.T) {
	c := qt.New(t)
	desired, held := mysqlLocalViewBodies("SELECT id, ABS(-3) AS b FROM t", "SELECT t.id, abs(-(3)) AS b FROM t")

	diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions("postgres"), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 1)
}

func TestMySQLStoredViewExpressions(t *testing.T) {
	for _, test := range []struct {
		name, declared, stored string
		changed                bool
	}{
		{"report", "SELECT DATE(d) AS d, COUNT(*) AS n FROM t WHERE a != 0 GROUP BY DATE(d)", "select cast(`t`.`d` as date) AS `d`, count(0) AS `n` from `t` where (`t`.`a` <> 0) group by cast(`t`.`d` as date)", false},
		{"aliases", "SELECT COUNT(*) c, id x FROM t", "select count(0) AS `c`,`t`.`id` AS `x` from `t`", false},
		{"unnamed", "SELECT UPPER(a), id + b FROM t", "select upper(`t`.`a`) AS `UPPER(a)`,(`t`.`id` + `t`.`b`) AS `id + b` from `t`", false},
		{"not like", "SELECT id FROM t WHERE a NOT LIKE 'x%'", "select id from t where not((a like 'x%'))", false},
		{"exists", "SELECT id FROM t WHERE EXISTS (SELECT id FROM u)", "select id from t where exists(select id from u)", false},
		{"regexp", "SELECT id FROM t WHERE a REGEXP '^x'", "select id from t where regexp_like(a,'^x')", false},
		{"truth", "SELECT id FROM t WHERE b", "select id from t where (0 <> b)", false},
		{"not", "SELECT id FROM t WHERE NOT b", "select id from t where (0 = b)", false},
		{"concat", "SELECT GROUP_CONCAT(a) AS x FROM t", "select group_concat(a separator ',') AS x from t", false},
		{"ordered concat", "SELECT GROUP_CONCAT(a ORDER BY a) AS x FROM t", "select group_concat(a order by a asc separator ',') AS x from t", false},
		{"date add", "SELECT DATE_ADD(d, INTERVAL 1 DAY) AS x FROM t", "select (d + interval 1 day) AS x from t", false},
		{"interval", "SELECT id FROM t WHERE d > NOW() - INTERVAL 7 DAY", "select id from t where (d > (now() - interval 7 day))", false},
		{"typed date", "SELECT id FROM t WHERE d >= DATE '2020-01-01'", "select id from t where (d >= date'2020-01-01')", false},
		{"limit", "SELECT id FROM t LIMIT 5 OFFSET 2", "select id from t limit 2,5", false},
		{"json", "SELECT j->>'$.a' AS x FROM t", "select json_unquote(json_extract(j,'$.a')) AS x from t", false},
		{"nested", "SELECT a * b + c AS x FROM t", "select ((a * b) + c) AS x from t", false},
		{"nested condition", "SELECT id FROM t WHERE a + 1 > b", "select id from t where ((a + 1) > b)", false},
		{"round", "SELECT round(a * 100 / b, 2) AS x FROM t", "select round(((a * 100) / b),2) AS x from t", false},
		{"negation", "SELECT id FROM t WHERE NOT a = 1", "select id from t where (a <> 1)", false},
		{"and", "SELECT id FROM t WHERE active AND id > 1", "select id from t where ((0 <> active) and (id > 1))", false},
		{"is true", "SELECT id FROM t WHERE active IS TRUE", "select id from t where ((0 <> active) is true)", false},
		{"sum", "SELECT sum(a*b) AS x, sum((a=1)*b) AS y, sum(a)+sum(b)-count(*) AS z FROM t", "select sum((a*b)) AS x,sum(((a=1)*b)) AS y,((sum(a)+sum(b))-count(0)) AS z from t", false},
		{"grouping changed", "SELECT (a+b)*c AS x FROM t", "select (a+(b*c)) AS x from t", true},
		{"condition changed", "SELECT id FROM t WHERE b", "select id from t where (0 = b)", true},
		{"column changed", "SELECT id FROM t WHERE active", "select id from t where (0 <> inactive)", true},
		{"alias changed", "SELECT COUNT(*) c FROM t", "select count(0) AS d from t", true},
		{"separator changed", "SELECT GROUP_CONCAT(a) AS x FROM t", "select group_concat(a separator '/') AS x from t", true},
		{"direction changed", "SELECT GROUP_CONCAT(a ORDER BY a) AS x FROM t", "select group_concat(a order by a desc separator ',') AS x from t", true},
		{"limit changed", "SELECT id FROM t LIMIT 5 OFFSET 2", "select id from t limit 5,2", true},
		{"path changed", "SELECT j->>'$.a' AS x FROM t", "select json_unquote(json_extract(j,'$.b')) AS x from t", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.stored)
			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions("mysql", "utf8mb4", "utf8mb4_general_ci"), must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, test.changed)
		})
	}
}

func TestMySQLStoredStarOverView(t *testing.T) {
	for _, test := range []struct {
		name, stored string
		changed      bool
	}{
		{"named columns", "select `inner_v`.`id` AS `id`, `inner_v`.`label` AS `label` from `inner_v`", false},
		{"different order", "select label,id from inner_v", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies("SELECT * FROM inner_v", test.stored)
			const query = "SELECT id, UPPER(a) AS label FROM t"
			desired.Views = append(desired.Views, schemamodel.View{Name: "inner_v", Body: query})
			held.Views = append(held.Views, catalog.View{Name: "inner_v", Body: query})
			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions("mysql", "utf8mb4", "utf8mb4_general_ci"), must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, test.changed)
		})
	}
}

func TestMySQLStoredStarOverAChainOfViews(t *testing.T) {
	for _, test := range []struct {
		name          string
		first, second schemamodel.View
	}{
		{"source last", schemamodel.View{Name: "mid_v", Body: "SELECT * FROM source_v"}, schemamodel.View{Name: "source_v", Body: "SELECT id FROM t"}},
		{"source first", schemamodel.View{Name: "source_v", Body: "SELECT id FROM t"}, schemamodel.View{Name: "mid_v", Body: "SELECT * FROM source_v"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies("SELECT * FROM mid_v", "select mid_v.id AS id from mid_v")
			desired.Views = append(desired.Views, test.first, test.second)
			held.Views = append(held.Views, catalog.View{Name: "mid_v", Body: "select source_v.id AS id from source_v"}, catalog.View{Name: "source_v", Body: "SELECT id FROM t"})
			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions("mysql", "utf8mb4", "utf8mb4_general_ci"), must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse)
		})
	}
}
