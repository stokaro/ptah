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

// mysqlViewColumnBodies is [mysqlWholeServerViewBodies] with the tables the
// bodies read declared in app2: t (id, a, d, s), u (id, a, b) and w (id, b,
// c).
func mysqlViewColumnBodies(declared, held string) (*schemamodel.Database, *catalog.Database) {
	desired, current := mysqlWholeServerViewBodies(declared, held)
	desired.Tables = []schemamodel.Table{
		{StructName: "T", Name: "t", Schema: "app2"},
		{StructName: "U", Name: "u", Schema: "app2"},
		{StructName: "W", Name: "w", Schema: "app2"},
	}
	desired.Fields = []schemamodel.Field{
		{StructName: "T", Name: "id", Type: "INT", Primary: true},
		{StructName: "T", Name: "a", Type: "INT", Nullable: true},
		{StructName: "T", Name: "d", Type: "DATE", Nullable: true},
		{StructName: "T", Name: "s", Type: "VARCHAR(20)", Nullable: true},
		{StructName: "U", Name: "id", Type: "INT", Primary: true},
		{StructName: "U", Name: "a", Type: "INT", Nullable: true},
		{StructName: "U", Name: "b", Type: "INT", Nullable: true},
		{StructName: "W", Name: "id", Type: "INT", Primary: true},
		{StructName: "W", Name: "b", Type: "INT", Nullable: true},
		{StructName: "W", Name: "c", Type: "INT", Nullable: true},
	}
	return desired, current
}

// A declaration that writes a column with its table in one query block and
// without it in another plans nothing against the body the server stores,
// which writes every column with its table. The held bodies are those MySQL
// 26.10 and MariaDB 12.3 store for the declared one on a whole server
// (stokaro/ptah#7059): the comparison reads each bare column as the relation
// of its query block that holds it, or of an outer block where none does.
func TestMySQLViewColumn_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, declared, mysql, mariadb string }{
		{
			name:     "a correlated subquery beside a column of the outer query",
			declared: "SELECT EXTRACT(YEAR FROM d) AS y, (SELECT COUNT(*) FROM t AS t2 WHERE t2.id = t.id) AS n FROM t",
			mysql: "select extract(year from `app2`.`t`.`d`) AS `y`,(select count(0) from `app2`.`t` `t2` " +
				"where (`t2`.`id` = `app2`.`t`.`id`)) AS `n` from `app2`.`t`",
			mariadb: "select extract(year from `app2`.`t`.`d`) AS `y`,(select count(0) from `app2`.`t` `t2` " +
				"where `t2`.`id` = `app2`.`t`.`id`) AS `n` from `app2`.`t`",
		},
		{
			name:     "a common table expression reading a column without its table",
			declared: "WITH c AS (SELECT id FROM t) SELECT c.id FROM c JOIN t ON t.id = c.id",
			mysql: "with `c` as (select `app2`.`t`.`id` AS `id` from `app2`.`t`) select `c`.`id` AS `id` " +
				"from (`c` join `app2`.`t` on((`app2`.`t`.`id` = `c`.`id`)))",
			mariadb: "with c as (select `app2`.`t`.`id` AS `id` from `app2`.`t`)select `c`.`id` AS `id` " +
				"from (`c` join `app2`.`t` on(`app2`.`t`.`id` = `c`.`id`))",
		},
		{
			name:     "a common table expression named like a table",
			declared: "WITH u AS (SELECT a FROM t) SELECT t.id, (SELECT MAX(a) FROM u) AS x FROM t",
			mysql: "with `u` as (select `app2`.`t`.`a` AS `a` from `app2`.`t`) select `app2`.`t`.`id` AS `id`," +
				"(select max(`u`.`a`) from `u`) AS `x` from `app2`.`t`",
			mariadb: "with u as (select `app2`.`t`.`a` AS `a` from `app2`.`t`)select `app2`.`t`.`id` AS `id`," +
				"(select max(`u`.`a`) from `u`) AS `x` from `app2`.`t`",
		},
		{
			name:     "a subquery reading a column of its own table",
			declared: "SELECT t.id, (SELECT MAX(b) FROM u) AS x FROM t",
			mysql:    "select `app2`.`t`.`id` AS `id`,(select max(`app2`.`u`.`b`) from `app2`.`u`) AS `x` from `app2`.`t`",
			mariadb:  "select `app2`.`t`.`id` AS `id`,(select max(`app2`.`u`.`b`) from `app2`.`u`) AS `x` from `app2`.`t`",
		},
		{
			name:     "a condition without the table beside a select list with it",
			declared: "SELECT t.id FROM t WHERE a IN (SELECT b FROM u)",
			mysql:    "select `app2`.`t`.`id` AS `id` from `app2`.`t` where `app2`.`t`.`a` in (select `app2`.`u`.`b` from `app2`.`u`)",
			mariadb:  "select `app2`.`t`.`id` AS `id` from `app2`.`t` where `app2`.`t`.`a` in (select `app2`.`u`.`b` from `app2`.`u`)",
		},
		{
			name:     "a correlated subquery reading the outer table's column without its table",
			declared: "SELECT (SELECT COUNT(*) FROM u WHERE u.b = d) AS n FROM t",
			mysql:    "select (select count(0) from `app2`.`u` where (`app2`.`u`.`b` = `app2`.`t`.`d`)) AS `n` from `app2`.`t`",
			mariadb:  "select (select count(0) from `app2`.`u` where `app2`.`u`.`b` = `app2`.`t`.`d`) AS `n` from `app2`.`t`",
		},
		{
			name:     "a column of a derived table's column list without the table",
			declared: "SELECT d.c, t.a FROM (SELECT 4) AS d (c) JOIN t ON t.id = c",
			mysql: "select `d`.`c` AS `c`,`app2`.`t`.`a` AS `a` from ((select 4 AS `4`) `d` (`c`) " +
				"join `app2`.`t` on((`app2`.`t`.`id` = `d`.`c`)))",
			mariadb: "select `d`.`c` AS `c`,`app2`.`t`.`a` AS `a` from ((select 4 AS `4`) `d`(`c`) " +
				"join `app2`.`t` on(`app2`.`t`.`id` = `d`.`c`))",
		},
	} {
		for _, engine := range []struct{ dialect, held string }{{"mysql", test.mysql}, {"mariadb", test.mariadb}} {
			t.Run(engine.dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				desired, held := mysqlViewColumnBodies(test.declared, engine.held)

				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions(engine.dialect), must.Must(builtin.New()))

				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, 0)
			})
		}
	}
}

// A bare column is read as the server reads it, so a body that reads another
// column is still a change. Each held body is the one the server stores for
// another declaration: the outer table's column in a subquery that has a
// table holding the name, the column where the select list gives the name to
// an expression, the right table's column of a USING list under a LEFT JOIN,
// the outer table's column where a derived table without a column list holds
// the name, and a bare column a correlated subquery reads from its own table
// against the outer table's column of the same name, which the stored body
// keeps qualified.
func TestMySQLViewColumn_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "a subquery's own column against the outer one", dialect: "mysql",
			declared: "SELECT t.a, (SELECT MAX(id) FROM u) AS x FROM t",
			held:     "select `app2`.`t`.`a` AS `a`,(select max(`app2`.`t`.`id`) from `app2`.`u`) AS `x` from `app2`.`t`",
		},
		{
			name: "an order by an alias against one by the column", dialect: "mariadb",
			declared: "SELECT t.a AS id FROM t ORDER BY id",
			held:     "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name: "a column of a USING list against the right table's", dialect: "mysql",
			declared: "SELECT t.a FROM t LEFT JOIN u USING (id) WHERE id > 1",
			held: "select `app2`.`t`.`a` AS `a` from (`app2`.`t` left join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) " +
				"where (`app2`.`u`.`id` > 1)",
		},
		{
			name: "a derived table's column against the outer one", dialect: "mariadb",
			declared: "SELECT t.a, (SELECT id FROM (SELECT 1 AS id) AS d) AS x FROM t",
			held:     "select `app2`.`t`.`a` AS `a`,(select `app2`.`t`.`id` from (select 1 AS `id`) `d`) AS `x` from `app2`.`t`",
		},
		{
			name: "a correlated count of the subquery's own column against the outer one", dialect: "mysql",
			declared: "SELECT (SELECT COUNT(*) FROM u WHERE u.b = id) AS n FROM t",
			held:     "select (select count(0) from `app2`.`u` where (`app2`.`u`.`b` = `app2`.`t`.`id`)) AS `n` from `app2`.`t`",
		},
		{
			name: "a correlated count of a column both tables hold", dialect: "mariadb",
			declared: "SELECT (SELECT COUNT(*) FROM u WHERE u.a = a) AS n FROM t",
			held:     "select (select count(0) from `app2`.`u` where `app2`.`u`.`a` = `app2`.`t`.`a`) AS `n` from `app2`.`t`",
		},
		{
			name: "a correlated count over a common table expression", dialect: "mysql",
			declared: "WITH c AS (SELECT id, a FROM u) SELECT (SELECT COUNT(*) FROM c WHERE c.id = a) AS n FROM t",
			held: "with `c` as (select `app2`.`u`.`id` AS `id`,`app2`.`u`.`a` AS `a` from `app2`.`u`) " +
				"select (select count(0) from `c` where (`c`.`id` = `app2`.`t`.`a`)) AS `n` from `app2`.`t`",
		},
		{
			name: "a correlated maximum of the subquery's own column against the outer one", dialect: "mariadb",
			declared: "SELECT (SELECT MAX(u.id) FROM u WHERE u.b = id) AS n FROM t",
			held:     "select (select max(`app2`.`u`.`id`) from `app2`.`u` where `app2`.`u`.`b` = `app2`.`t`.`id`) AS `n` from `app2`.`t`",
		},
	} {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlViewColumnBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions(test.dialect), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}

// Where two databases declare a table of one name, a body that names it
// without its database does not say which one's columns a bare column reads,
// so the column is left as written. Here app2.u holds b and crm2.u does not:
// read with crm2.u's columns, the bare b of the subquery would be the outer
// t.b, and the declaration would compare equal to a stored body that reads
// t.b, while the server reads app2.u.b.
func TestMySQLViewColumnOfATableTwoDatabasesDeclare_FailurePath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlWholeServerViewBodies(
				"SELECT (SELECT COUNT(*) FROM u WHERE u.k = b) AS n FROM t",
				"select (select count(0) from `app2`.`u` where (`app2`.`u`.`k` = `app2`.`t`.`b`)) AS `n` from `app2`.`t`",
			)
			desired.Tables = []schemamodel.Table{
				{StructName: "T", Name: "t", Schema: "app2"},
				{StructName: "U", Name: "u", Schema: "app2"},
				{StructName: "U2", Name: "u", Schema: "crm2"},
			}
			desired.Fields = []schemamodel.Field{
				{StructName: "T", Name: "id", Type: "INT", Primary: true},
				{StructName: "T", Name: "b", Type: "INT", Nullable: true},
				{StructName: "U", Name: "id", Type: "INT", Primary: true},
				{StructName: "U", Name: "k", Type: "INT", Nullable: true},
				{StructName: "U", Name: "b", Type: "INT", Nullable: true},
				{StructName: "U2", Name: "id", Type: "INT", Primary: true},
				{StructName: "U2", Name: "k", Type: "INT", Nullable: true},
			}

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions(dialect), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}

// A USING list after another join plans nothing when the declaration asks the
// stored query (stokaro/ptah#7042). The server writes the list as an ON
// condition with the column of the one relation on the left that gives it: a
// relation that alone holds it, or the side an earlier USING list gives it
// from, the left one, or the right one of a RIGHT JOIN. A column of the list
// the query reads without a table is the column the last such list gives. The
// held bodies are those MySQL 26.10 and MariaDB 12.3 store for the declared
// one on a whole server.
func TestMySQLViewUsingAfterJoin_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, declared, mysql, mariadb string }{
		{
			name:     "a USING list after a join of a USING list",
			declared: "SELECT t.id FROM t JOIN u USING (id) JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) join `app2`.`w` on((`app2`.`t`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a column of both USING lists read without its table",
			declared: "SELECT id FROM t JOIN u USING (id) JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) join `app2`.`w` on((`app2`.`t`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a USING list of a column only the middle table holds",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id JOIN w USING (b)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on((`app2`.`u`.`id` = `app2`.`t`.`id`))) join `app2`.`w` on((`app2`.`u`.`b` = `app2`.`w`.`b`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on(`app2`.`u`.`id` = `app2`.`t`.`id`)) join `app2`.`w` on(`app2`.`u`.`b` = `app2`.`w`.`b`))",
		},
		{
			name:     "LEFT JOINs with USING lists",
			declared: "SELECT t.id FROM t LEFT JOIN u USING (id) LEFT JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` left join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) left join `app2`.`w` on((`app2`.`t`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` left join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) left join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "two USING lists of different columns",
			declared: "SELECT t.id FROM t JOIN u USING (a) JOIN w USING (b)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on((`app2`.`t`.`a` = `app2`.`u`.`a`))) join `app2`.`w` on((`app2`.`u`.`b` = `app2`.`w`.`b`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on(`app2`.`t`.`a` = `app2`.`u`.`a`)) join `app2`.`w` on(`app2`.`u`.`b` = `app2`.`w`.`b`))",
		},
		{
			name:     "a USING list after a join to an alias",
			declared: "SELECT t.id FROM t JOIN u AS x USING (id) JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` `x` on((`app2`.`t`.`id` = `x`.`id`))) join `app2`.`w` on((`app2`.`t`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` `x` on(`app2`.`t`.`id` = `x`.`id`)) join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a USING list after a RIGHT JOIN with one",
			declared: "SELECT t.id FROM t RIGHT JOIN u USING (id) JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`u` left join `app2`.`t` on((`app2`.`u`.`id` = `app2`.`t`.`id`))) join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`u` left join `app2`.`t` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`u`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a USING list after a RIGHT OUTER JOIN with one",
			declared: "SELECT t.id FROM t RIGHT OUTER JOIN u USING (id) JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from ((`app2`.`u` left join `app2`.`t` on((`app2`.`u`.`id` = `app2`.`t`.`id`))) join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from ((`app2`.`u` left join `app2`.`t` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`u`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a USING list after a join that follows a comma",
			declared: "SELECT t.a FROM t, u JOIN w USING (id) JOIN u AS u2 USING (id)",
			mysql:    "select `app2`.`t`.`a` AS `a` from `app2`.`t` join ((`app2`.`u` join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`))) join `app2`.`u` `u2` on((`app2`.`u`.`id` = `u2`.`id`)))",
			mariadb:  "select `app2`.`t`.`a` AS `a` from `app2`.`t` join ((`app2`.`u` join `app2`.`w` on(`app2`.`u`.`id` = `app2`.`w`.`id`)) join `app2`.`u` `u2` on(`app2`.`u`.`id` = `u2`.`id`))",
		},
		{
			name:     "a subquery over a group of joins with a USING list",
			declared: "SELECT u.b, (SELECT COUNT(*) FROM (t JOIN u AS u2 USING (id)) WHERE b > 1) AS n FROM u",
			mysql:    "select `app2`.`u`.`b` AS `b`,(select count(0) from (`app2`.`t` join `app2`.`u` `u2` on((`app2`.`t`.`id` = `u2`.`id`))) where (`u2`.`b` > 1)) AS `n` from `app2`.`u`",
			mariadb:  "select `app2`.`u`.`b` AS `b`,(select count(0) from (`app2`.`t` join `app2`.`u` `u2` on(`app2`.`t`.`id` = `u2`.`id`)) where `u2`.`b` > 1) AS `n` from `app2`.`u`",
		},
		{
			name:     "a group of joins that starts with a group on the right of a join",
			declared: "SELECT t.a FROM t JOIN ((u LEFT JOIN w ON u.id = w.id) JOIN u AS u2 ON u2.id = u.id) ON t.id = u.id",
			mysql:    "select `app2`.`t`.`a` AS `a` from (`app2`.`t` join ((`app2`.`u` left join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`))) join `app2`.`u` `u2` on((`u2`.`id` = `app2`.`u`.`id`))) on((`app2`.`t`.`id` = `app2`.`u`.`id`)))",
			mariadb:  "select `app2`.`t`.`a` AS `a` from (`app2`.`t` join ((`app2`.`u` left join `app2`.`w` on(`app2`.`u`.`id` = `app2`.`w`.`id`)) join `app2`.`u` `u2` on(`u2`.`id` = `app2`.`u`.`id`)) on(`app2`.`t`.`id` = `app2`.`u`.`id`))",
		},
		{
			name:     "a group of joins nested on the right of a LEFT JOIN",
			declared: "SELECT t.a FROM t JOIN (u LEFT JOIN (w JOIN u AS u2 ON u2.id = w.id) ON u.id = w.id) ON t.id = u.id",
			mysql:    "select `app2`.`t`.`a` AS `a` from (`app2`.`t` join (`app2`.`u` left join (`app2`.`w` join `app2`.`u` `u2` on((`u2`.`id` = `app2`.`w`.`id`))) on((`app2`.`u`.`id` = `app2`.`w`.`id`))) on((`app2`.`t`.`id` = `app2`.`u`.`id`)))",
			mariadb:  "select `app2`.`t`.`a` AS `a` from (`app2`.`t` join (`app2`.`u` left join (`app2`.`w` join `app2`.`u` `u2` on(`u2`.`id` = `app2`.`w`.`id`)) on(`app2`.`u`.`id` = `app2`.`w`.`id`)) on(`app2`.`t`.`id` = `app2`.`u`.`id`))",
		},
		{
			name:     "a subquery with a USING list inside a group of joins",
			declared: "SELECT w.b, b + 1 AS b1, (SELECT MAX(c) FROM t JOIN (u JOIN w AS w2 USING (id)) ON t.a = u.a) AS m FROM w",
			mysql: "select `app2`.`w`.`b` AS `b`,(`app2`.`w`.`b` + 1) AS `b1`,(select max(`w2`.`c`) from (`app2`.`t` join (`app2`.`u` " +
				"join `app2`.`w` `w2` on((`app2`.`u`.`id` = `w2`.`id`))) on((`app2`.`t`.`a` = `app2`.`u`.`a`)))) AS `m` from `app2`.`w`",
			mariadb: "select `app2`.`w`.`b` AS `b`,`app2`.`w`.`b` + 1 AS `b1`,(select max(`w2`.`c`) from (`app2`.`t` join (`app2`.`u` " +
				"join `app2`.`w` `w2` on(`app2`.`u`.`id` = `w2`.`id`)) on(`app2`.`t`.`a` = `app2`.`u`.`a`))) AS `m` from `app2`.`w`",
		},
		{
			name:     "a RIGHT JOIN with a USING list after a join",
			declared: "SELECT t.id FROM t JOIN u USING (id) RIGHT JOIN w USING (id)",
			mysql:    "select `app2`.`t`.`id` AS `id` from (`app2`.`w` left join (`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) on((`app2`.`w`.`id` = `app2`.`t`.`id`)))",
			mariadb:  "select `app2`.`t`.`id` AS `id` from (`app2`.`w` left join (`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a column read without its table after a RIGHT JOIN's USING list",
			declared: "SELECT id FROM t JOIN u USING (id) RIGHT JOIN w USING (id)",
			mysql:    "select `app2`.`w`.`id` AS `id` from (`app2`.`w` left join (`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) on((`app2`.`w`.`id` = `app2`.`t`.`id`)))",
			mariadb:  "select `app2`.`w`.`id` AS `id` from (`app2`.`w` left join (`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name:     "a USING list of two columns after a join",
			declared: "SELECT id, b FROM t JOIN u USING (id) JOIN w USING (id, b)",
			mysql:    "select `app2`.`t`.`id` AS `id`,`app2`.`u`.`b` AS `b` from ((`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) join `app2`.`w` on(((`app2`.`t`.`id` = `app2`.`w`.`id`) and (`app2`.`u`.`b` = `app2`.`w`.`b`))))",
			mariadb:  "select `app2`.`t`.`id` AS `id`,`app2`.`u`.`b` AS `b` from ((`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id` and `app2`.`u`.`b` = `app2`.`w`.`b`))",
		},
		{
			name:     "a correlated subquery reading the column of a USING list",
			declared: "SELECT t.a, (SELECT COUNT(*) FROM w WHERE w.b > id) AS n FROM t JOIN u USING (id)",
			mysql:    "select `app2`.`t`.`a` AS `a`,(select count(0) from `app2`.`w` where (`app2`.`w`.`b` > `app2`.`w`.`id`)) AS `n` from (`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`)))",
			mariadb:  "select `app2`.`t`.`a` AS `a`,(select count(0) from `app2`.`w` where `app2`.`w`.`b` > `app2`.`w`.`id`) AS `n` from (`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`))",
		},
		{
			name:     "a USING column in one branch of a union ordered by name",
			declared: "SELECT id FROM t JOIN u USING (id) UNION ALL SELECT id FROM u ORDER BY id",
			mysql:    "select `app2`.`t`.`id` AS `id` from (`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) union all select `app2`.`u`.`id` AS `id` from `app2`.`u` order by `id`",
			mariadb:  "select `app2`.`t`.`id` AS `id` from (`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) union all select `app2`.`u`.`id` AS `id` from `app2`.`u` order by `id`",
		},
	} {
		for _, engine := range []struct{ dialect, held string }{{"mysql", test.mysql}, {"mariadb", test.mariadb}} {
			t.Run(engine.dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				desired, held := mysqlViewColumnBodies(test.declared, engine.held)

				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions(engine.dialect), must.Must(builtin.New()))

				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, 0)
			})
		}
	}
}

// A USING list after a join that joins another column, or the column of
// another relation, is still a change. Each held body is the one the server
// stores for another declaration: an ON condition that reads the middle
// table's column under a LEFT JOIN, one that reads the left table's column
// after a RIGHT JOIN's list, a select list that reads the left table's column
// where a RIGHT JOIN's list gives the right one, and a list of another column.
func TestMySQLViewUsingAfterJoin_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "the left table's column against the middle one's", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT JOIN u USING (id) LEFT JOIN w USING (id)",
			held:     "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` left join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) left join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`)))",
		},
		{
			name: "the right table's column of a RIGHT JOIN against the left one's", dialect: "mariadb",
			declared: "SELECT t.id FROM t RIGHT JOIN u USING (id) LEFT JOIN w USING (id)",
			held:     "select `app2`.`t`.`id` AS `id` from ((`app2`.`u` left join `app2`.`t` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) left join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name: "a column read without its table against the left table's", dialect: "mysql",
			declared: "SELECT id FROM t JOIN u USING (id) RIGHT JOIN w USING (id)",
			held:     "select `app2`.`t`.`id` AS `id` from (`app2`.`w` left join (`app2`.`t` join `app2`.`u` on((`app2`.`t`.`id` = `app2`.`u`.`id`))) on((`app2`.`w`.`id` = `app2`.`t`.`id`)))",
		},
		{
			name: "a USING list of another column", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u USING (id) JOIN w USING (b)",
			held:     "select `app2`.`t`.`id` AS `id` from ((`app2`.`t` join `app2`.`u` on(`app2`.`t`.`id` = `app2`.`u`.`id`)) join `app2`.`w` on(`app2`.`t`.`id` = `app2`.`w`.`id`))",
		},
		{
			name: "a group nested on the right of a LEFT JOIN against one on its left", dialect: "mysql",
			declared: "SELECT t.a FROM t JOIN (u LEFT JOIN (w JOIN u AS u2 ON u2.id = w.id) ON u.id = w.id) ON t.id = u.id",
			held:     "select `app2`.`t`.`a` AS `a` from (`app2`.`t` join ((`app2`.`u` left join `app2`.`w` on((`app2`.`u`.`id` = `app2`.`w`.`id`))) join `app2`.`u` `u2` on((`u2`.`id` = `app2`.`u`.`id`))) on((`app2`.`t`.`id` = `app2`.`u`.`id`)))",
		},
	} {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlViewColumnBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions(test.dialect), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}

func TestMySQLViewWordsAndOperators(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range []struct {
			name, declared, held string
			changes              int
		}{
			{"date", "SELECT x.id, date FROM t x", "SELECT x.id, x.date FROM t x", 0},
			{"quoted", "SELECT x.id, `date` FROM t x", "SELECT x.id, x.date FROM t x", 0},
			{"year", "SELECT x.id FROM t x WHERE year=2", "SELECT x.id FROM t x WHERE (x.year = 2)", 0},
			{"day", "SELECT x.id, day FROM t x ORDER BY date", "SELECT x.id, x.day FROM t x ORDER BY x.date", 0},
			{"unit", "SELECT x.id, EXTRACT(YEAR FROM date) AS y FROM t x", "SELECT x.id, EXTRACT(YEAR FROM x.date) AS y FROM t x", 0},
			{"interval", "SELECT x.id, date + INTERVAL 1 DAY AS v FROM t x", "SELECT x.id, x.date + INTERVAL 1 DAY AS v FROM t x", 0},
			{"grammar", "SELECT x.id, CAST(date AS DATE) AS c, DATE '2001-01-01' AS d FROM t x", "SELECT x.id, CAST(x.date AS DATE) AS c, DATE '2001-01-01' AS d FROM t x", 0},
			{"comparisons", "SELECT id FROM t WHERE id>=1 AND a<3", "SELECT t.id FROM t WHERE ((t.id >= 1) AND (t.a < 3))", 0},
			{"plus", "SELECT id+1 AS m FROM t", "SELECT (t.id + 1) AS m FROM t", 0},
			{"product", "SELECT id*a AS m FROM t", "SELECT (t.id * t.a) AS m FROM t", 0},
			{"join", "SELECT t.id FROM t JOIN u ON t.id=u.id", "SELECT t.id FROM t JOIN u ON (t.id = u.id)", 0},
			{"literal", "SELECT id FROM t WHERE s='a=b'", "SELECT t.id FROM t WHERE t.s = 'a = b'", 1},
			{"operator", "SELECT id FROM t WHERE a>=1", "SELECT t.id FROM t WHERE t.a > 1", 1},
			{"number", "SELECT id FROM t WHERE a=1", "SELECT t.id FROM t WHERE t.a = 2", 1},
			{"column", "SELECT x.id, year FROM t x", "SELECT x.id, x.day FROM t x", 1},
		} {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				desired, current := mysqlViewColumnBodies(test.declared, test.held)
				for _, name := range []string{"date", "year", "day"} {
					desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "T", Name: name, Type: "INT", Nullable: true})
				}
				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, current, mysqlWholeServerOptions(dialect), must.Must(builtin.New()))
				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, test.changes)
			})
		}
	}
}
