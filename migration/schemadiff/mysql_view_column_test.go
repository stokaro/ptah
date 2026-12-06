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
// bodies read declared in app2: t (id, a, d, s) and u (id, b).
func mysqlViewColumnBodies(declared, held string) (*schemamodel.Database, *catalog.Database) {
	desired, current := mysqlWholeServerViewBodies(declared, held)
	desired.Tables = []schemamodel.Table{{StructName: "T", Name: "t", Schema: "app2"}, {StructName: "U", Name: "u", Schema: "app2"}}
	desired.Fields = []schemamodel.Field{
		{StructName: "T", Name: "id", Type: "INT", Primary: true},
		{StructName: "T", Name: "a", Type: "INT", Nullable: true},
		{StructName: "T", Name: "d", Type: "DATE", Nullable: true},
		{StructName: "T", Name: "s", Type: "VARCHAR(20)", Nullable: true},
		{StructName: "U", Name: "id", Type: "INT", Primary: true},
		{StructName: "U", Name: "b", Type: "INT", Nullable: true},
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
// and the outer table's column where a derived table without a column list
// holds the name.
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
