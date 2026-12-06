package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// An ORDER BY item that names an expression of the select list orders alike
// whether it is written as the name or as the expression, and both servers
// store it as the expression: `SELECT a AS id FROM t ORDER BY id` as ...
// order by `app2`.`t`.`a`, MySQL beside GROUP BY or inside a derived table as
// order by `id`. Each held body is the one MySQL 26.10 and MariaDB 12.3 store
// for the declared one on a whole server, and each plans nothing: a name
// given to a column, a subquery or a sum, the name in parentheses, a
// descending item, a name the select list gives a column that another name
// is given to as well, the second of two names given one column, a second
// item, a name beside GROUP BY, a derived table's ORDER BY, and a window's,
// which MySQL reads as the column and MariaDB as the given name. So do a
// name the select list gives the column it names, a given name standing
// inside an expression of the ORDER BY, which reads the column, a column in
// an aggregate of HAVING, which reads the column too, and a given name in
// HAVING, which both servers keep as written.
func TestMySQLViewSelectAlias_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, declared, mysql, mariadb string }{
		{
			name:     "an order by a name given to a column",
			declared: "SELECT a AS id FROM t ORDER BY id",
			mysql:    "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a`",
			mariadb:  "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a`",
		},
		{
			name:     "an order by a name given to a subquery",
			declared: "SELECT (SELECT MAX(b) FROM u) AS id FROM t ORDER BY id",
			mysql: "select (select max(`app2`.`u`.`b`) from `app2`.`u`) AS `id` from `app2`.`t` " +
				"order by (select max(`app2`.`u`.`b`) from `app2`.`u`)",
			mariadb: "select (select max(`app2`.`u`.`b`) from `app2`.`u`) AS `id` from `app2`.`t` " +
				"order by (select max(`app2`.`u`.`b`) from `app2`.`u`)",
		},
		{
			name:     "an order by a name given to a sum",
			declared: "SELECT a + 1 AS id FROM t ORDER BY id",
			mysql:    "select (`app2`.`t`.`a` + 1) AS `id` from `app2`.`t` order by (`app2`.`t`.`a` + 1)",
			mariadb:  "select `app2`.`t`.`a` + 1 AS `id` from `app2`.`t` order by `app2`.`t`.`a` + 1",
		},
		{
			name:     "an order by a given name in parentheses",
			declared: "SELECT a AS id FROM t ORDER BY (id)",
			mysql:    "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a`",
			mariadb:  "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a`",
		},
		{
			name:     "a descending order by a name given to a column",
			declared: "SELECT a AS id FROM t ORDER BY id DESC",
			mysql:    "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a` desc",
			mariadb:  "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a` desc",
		},
		{
			name:     "an order by a given name that names another column too",
			declared: "SELECT a AS id, s AS a FROM t ORDER BY a",
			mysql:    "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `a` from `app2`.`t` order by `app2`.`t`.`s`",
			mariadb:  "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `a` from `app2`.`t` order by `app2`.`t`.`s`",
		},
		{
			name:     "an order by the second of two names given one column",
			declared: "SELECT a AS k, a AS m FROM t ORDER BY m",
			mysql:    "select `app2`.`t`.`a` AS `k`,`app2`.`t`.`a` AS `m` from `app2`.`t` order by `app2`.`t`.`a`",
			mariadb:  "select `app2`.`t`.`a` AS `k`,`app2`.`t`.`a` AS `m` from `app2`.`t` order by `app2`.`t`.`a`",
		},
		{
			name:     "a second order by item naming a column's given name",
			declared: "SELECT a AS id, s FROM t ORDER BY s, id",
			mysql:    "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `s` from `app2`.`t` order by `app2`.`t`.`s`,`app2`.`t`.`a`",
			mariadb:  "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `s` from `app2`.`t` order by `app2`.`t`.`s`,`app2`.`t`.`a`",
		},
		{
			name:     "an order by a given name beside a group by",
			declared: "SELECT a AS id FROM t GROUP BY a, id ORDER BY id",
			mysql:    "select `app2`.`t`.`a` AS `id` from `app2`.`t` group by `app2`.`t`.`a`,`app2`.`t`.`id` order by `id`",
			mariadb:  "select `app2`.`t`.`a` AS `id` from `app2`.`t` group by `app2`.`t`.`a`,`app2`.`t`.`id` order by `app2`.`t`.`a`",
		},
		{
			name:     "a derived table ordered by a given name",
			declared: "SELECT q.id FROM (SELECT a AS id FROM t ORDER BY id LIMIT 5) AS q",
			mysql:    "select `q`.`id` AS `id` from (select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `id` limit 5) `q`",
			mariadb:  "select `q`.`id` AS `id` from (select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`a` limit 5) `q`",
		},
		{
			name:     "a window ordered by a given name",
			declared: "SELECT a AS id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM t",
			mysql:    "select `app2`.`t`.`a` AS `id`,row_number() OVER (ORDER BY `app2`.`t`.`id` )  AS `r` from `app2`.`t`",
			mariadb:  "select `app2`.`t`.`a` AS `id`,row_number() over ( order by `app2`.`t`.`a`) AS `r` from `app2`.`t`",
		},
		{
			name:     "a named window ordered by a given name",
			declared: "SELECT a AS id, ROW_NUMBER() OVER w AS r FROM t WINDOW w AS (ORDER BY id)",
			mysql: "select `app2`.`t`.`a` AS `id`,row_number() OVER `w` AS `r` from `app2`.`t` " +
				"window `w` AS (ORDER BY `app2`.`t`.`id` ) ",
			mariadb: "select `app2`.`t`.`a` AS `id`,row_number() over ( order by `app2`.`t`.`a`) AS `r` from `app2`.`t`",
		},
		{
			name:     "an order by a name given to the column it names",
			declared: "SELECT id FROM t ORDER BY id",
			mysql:    "select `app2`.`t`.`id` AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
			mariadb:  "select `app2`.`t`.`id` AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name:     "a given name inside an expression of the order by",
			declared: "SELECT a AS id FROM t ORDER BY id IS NULL, a",
			mysql:    "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by (`app2`.`t`.`id` is null),`app2`.`t`.`a`",
			mariadb:  "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id` is null,`app2`.`t`.`a`",
		},
		{
			name:     "an aggregate of a column a name hides in having",
			declared: "SELECT a AS id, COUNT(*) AS n FROM t GROUP BY a HAVING MAX(id) > 1",
			mysql: "select `app2`.`t`.`a` AS `id`,count(0) AS `n` from `app2`.`t` group by `app2`.`t`.`a` " +
				"having (max(`app2`.`t`.`id`) > 1)",
			mariadb: "select `app2`.`t`.`a` AS `id`,count(0) AS `n` from `app2`.`t` group by `app2`.`t`.`a` " +
				"having max(`app2`.`t`.`id`) > 1",
		},
		{
			name:     "a given name in having",
			declared: "SELECT a AS id, COUNT(*) AS n FROM t GROUP BY a HAVING id > 1",
			mysql:    "select `app2`.`t`.`a` AS `id`,count(0) AS `n` from `app2`.`t` group by `app2`.`t`.`a` having (`id` > 1)",
			mariadb:  "select `app2`.`t`.`a` AS `id`,count(0) AS `n` from `app2`.`t` group by `app2`.`t`.`a` having `id` > 1",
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

// MariaDB 12.3 writes an ORDER BY expression without parentheses, so a column
// a select-list name hides can end an ORDER BY item without being the whole
// item. ORDER BY 1 + id beside a AS id reads the column, as the stored 1 +
// `app2`.`t`.`id` says, and plans nothing.
func TestMariaDBViewColumnAtTheEndOfAnOrderByExpression_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, held := mysqlViewColumnBodies("SELECT a AS id FROM t ORDER BY 1 + id",
		"select `app2`.`t`.`a` AS `id` from `app2`.`t` order by 1 + `app2`.`t`.`id`")

	diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions("mariadb"), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 0)
}

// Where the select list gives a column's name to another expression, a name
// alone in the ORDER BY or HAVING reads the expression, and the column's table
// in front of it is what reads the column. Each held body is the one the
// server stores for a declaration that writes the table, `ORDER BY t.id`
// beside `a AS id`, and is still another order than the declaration without
// it: a whole item, a descending one, a second one, beside a subquery or a
// sum, in HAVING, in a derived table, and in MariaDB's window. So is a name
// the select list gives one column against another column, MySQL's window,
// which reads the column, against one ordered by another column, an ORDER BY
// the name of another expression against the column the name hides, and a
// UNION ordered by one name of its result against another, which its last
// SELECT gives the expression the first name spells: the ORDER BY of a whole
// UNION reads the names of its result, not those of its last SELECT.
func TestMySQLViewSelectAlias_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "an order by a given name against the column it hides", dialect: "mysql",
			declared: "SELECT a AS id FROM t ORDER BY id",
			held:     "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name: "an order by a given name against the column it hides", dialect: "mariadb",
			declared: "SELECT a AS id FROM t ORDER BY id",
			held:     "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name: "a descending order by a given name", dialect: "mysql",
			declared: "SELECT a AS id FROM t ORDER BY id DESC",
			held:     "select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id` desc",
		},
		{
			name: "a second order by item naming a given name", dialect: "mariadb",
			declared: "SELECT a AS id, s FROM t ORDER BY s, id",
			held:     "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `s` from `app2`.`t` order by `app2`.`t`.`s`,`app2`.`t`.`id`",
		},
		{
			name: "an order by a name given to a subquery", dialect: "mysql",
			declared: "SELECT (SELECT MAX(b) FROM u) AS id FROM t ORDER BY id",
			held:     "select (select max(`app2`.`u`.`b`) from `app2`.`u`) AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name: "an order by a name given to a sum", dialect: "mariadb",
			declared: "SELECT a + 1 AS id FROM t ORDER BY id",
			held:     "select `app2`.`t`.`a` + 1 AS `id` from `app2`.`t` order by `app2`.`t`.`id`",
		},
		{
			name: "a given name in having against the column it hides", dialect: "mysql",
			declared: "SELECT a AS id, COUNT(*) AS n FROM t GROUP BY a, id HAVING id > 1",
			held: "select `app2`.`t`.`a` AS `id`,count(0) AS `n` from `app2`.`t` group by `app2`.`t`.`a`,`app2`.`t`.`id` " +
				"having (`app2`.`t`.`id` > 1)",
		},
		{
			name: "a derived table ordered by a given name against the column it hides", dialect: "mysql",
			declared: "SELECT q.id FROM (SELECT a AS id FROM t ORDER BY id LIMIT 5) AS q",
			held:     "select `q`.`id` AS `id` from (select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id` limit 5) `q`",
		},
		{
			name: "a derived table ordered by a given name against the column it hides", dialect: "mariadb",
			declared: "SELECT q.id FROM (SELECT a AS id FROM t ORDER BY id LIMIT 5) AS q",
			held:     "select `q`.`id` AS `id` from (select `app2`.`t`.`a` AS `id` from `app2`.`t` order by `app2`.`t`.`id` limit 5) `q`",
		},
		{
			name: "a window ordered by a given name against the column it hides", dialect: "mariadb",
			declared: "SELECT a AS id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM t",
			held:     "select `app2`.`t`.`a` AS `id`,row_number() over ( order by `app2`.`t`.`id`) AS `r` from `app2`.`t`",
		},
		{
			name: "a window ordered by a column a name hides against another column", dialect: "mysql",
			declared: "SELECT a AS id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM t",
			held:     "select `app2`.`t`.`a` AS `id`,row_number() OVER (ORDER BY `app2`.`t`.`a` )  AS `r` from `app2`.`t`",
		},
		{
			name: "an order by a name given to one column against another", dialect: "mysql",
			declared: "SELECT a AS id, s AS a FROM t ORDER BY a",
			held:     "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `a` from `app2`.`t` order by `app2`.`t`.`a`",
		},
		{
			name: "a union ordered by one result name against another its last select spells", dialect: "mariadb",
			declared: "SELECT id AS a, s AS m FROM t UNION SELECT a AS m, b AS z FROM u ORDER BY a",
			held: "select `app2`.`t`.`id` AS `a`,`app2`.`t`.`s` AS `m` from `app2`.`t` union " +
				"select `app2`.`u`.`a` AS `m`,`app2`.`u`.`b` AS `z` from `app2`.`u` order by `m`",
		},
		{
			name: "an order by the column a name hides against the name", dialect: "mariadb",
			declared: "SELECT a AS id, s AS a FROM t ORDER BY t.a",
			held:     "select `app2`.`t`.`a` AS `id`,`app2`.`t`.`s` AS `a` from `app2`.`t` order by `app2`.`t`.`s`",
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
