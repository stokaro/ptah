package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// A view whose body joins tables is stored by MySQL and MariaDB with the
// joins in parentheses, each ON condition in parentheses, a table alias
// without AS and a join keyword without INNER, CROSS or OUTER. The held bodies
// are those MySQL 26.10 and MariaDB 12.3 store, read from one database, so
// without its qualifier. A declaration of the same query plans nothing
// (stokaro/ptah#6757).
func TestMySQLViewJoin_MatchesTheStoredJoin(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "join with an alias", dialect: "mysql",
			declared: "SELECT t.id, a.name FROM t JOIN u a ON a.id = t.id",
			held:     "select `t`.`id` AS `id`,`a`.`name` AS `name` from (`t` join `u` `a` on((`a`.`id` = `t`.`id`)))",
		},
		{
			name: "mariadb join with an alias", dialect: "mariadb",
			declared: "SELECT t.id, a.name FROM t JOIN u a ON a.id = t.id",
			held:     "select `t`.`id` AS `id`,`a`.`name` AS `name` from (`t` join `u` `a` on(`a`.`id` = `t`.`id`))",
		},
		{
			name: "inner join with AS and two conditions", dialect: "mysql",
			declared: "SELECT t.id FROM t INNER JOIN u AS a ON a.id = t.id AND a.name = 'x'",
			held:     "select `t`.`id` AS `id` from (`t` join `u` `a` on(((`a`.`id` = `t`.`id`) and (`a`.`name` = 'x'))))",
		},
		{
			name: "mariadb inner join with AS and two conditions", dialect: "mariadb",
			declared: "SELECT t.id FROM t INNER JOIN u AS a ON a.id = t.id AND a.name = 'x'",
			held:     "select `t`.`id` AS `id` from (`t` join `u` `a` on(`a`.`id` = `t`.`id` and `a`.`name` = 'x'))",
		},
		{
			name: "two outer joins", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT OUTER JOIN u ON u.id = t.id LEFT JOIN w ON w.id = u.id",
			held: "select `t`.`id` AS `id` from ((`t` left join `u` on((`u`.`id` = `t`.`id`))) " +
				"left join `w` on((`w`.`id` = `u`.`id`)))",
		},
		{
			name: "a condition with its own group", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u ON (u.id = t.id OR u.id = t.x) AND t.x > 1",
			held: "select `t`.`id` AS `id` from (`t` join `u` on((((`u`.`id` = `t`.`id`) or (`u`.`id` = `t`.`x`)) " +
				"and (`t`.`x` > 1))))",
		},
		{
			name: "mariadb a condition with its own group", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u ON (u.id = t.id OR u.id = t.x) AND t.x > 1",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id` or `u`.`id` = `t`.`x`) and `t`.`x` > 1))",
		},
		{
			name: "cross join", dialect: "mysql",
			declared: "SELECT t.id FROM t CROSS JOIN u",
			held:     "select `t`.`id` AS `id` from (`t` join `u`)",
		},
		{
			name: "a join nested on the right", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN (u JOIN w ON w.id = u.id) ON u.id = t.id",
			held: "select `t`.`id` AS `id` from (`t` join (`u` join `w` on((`w`.`id` = `u`.`id`))) " +
				"on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "a join and a where clause", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id WHERE t.x = 1",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id`))) where (`t`.`x` = 1)",
		},
		{
			name: "a join to another database", dialect: "mysql",
			declared: "SELECT t.id, a.name FROM t JOIN crm6.accounts a ON a.id = t.id",
			held:     "select `t`.`id` AS `id`,`a`.`name` AS `name` from (`t` join `crm6`.`accounts` `a` on((`a`.`id` = `t`.`id`)))",
		},
		{
			name: "mariadb a right join with a USING list", dialect: "mariadb",
			declared: "SELECT t.id FROM t RIGHT JOIN u USING (id)",
			held:     "select `t`.`id` AS `id` from (`u` left join `t` on(`t`.`id` = `u`.`id`))",
		},
		{
			name: "mariadb a right join's USING column named without its relation", dialect: "mariadb",
			declared: "SELECT id FROM t RIGHT JOIN u USING (id)",
			held:     "select `u`.`id` AS `id` from (`u` left join `t` on(`t`.`id` = `u`.`id`))",
		},
		{
			name: "mariadb a right join's USING column in a condition and a grouping", dialect: "mariadb",
			declared: "SELECT id FROM t RIGHT JOIN u USING (id) WHERE id > 1 GROUP BY id",
			held:     "select `u`.`id` AS `id` from (`u` left join `t` on(`t`.`id` = `u`.`id`)) where `u`.`id` > 1 group by `u`.`id`",
		},
		{
			name: "mysql a right join with a USING list, whose equality MySQL writes with the right relation first", dialect: "mysql",
			declared: "SELECT t.id FROM t RIGHT JOIN u USING (id)",
			held:     "select `t`.`id` AS `id` from (`u` left join `t` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "mysql a right join's USING column named without its relation", dialect: "mysql",
			declared: "SELECT id FROM t RIGHT OUTER JOIN u USING (id)",
			held:     "select `u`.`id` AS `id` from (`u` left join `t` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "mysql a right join's USING column in a condition and a grouping", dialect: "mysql",
			declared: "SELECT id FROM t RIGHT JOIN u USING (id) WHERE id > 1 GROUP BY id",
			held: "select `u`.`id` AS `id` from (`u` left join `t` on((`u`.`id` = `t`.`id`))) where (`u`.`id` > 1) " +
				"group by `u`.`id`",
		},
		{
			name: "mysql a comparison of two columns in the select list, which MySQL writes in parentheses", dialect: "mysql",
			declared: "SELECT u.b = t.a AS flag FROM t JOIN u ON u.id = t.id",
			held:     "select (`u`.`b` = `t`.`a`) AS `flag` from (`t` join `u` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "mysql a comparison of two columns after another select item, over an outer join", dialect: "mysql",
			declared: "SELECT t.id, u.b = t.a AS flag FROM t LEFT JOIN u ON u.id = t.id",
			held:     "select `t`.`id` AS `id`,(`u`.`b` = `t`.`a`) AS `flag` from (`t` left join `u` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "mysql a comparison of two columns in the WHERE clause", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id WHERE u.b = t.a",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id`))) where (`u`.`b` = `t`.`a`)",
		},
		{
			name: "mysql a right join with a USING list of two columns", dialect: "mysql",
			declared: "SELECT t.id FROM t RIGHT JOIN u USING (id, b)",
			held:     "select `t`.`id` AS `id` from (`u` left join `t` on(((`u`.`id` = `t`.`id`) and (`u`.`b` = `t`.`b`))))",
		},
		{
			name: "a subquery that joins", dialect: "mysql",
			declared: "SELECT s.a FROM (SELECT t.id AS a FROM t JOIN u ON u.id = t.id) s",
			held:     "select `s`.`a` AS `a` from (select `t`.`id` AS `a` from (`t` join `u` on((`u`.`id` = `t`.`id`)))) `s`",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlLocalOptions(test.dialect), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 0)
			c.Assert(diff.HasChanges(), qt.IsFalse)
		})
	}
}

// A declared join that asks another query than the stored one is still a
// change: another join kind, a condition grouped another way, an outer join
// nested another way, a join the server reorders, which the comparison does
// not read, and a column of a USING list read from the other relation. Under
// an outer join the two columns of a USING list differ where one side has no
// row, so `SELECT id FROM t LEFT JOIN u USING (id)` reads t.id, and a view
// that reads u.id returns other rows.
func TestMySQLViewJoin_KeepsDifferentQueries(t *testing.T) {
	for _, test := range []struct{ name, dialect, declared, held string }{
		{
			name: "left join against a join", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT JOIN u ON u.id = t.id",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "a condition grouped another way", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id OR (u.id = t.x AND t.x > 1)",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id` or `u`.`id` = `t`.`x`) and `t`.`x` > 1))",
		},
		{
			name: "a group the declaration keeps against a condition without it", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u ON (u.id = t.id OR u.id = t.x) AND t.x > 1",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on(`u`.`id` = `t`.`id` or `u`.`id` = `t`.`x` and `t`.`x` > 1))",
		},
		{
			name: "an outer join nested on the right", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT JOIN (u JOIN w ON w.id = u.id) ON u.id = t.id",
			held: "select `t`.`id` AS `id` from ((`t` left join `u` on((`u`.`id` = `t`.`id`))) " +
				"join `w` on((`w`.`id` = `u`.`id`)))",
		},
		{
			name: "another alias", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u AS b ON b.id = t.id",
			held:     "select `t`.`id` AS `id` from (`t` join `u` `a` on((`a`.`id` = `t`.`id`)))",
		},
		{
			name: "a left join against the stored form of a right join", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT JOIN u ON u.id = t.id",
			held:     "select `t`.`id` AS `id` from (`u` left join `t` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "a right join against a left join of the same order", dialect: "mysql",
			declared: "SELECT t.id FROM t RIGHT JOIN u ON u.id = t.id",
			held:     "select `t`.`id` AS `id` from (`t` left join `u` on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "a right join after a join against one nested on the right", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id RIGHT JOIN w ON w.id = u.id",
			held: "select `t`.`id` AS `id` from (`t` join (`w` left join `u` on((`w`.`id` = `u`.`id`))) " +
				"on((`u`.`id` = `t`.`id`)))",
		},
		{
			name: "a comma join against a cross join it binds looser than", dialect: "mariadb",
			declared: "SELECT t.id FROM t, u LEFT JOIN w ON w.id = u.id",
			held:     "select `t`.`id` AS `id` from ((`t` join `u`) left join `w` on(`w`.`id` = `u`.`id`))",
		},
		{
			name: "a USING list against an inner join", dialect: "mysql",
			declared: "SELECT t.id FROM t LEFT JOIN u USING (id)",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`)))",
		},
		{
			name: "a USING list against another column", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u USING (a)",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name: "an equality of other columns written the other way round", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u ON t.id = u.a",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`a`)))",
		},
		{
			name: "an equality whose right column an addition reads", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id + 1",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id` + 1))",
		},
		{
			name: "an equality whose left column an addition reads", dialect: "mariadb",
			declared: "SELECT t.id FROM t JOIN u ON t.a + u.id = t.id",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`a` + `t`.`id` = `u`.`id`))",
		},
		{
			name: "a left join's USING column named without its relation against the right relation's", dialect: "mysql",
			declared: "SELECT id FROM t LEFT JOIN u USING (id)",
			held:     "select `u`.`id` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`)))",
		},
		{
			name: "a left join's USING column in a condition against the right relation's", dialect: "mysql",
			declared: "SELECT t.a FROM t LEFT JOIN u USING (id) WHERE id IS NULL",
			held:     "select `t`.`a` AS `a` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) where (`u`.`id` is null)",
		},
		{
			name: "a right join's USING column named without its relation against the left relation's", dialect: "mariadb",
			declared: "SELECT id FROM t RIGHT JOIN u USING (id)",
			held:     "select `t`.`id` AS `id` from (`u` left join `t` on(`t`.`id` = `u`.`id`))",
		},
		{
			name: "a USING list against a condition on one relation", dialect: "mysql",
			declared: "SELECT id FROM t JOIN u USING (id)",
			held:     "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `t`.`id`)))",
		},
		{
			name: "a USING list after a join, which the comparison does not read", dialect: "mysql",
			declared: "SELECT t.id FROM t JOIN u USING (id) JOIN w USING (id)",
			held: "select `t`.`id` AS `id` from ((`t` join `u` on((`t`.`id` = `u`.`id`))) " +
				"join `w` on((`t`.`id` = `w`.`id`)))",
		},
		{
			name: "a GROUP BY of an alias named for the USING column against one of the column", dialect: "mysql",
			declared: "SELECT u.b AS id FROM t LEFT JOIN u USING (id) GROUP BY id, u.b",
			held: "select `u`.`b` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) " +
				"group by `t`.`id`,`u`.`b`",
		},
		{
			name: "a GROUP BY of an alias named for the USING column against one of the column", dialect: "mariadb",
			declared: "SELECT u.b AS id FROM t LEFT JOIN u USING (id) GROUP BY id, u.b",
			held: "select `u`.`b` AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) " +
				"group by `t`.`id`,`u`.`b`",
		},
		{
			name: "an ORDER BY of an alias named for the USING column against one of the column", dialect: "mysql",
			declared: "SELECT u.b AS id FROM t LEFT JOIN u USING (id) ORDER BY id",
			held:     "select `u`.`b` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) order by `t`.`id`",
		},
		{
			name: "an ORDER BY of a bare alias of a call named for the USING column against one of the column", dialect: "mariadb",
			declared: "SELECT IFNULL(u.b, 0) id FROM t LEFT JOIN u USING (id) ORDER BY id",
			held:     "select ifnull(`u`.`b`,0) AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) order by `t`.`id`",
		},
		{
			name: "a HAVING of an alias named for the USING column against one of the column", dialect: "mysql",
			declared: "SELECT sum(t.a) AS id FROM t LEFT JOIN u USING (id) GROUP BY t.id HAVING id > 1",
			held: "select sum(`t`.`a`) AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) " +
				"group by `t`.`id` having (`t`.`id` > 1)",
		},
		{
			name: "an ORDER BY of the USING column under an alias of the left column against the right one", dialect: "mysql",
			declared: "SELECT t.id AS id FROM t LEFT JOIN u USING (id) ORDER BY id",
			held:     "select `u`.`id` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) order by `u`.`id`",
		},
		{
			name: "an ORDER BY of the USING column under an alias of the left column against the right one", dialect: "mariadb",
			declared: "SELECT t.id AS id FROM t LEFT JOIN u USING (id) ORDER BY id",
			held:     "select `u`.`id` AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) order by `u`.`id`",
		},
		{
			name: "a HAVING alone of an alias named for the USING column against one of the column", dialect: "mysql",
			declared: "SELECT t.a AS id, id AS k FROM t LEFT JOIN u USING (id) HAVING id > 1",
			held: "select `t`.`a` AS `id`,`t`.`id` AS `k` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) " +
				"having (`t`.`id` > 1)",
		},
		{
			name: "a HAVING of an alias after DISTINCT named for the USING column against one of the column", dialect: "mariadb",
			declared: "SELECT DISTINCT sum(t.a) AS id FROM t LEFT JOIN u USING (id) GROUP BY t.id HAVING id > 1",
			held: "select distinct sum(`t`.`a`) AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) " +
				"group by `t`.`id` having `t`.`id` > 1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlLocalOptions(test.dialect), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}

// A view whose body joins with RIGHT JOIN, with a USING list or with a comma
// is stored rewritten: a right join as the left join with its sides swapped, a
// USING list as the ON condition it stands for, and a comma as a join. The
// held bodies are those MySQL 26.10 and MariaDB 12.3 store for the declared
// one, read from one database. A declaration of the same query plans nothing
// (stokaro/ptah#6775).
func TestMySQLViewJoin_MatchesARewrittenJoin(t *testing.T) {
	for _, test := range []struct{ name, declared, mysql, mariadb string }{
		{
			name:     "a right join",
			declared: "SELECT t.id, u.b FROM t RIGHT JOIN u ON u.id = t.id",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`u` left join `t` on((`u`.`id` = `t`.`id`)))",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`u` left join `t` on(`u`.`id` = `t`.`id`))",
		},
		{
			name:     "a right outer join with aliases",
			declared: "SELECT x.id FROM t AS x RIGHT OUTER JOIN u AS y ON y.id = x.id",
			mysql:    "select `x`.`id` AS `id` from (`u` `y` left join `t` `x` on((`y`.`id` = `x`.`id`)))",
			mariadb:  "select `x`.`id` AS `id` from (`u` `y` left join `t` `x` on(`y`.`id` = `x`.`id`))",
		},
		{
			name:     "a right join after a join",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id RIGHT JOIN w ON w.id = u.id",
			mysql: "select `t`.`id` AS `id` from (`w` left join (`t` join `u` on((`u`.`id` = `t`.`id`))) " +
				"on((`w`.`id` = `u`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from (`w` left join (`t` join `u` on(`u`.`id` = `t`.`id`)) on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "a join after a right join",
			declared: "SELECT t.id FROM t RIGHT JOIN u ON u.id = t.id JOIN w ON w.id = u.id",
			mysql: "select `t`.`id` AS `id` from ((`u` left join `t` on((`u`.`id` = `t`.`id`))) " +
				"join `w` on((`w`.`id` = `u`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from ((`u` left join `t` on(`u`.`id` = `t`.`id`)) join `w` on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "two right joins",
			declared: "SELECT t.id FROM t RIGHT JOIN u ON u.id = t.id RIGHT JOIN w ON w.id = u.id",
			mysql: "select `t`.`id` AS `id` from (`w` left join (`u` left join `t` on((`u`.`id` = `t`.`id`))) " +
				"on((`w`.`id` = `u`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from (`w` left join (`u` left join `t` on(`u`.`id` = `t`.`id`)) on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "a right join to a group",
			declared: "SELECT t.id FROM t RIGHT JOIN (u JOIN w ON w.id = u.id) ON u.id = t.id",
			mysql: "select `t`.`id` AS `id` from ((`u` join `w` on((`w`.`id` = `u`.`id`))) " +
				"left join `t` on((`u`.`id` = `t`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from ((`u` join `w` on(`w`.`id` = `u`.`id`)) left join `t` on(`u`.`id` = `t`.`id`))",
		},
		{
			name:     "a right join nested on the right",
			declared: "SELECT t.id FROM w JOIN (t RIGHT JOIN u ON u.id = t.id) ON w.id = u.id",
			mysql: "select `t`.`id` AS `id` from (`w` join (`u` left join `t` on((`u`.`id` = `t`.`id`))) " +
				"on((`w`.`id` = `u`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from (`w` join (`u` left join `t` on(`u`.`id` = `t`.`id`)) on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "a right join and a left join",
			declared: "SELECT t.id FROM t RIGHT JOIN u ON u.id = t.id LEFT JOIN w ON w.id = u.id",
			mysql: "select `t`.`id` AS `id` from ((`u` left join `t` on((`u`.`id` = `t`.`id`))) " +
				"left join `w` on((`w`.`id` = `u`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from ((`u` left join `t` on(`u`.`id` = `t`.`id`)) left join `w` on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING list",
			declared: "SELECT t.id, u.b FROM t JOIN u USING (id)",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a left join with a USING list",
			declared: "SELECT t.id, u.b FROM t LEFT JOIN u USING (id)",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` left join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` left join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING list and columns named without their relation",
			declared: "SELECT id, b FROM t JOIN u USING (id)",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a left join's USING column named without its relation",
			declared: "SELECT id FROM t LEFT JOIN u USING (id)",
			mysql:    "select `t`.`id` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING column in a condition",
			declared: "SELECT t.a FROM t LEFT JOIN u USING (id) WHERE id IS NULL",
			mysql:    "select `t`.`a` AS `a` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) where (`t`.`id` is null)",
			mariadb:  "select `t`.`a` AS `a` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) where `t`.`id` is null",
		},
		{
			name:     "a USING column of aliased relations in the order",
			declared: "SELECT id, b FROM t x JOIN u y USING (id) ORDER BY id",
			mysql:    "select `x`.`id` AS `id`,`y`.`b` AS `b` from (`t` `x` join `u` `y` on((`x`.`id` = `y`.`id`))) order by `x`.`id`",
			mariadb:  "select `x`.`id` AS `id`,`y`.`b` AS `b` from (`t` `x` join `u` `y` on(`x`.`id` = `y`.`id`)) order by `x`.`id`",
		},
		{
			name:     "a USING column in a function",
			declared: "SELECT COALESCE(id, 0) AS c FROM t LEFT JOIN u USING (id)",
			mysql:    "select coalesce(`t`.`id`,0) AS `c` from (`t` left join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select coalesce(`t`.`id`,0) AS `c` from (`t` left join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "an alias named as a USING column",
			declared: "SELECT a AS id FROM t JOIN u USING (id)",
			mysql:    "select `t`.`a` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`a` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING column in a having clause",
			declared: "SELECT id FROM t JOIN u USING (id) HAVING id > 0",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`))) having (`t`.`id` > 0)",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`)) having `t`.`id` > 0",
		},
		{
			name:     "an ORDER BY of the USING column under an alias of the column itself",
			declared: "SELECT t.id AS id FROM t LEFT JOIN u USING (id) ORDER BY id",
			mysql:    "select `t`.`id` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) order by `t`.`id`",
			mariadb:  "select `t`.`id` AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) order by `t`.`id`",
		},
		{
			name:     "an ORDER BY of the USING column under an alias of the column itself, beside another column",
			declared: "SELECT t.id AS id, u.b AS b FROM t LEFT JOIN u USING (id) ORDER BY id",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) order by `t`.`id`",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) order by `t`.`id`",
		},
		{
			name:     "an ORDER BY of the USING column after DISTINCT",
			declared: "SELECT DISTINCT id FROM t LEFT JOIN u USING (id) ORDER BY id",
			mysql:    "select distinct `t`.`id` AS `id` from (`t` left join `u` on((`t`.`id` = `u`.`id`))) order by `t`.`id`",
			mariadb:  "select distinct `t`.`id` AS `id` from (`t` left join `u` on(`t`.`id` = `u`.`id`)) order by `t`.`id`",
		},
		{
			name:     "a USING column a later union branch reads from another relation",
			declared: "SELECT id FROM t JOIN u USING (id) UNION ALL SELECT id FROM w",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`))) union all select `w`.`id` AS `id` from `w`",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`)) union all select `w`.`id` AS `id` from `w`",
		},
		{
			name:     "a call named for the USING column",
			declared: "SELECT YEAR(t.d) AS y FROM t JOIN u USING (year)",
			mysql:    "select year(`t`.`d`) AS `y` from (`t` join `u` on((`t`.`year` = `u`.`year`)))",
			mariadb:  "select year(`t`.`d`) AS `y` from (`t` join `u` on(`t`.`year` = `u`.`year`))",
		},
		{
			name:     "a USING column after a subquery, named without its relation",
			declared: "SELECT id FROM (SELECT id FROM t) s JOIN u USING (id)",
			mysql:    "select `s`.`id` AS `id` from ((select `t`.`id` AS `id` from `t`) `s` join `u` on((`s`.`id` = `u`.`id`)))",
			mariadb:  "select `s`.`id` AS `id` from ((select `t`.`id` AS `id` from `t`) `s` join `u` on(`s`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING list of two columns",
			declared: "SELECT t.id FROM t JOIN u USING (id, a)",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on(((`t`.`id` = `u`.`id`) and (`t`.`a` = `u`.`a`))))",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id` and `t`.`a` = `u`.`a`))",
		},
		{
			name:     "a USING list that repeats a column",
			declared: "SELECT t.id FROM t JOIN u USING (id, id)",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING list with aliases",
			declared: "SELECT x.id FROM t x JOIN u y USING (id)",
			mysql:    "select `x`.`id` AS `id` from (`t` `x` join `u` `y` on((`x`.`id` = `y`.`id`)))",
			mariadb:  "select `x`.`id` AS `id` from (`t` `x` join `u` `y` on(`x`.`id` = `y`.`id`))",
		},
		{
			name:     "a USING list and a where clause",
			declared: "SELECT t.id FROM t JOIN u USING (id) WHERE t.id > 1",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on((`t`.`id` = `u`.`id`))) where (`t`.`id` > 1)",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`t`.`id` = `u`.`id`)) where `t`.`id` > 1",
		},
		{
			name:     "a comma join",
			declared: "SELECT t.id, u.b FROM t, u WHERE t.id = u.id",
			mysql:    "select `t`.`id` AS `id`,`u`.`b` AS `b` from `t` join `u` where (`t`.`id` = `u`.`id`)",
			mariadb:  "select `t`.`id` AS `id`,`u`.`b` AS `b` from `t` join `u` where `t`.`id` = `u`.`id`",
		},
		{
			name:     "a comma join of three relations",
			declared: "SELECT t.id FROM t, u, w",
			mysql:    "select `t`.`id` AS `id` from `t` join `u` join `w`",
			mariadb:  "select `t`.`id` AS `id` from `t` join `u` join `w`",
		},
		{
			name:     "a comma before a join",
			declared: "SELECT t.id FROM t, u JOIN w ON w.id = u.id",
			mysql:    "select `t`.`id` AS `id` from `t` join (`u` join `w` on((`w`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from `t` join (`u` join `w` on(`w`.`id` = `u`.`id`))",
		},
		{
			name:     "a comma after a join",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id, w",
			mysql:    "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id`))) join `w`",
			mariadb:  "select `t`.`id` AS `id` from (`t` join `u` on(`u`.`id` = `t`.`id`)) join `w`",
		},
		{
			name:     "a comma between two joins",
			declared: "SELECT t.id FROM t JOIN u ON u.id = t.id, w JOIN t AS t2 ON t2.id = w.id",
			mysql: "select `t`.`id` AS `id` from (`t` join `u` on((`u`.`id` = `t`.`id`))) " +
				"join (`w` join `t` `t2` on((`t2`.`id` = `w`.`id`)))",
			mariadb: "select `t`.`id` AS `id` from (`t` join `u` on(`u`.`id` = `t`.`id`)) join (`w` join `t` `t2` on(`t2`.`id` = `w`.`id`))",
		},
		{
			name:     "a right join to a subquery",
			declared: "SELECT t.id FROM t RIGHT JOIN (SELECT id FROM u) s ON s.id = t.id",
			mysql:    "select `t`.`id` AS `id` from ((select `u`.`id` AS `id` from `u`) `s` left join `t` on((`s`.`id` = `t`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from ((select `u`.`id` AS `id` from `u`) `s` left join `t` on(`s`.`id` = `t`.`id`))",
		},
		{
			name:     "a USING list after a subquery",
			declared: "SELECT s.id FROM (SELECT id FROM t) s JOIN u USING (id)",
			mysql:    "select `s`.`id` AS `id` from ((select `t`.`id` AS `id` from `t`) `s` join `u` on((`s`.`id` = `u`.`id`)))",
			mariadb:  "select `s`.`id` AS `id` from ((select `t`.`id` AS `id` from `t`) `s` join `u` on(`s`.`id` = `u`.`id`))",
		},
		{
			name:     "a USING list to a subquery",
			declared: "SELECT t.id FROM t JOIN (SELECT id FROM u) s USING (id)",
			mysql:    "select `t`.`id` AS `id` from (`t` join (select `u`.`id` AS `id` from `u`) `s` on((`t`.`id` = `s`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from (`t` join (select `u`.`id` AS `id` from `u`) `s` on(`t`.`id` = `s`.`id`))",
		},
		{
			name:     "a comma before a subquery",
			declared: "SELECT t.id FROM t, (SELECT 1 AS k) d",
			mysql:    "select `t`.`id` AS `id` from `t` join (select 1 AS `k`) `d`",
			mariadb:  "select `t`.`id` AS `id` from `t` join (select 1 AS `k`) `d`",
		},
		{
			name:     "a comma before a left join",
			declared: "SELECT t.id FROM t, u LEFT JOIN w ON w.id = u.id",
			mysql:    "select `t`.`id` AS `id` from `t` join (`u` left join `w` on((`w`.`id` = `u`.`id`)))",
			mariadb:  "select `t`.`id` AS `id` from `t` join (`u` left join `w` on(`w`.`id` = `u`.`id`))",
		},
	} {
		for _, engine := range []struct{ dialect, held string }{{"mysql", test.mysql}, {"mariadb", test.mariadb}} {
			t.Run(engine.dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				desired, held := mysqlLocalViewBodies(test.declared, engine.held)

				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlLocalOptions(engine.dialect), must.Must(builtin.New()))

				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, 0)
				c.Assert(diff.HasChanges(), qt.IsFalse)
			})
		}
	}
}

// PostgreSQL states no join spelling of its own, so the join fold does not
// read its bodies: a declaration in MySQL's stored form is still a change.
func TestMySQLViewJoin_IsMySQLsAlone(t *testing.T) {
	c := qt.New(t)
	desired, held := mysqlLocalViewBodies(
		"SELECT t.id FROM t JOIN u ON u.id = t.id",
		"SELECT t.id FROM (t JOIN u ON ((u.id = t.id)))",
	)

	diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlWholeServerOptions("postgres"), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 1)
}
