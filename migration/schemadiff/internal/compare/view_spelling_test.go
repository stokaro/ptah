package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// spelledView is a declared view query and the text a server stores for a view,
// as its catalog has it: MySQL 8.4 and 26.10, MariaDB 11.4 and ClickHouse 24.10
// and 26.12 write their own spelling, SQLite and SQL Server keep the author's.
type spelledView struct {
	name     string
	dialect  string
	declared string
	stored   string
}

// bodyChange compares the two sides of view.
func bodyChange(view spelledView) string {
	return compare.ViewDefinitionsWithDialect(
		schemamodel.View{Name: "v", Body: view.declared},
		catalog.View{Name: "v", Body: view.stored},
		view.dialect,
	).Changes["body"]
}

// TestViewDefinitionsWithDialect_ADifferentQueryIsAChange holds two queries that
// return other values, or name a column in another way, to a body change.
func TestViewDefinitionsWithDialect_ADifferentQueryIsAChange(t *testing.T) {
	tests := []spelledView{
		{name: "a comparison beside an operator", dialect: platform.SQLite, declared: "SELECT sum((a = 1) * b) AS x FROM t", stored: "SELECT sum(a = 1 * b) AS x FROM t"},
		{name: "a comparison not grouped beside an operator", dialect: platform.SQLite, declared: "SELECT 1 + a = b AS x FROM t", stored: "SELECT 1 + (a = b) AS x FROM t"},
		{name: "a comparison beside a comparison", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE (a = 1) = b", stored: "SELECT id FROM t WHERE a = 1 = b"},
		{name: "a comparison under a cast", dialect: platform.Postgres, declared: "SELECT a = 1::integer AS x FROM t", stored: "SELECT (a = 1)::integer AS x FROM t"},
		{name: "a comparison under a collation", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE (s = 'x') COLLATE nocase", stored: "SELECT id FROM t WHERE s = 'x' COLLATE nocase"},
		{name: "a comparison after the AND of a BETWEEN", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE a BETWEEN 0 AND (b = 1)", stored: "SELECT id FROM t WHERE a BETWEEN 0 AND b = 1"},
		{name: "a comparison beside an operator", dialect: platform.MySQL, declared: "SELECT id, 1 + a = b AS x FROM t", stored: "select `t`.`id` AS `id`,(1 + (`t`.`a` = `t`.`b`)) AS `x` from `t`"},
		{name: "a comparison beside an operator", dialect: platform.MariaDB, declared: "SELECT id, 1 + (a = b) AS x FROM t", stored: "select `t`.`id` AS `id`,1 + `t`.`a` = `t`.`b` AS `x` from `t`"},
		{name: "a comparison beside an operator", dialect: platform.ClickHouse, declared: "SELECT id, 1 + (a = b) AS x FROM t", stored: "SELECT id, (1 + a) = b AS x FROM t"},
		{name: "a comparison beside an operator", dialect: platform.SQLServer, declared: "SELECT CASE WHEN (a = 1) THEN 1 ELSE 0 END * b AS x FROM t", stored: "SELECT CASE WHEN a = 1 THEN 1 ELSE 0 * b END AS x FROM t"},
		{name: "the arguments of a table function", dialect: platform.ClickHouse, declared: "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('a'='b'))", stored: "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('a' = 'c'))"},

		{name: "a string after an apostrophe in a comment", dialect: platform.SQLite, declared: "SELECT id, -- don't change\n 'ACTIVE' AS s FROM t", stored: "SELECT id, -- don't change\n 'Active' AS s FROM t"},
		{name: "a string after an apostrophe in a block comment", dialect: platform.SQLite, declared: "SELECT id, /* don't */ 'ACTIVE' AS s FROM t", stored: "SELECT id, /* don't */ 'Active' AS s FROM t"},
		{name: "a condition moved out of a comment", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE a = 1 -- only:\n AND b = 2", stored: "SELECT id FROM t WHERE a = 1 -- only: AND b = 2\n"},
		{name: "a condition moved out of a comment", dialect: platform.SQLServer, declared: "SELECT id FROM t WHERE a = 1 -- only:\n AND b = 2", stored: "SELECT id FROM t WHERE a = 1 -- only: AND b = 2\n"},
		{name: "a comparison after a quantified subquery's operand", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE a = (1 = ALL (SELECT f FROM t))", stored: "select `t`.`id` AS `id` from `t` where `t`.`a` = 1 = all (select `t`.`f` from `t`)"},
		{name: "a comparison before IN", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE b = 2 IN (1)", stored: "select `t`.`id` AS `id` from `t` where ((`t`.`b` = 2) = 1)"},
		{name: "a comparison before IN over two members", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE b = 2 IN (1, 5)", stored: "select `t`.`id` AS `id` from `t` where ((`t`.`b` = 2) in (1,5))"},
		{name: "a comparison before LIKE", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE b = 2 NOT LIKE '1'", stored: "select `t`.`id` AS `id` from `t` where ((`t`.`b` = 2) not like '1')"},
		{name: "a comparison before REGEXP", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE b = 2 REGEXP '1'", stored: "select `t`.`id` AS `id` from `t` where (`t`.`b` = 2) regexp '1'"},
		{name: "a comparison before BETWEEN", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE b = 2 BETWEEN 1 AND 3", stored: "select `t`.`id` AS `id` from `t` where (`t`.`b` = 2) between 1 and 3"},
		{name: "BETWEEN before IN", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE b BETWEEN 0 AND 5 IN (0)", stored: "select `t`.`id` AS `id` from `t` where ((`t`.`b` between 0 and 5) = 0)"},
		{name: "a condition after a comment", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE a = 1 -- only:\n AND b = 2", stored: "select `t`.`id` AS `id` from `t` where (`t`.`a` = 1)"},
		{name: "a condition after a comment", dialect: platform.ClickHouse, declared: "SELECT id FROM t WHERE a = 1 -- only:\n AND b = 2", stored: "SELECT id FROM t WHERE a = 1"},

		{name: "an alias named after the aggregate", dialect: platform.SQLite, declared: "SELECT count(id) AS count FROM t", stored: "SELECT count(id) FROM t"},
		{name: "an alias named after the aggregate", dialect: platform.SQLServer, declared: "SELECT max(a) AS max, id FROM t GROUP BY id", stored: "SELECT max(a) AS top, id FROM t GROUP BY id"},
		{name: "an alias named after the aggregate", dialect: platform.MySQL, declared: "SELECT count(id) FROM t", stored: "select count(`t`.`id`) AS `count` from `t`"},
		{name: "no alias on an aggregate", dialect: platform.MySQL, declared: "SELECT count(id) AS count FROM t", stored: "select count(`t`.`id`) AS `count(id)` from `t`"},
		{name: "an alias named after the aggregate", dialect: platform.ClickHouse, declared: "SELECT count(id) AS count FROM t", stored: "SELECT count(id) FROM t"},
		{name: "an alias named after an operand", dialect: platform.SQLite, declared: "SELECT a - b AS b FROM t", stored: "SELECT a - b FROM t"},
		{name: "an alias named after an operand", dialect: platform.Postgres, declared: "SELECT a - b FROM t", stored: "SELECT a - b AS b FROM t"},
		{name: "an alias named after an operand", dialect: platform.MariaDB, declared: "SELECT a - b FROM t", stored: "select `t`.`a` - `t`.`b` AS `b` from `t`"},
		{name: "another expression under the name of the stored one", dialect: platform.MySQL, declared: "SELECT max(b) FROM t", stored: "select max(`t`.`a`) AS `max(a)` from `t`"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(bodyChange(test), qt.Not(qt.Equals), "")
		})
	}
}

// TestViewDefinitionsWithDialect_OneQueryInTwoSpellingsIsNoChange holds a query
// and another spelling of it to no change.
func TestViewDefinitionsWithDialect_OneQueryInTwoSpellingsIsNoChange(t *testing.T) {
	tests := []spelledView{
		{name: "comparisons under AND", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE (a = 1) AND (b = 2)", stored: "SELECT id FROM t WHERE a = 1 AND b = 2"},
		{name: "a comparison as a select-list expression", dialect: platform.SQLite, declared: "SELECT (a = 1) AS x, (b > 2) FROM t", stored: "SELECT a = 1 AS x, b > 2 FROM t"},
		{name: "a comparison in a CASE", dialect: platform.SQLServer, declared: "SELECT CASE WHEN (a = 1) THEN 1 ELSE 0 END AS x FROM t", stored: "SELECT CASE WHEN a = 1 THEN 1 ELSE 0 END AS x FROM t"},
		{name: "a comparison in ON", dialect: platform.SQLite, declared: "SELECT t.id FROM t JOIN u ON (u.t_id = t.id)", stored: "SELECT t.id FROM t JOIN u ON u.t_id = t.id"},
		{name: "a comparison twice in parentheses", dialect: platform.SQLite, declared: "SELECT id FROM t WHERE ((a = 1))", stored: "SELECT id FROM t WHERE a = 1"},
		{name: "a comparison beside an operator", dialect: platform.MySQL, declared: "SELECT id, 1 + a = b AS x FROM t", stored: "select `t`.`id` AS `id`,((1 + `t`.`a`) = `t`.`b`) AS `x` from `t`"},
		{name: "a comparison beside an operator", dialect: platform.MariaDB, declared: "SELECT sum((a = 1) * b) AS x FROM t", stored: "select sum((`t`.`a` = 1) * `t`.`b`) AS `x` from `t`"},
		{name: "a comparison beside a quantified subquery", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE (a = 1) = ALL (SELECT f FROM t)", stored: "select `t`.`id` AS `id` from `t` where `t`.`a` = 1 = all (select `t`.`f` from `t`)"},
		{name: "a comparison before IS beside a subquery", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE (a = 1) IS NULL AND b = (SELECT 1)", stored: "select `t`.`id` AS `id` from `t` where `t`.`a` = 1 is null and `t`.`b` = (select 1)"},
		{name: "IN beside a comparison", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE b = 2 IN (1)", stored: "select `t`.`id` AS `id` from `t` where (`t`.`b` = (2 = 1))"},
		{name: "a condition in the upper bound of BETWEEN", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE b BETWEEN 0 AND 5 IN (0, 7)", stored: "select `t`.`id` AS `id` from `t` where `t`.`b` between 0 and (5 in (0,7))"},
		{name: "a negated comparison", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE NOT (a = 1)", stored: "select `t`.`id` AS `id` from `t` where (`t`.`a` <> 1)"},
		{name: "a pattern beside a comparison", dialect: platform.MySQL, declared: "SELECT id FROM t WHERE s LIKE 'a%' OR (s = 'b')", stored: "select `t`.`id` AS `id` from `t` where ((`t`.`s` like 'a%') or (`t`.`s` = 'b'))"},
		{name: "a comparison beside an operator", dialect: platform.ClickHouse, declared: "SELECT id, 1 + a = b AS x FROM t", stored: "SELECT id, (1 + a) = b AS x FROM t"},
		{name: "a condition with NOT, AND and OR", dialect: platform.ClickHouse, declared: "SELECT id FROM t WHERE NOT a = 1 AND b = 2 OR id = 3", stored: "SELECT id FROM t WHERE ((NOT (a = 1)) AND (b = 2)) OR (id = 3)"},
		{name: "the arguments of a table function", dialect: platform.ClickHouse, declared: "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('a'='b')) WHERE id > 0", stored: "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('a' = 'b')) WHERE id > 0"},

		{name: "a comment added", dialect: platform.SQLite, declared: "SELECT id -- the key\n FROM t", stored: "SELECT id FROM t"},
		{name: "a comment removed", dialect: platform.SQLServer, declared: "SELECT id FROM t", stored: "SELECT id /* the key, don't drop */ FROM t"},
		{name: "spacing around a comment", dialect: platform.SQLite, declared: "SELECT id, -- Don't  Change\n 'Active' AS s FROM t", stored: "select  id,\n -- don't change\n 'Active' as s from t"},
		{name: "a comment the server drops", dialect: platform.MySQL, declared: "-- lead's\nSELECT id, a /* don't */ FROM t WHERE a = 1 # x\n AND b = 2", stored: "select `t`.`id` AS `id`,`t`.`a` AS `a` from `t` where ((`t`.`a` = 1) and (`t`.`b` = 2))"},
		{name: "a comment the server drops", dialect: platform.MariaDB, declared: "SELECT id FROM t WHERE a = 1 -- don't\n AND b = 2", stored: "select `t`.`id` AS `id` from `t` where `t`.`a` = 1 and `t`.`b` = 2"},
		{name: "a comment the server drops", dialect: platform.ClickHouse, declared: "SELECT id FROM t WHERE a = 1 -- don't\n AND b = 2", stored: "SELECT id FROM t WHERE (a = 1) AND (b = 2)"},

		{name: "an aggregate the server names", dialect: platform.Postgres, declared: "SELECT count(*), a FROM t GROUP BY a", stored: "SELECT count(*) AS count, a FROM t GROUP BY a"},
		{name: "an aggregate the server names", dialect: platform.CockroachDB, declared: "SELECT max(a) FROM t", stored: "SELECT max(a) AS max FROM t"},
		{name: "an aggregate the server names", dialect: platform.MySQL, declared: "SELECT count(id), max( a ) FROM t", stored: "select count(`t`.`id`) AS `count(id)`,max(`t`.`a`) AS `max( a )` from `t`"},
		{name: "an operation the server names", dialect: platform.MariaDB, declared: "SELECT a - b FROM t", stored: "select `t`.`a` - `t`.`b` AS `a - b` from `t`"},
		{name: "a column under its own name", dialect: platform.SQLite, declared: "SELECT id AS id, t.a AS a FROM t AS t", stored: "SELECT id, t.a FROM t"},
		{name: "a column under its own name after DISTINCT ON", dialect: platform.Postgres, declared: "SELECT DISTINCT ON (a) id FROM t", stored: "SELECT DISTINCT ON (a) id AS id FROM t"},
		{name: "an operand and its alias", dialect: platform.MySQL, declared: "SELECT a - b AS b FROM t", stored: "select (`t`.`a` - `t`.`b`) AS `b` from `t`"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(bodyChange(test), qt.Equals, "")
		})
	}
}

// spelledTrigger is a declared trigger body and the one a server stores. Each
// server keeps the text of the statement.
type spelledTrigger struct {
	name     string
	dialect  string
	declared string
	stored   string
}

// triggerBodyChange compares the two sides of trigger.
func triggerBodyChange(trigger spelledTrigger) string {
	return compare.TriggerDefinitions(
		schemamodel.Trigger{Name: "tr", Table: "t", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: trigger.declared},
		catalog.Trigger{Name: "tr", Table: "t", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: trigger.stored},
		trigger.dialect,
		identifier.ForDialect(trigger.dialect),
	).Changes["body"]
}

// TestTriggerDefinitions_ADifferentStatementIsAChange holds two trigger bodies
// that do other work to a body change.
func TestTriggerDefinitions_ADifferentStatementIsAChange(t *testing.T) {
	const active = "BEGIN\n -- don't touch\n UPDATE t SET s = 'Active' WHERE id = NEW.id;\nEND"
	const louder = "BEGIN\n -- don't touch\n UPDATE t SET s = 'ACTIVE' WHERE id = NEW.id;\nEND"
	const assigned = "BEGIN\n /* it's */ SET NEW.s = 'Active';\nEND"
	const reassigned = "BEGIN\n /* it's */ SET NEW.s = 'ACTIVE';\nEND"
	const purge = "BEGIN\n -- purge: DELETE FROM log;\n UPDATE t SET a = 1;\nEND"
	const purges = "BEGIN\n -- purge:\n DELETE FROM log;\n UPDATE t SET a = 1;\nEND"
	tests := []spelledTrigger{
		{name: "a string after an apostrophe in a comment", dialect: platform.SQLite, declared: louder, stored: active},
		{name: "a string after an apostrophe in a comment", dialect: platform.Postgres, declared: louder, stored: active},
		{name: "a string after an apostrophe in a comment", dialect: platform.CockroachDB, declared: louder, stored: active},
		{name: "a string after an apostrophe in a comment", dialect: platform.SQLServer, declared: louder, stored: active},
		{name: "a string after an apostrophe in a comment", dialect: platform.MySQL, declared: reassigned, stored: assigned},
		{name: "a string after an apostrophe in a comment", dialect: platform.MariaDB, declared: reassigned, stored: assigned},
		{name: "a string after an apostrophe in a hash comment", dialect: platform.MySQL, declared: "BEGIN\n # it's\n SET NEW.s = 'ACTIVE';\nEND", stored: "BEGIN\n # it's\n SET NEW.s = 'Active';\nEND"},
		{name: "a statement moved out of a comment", dialect: platform.SQLite, declared: purges, stored: purge},
		{name: "a statement moved out of a comment", dialect: platform.Postgres, declared: purges, stored: purge},
		{name: "a statement moved out of a comment", dialect: platform.MySQL, declared: purges, stored: purge},
		{name: "a statement moved out of a comment", dialect: platform.SQLServer, declared: purges, stored: purge},
		{name: "a comparison beside an operator", dialect: platform.MySQL, declared: "SET NEW.a = 1 + (NEW.a = NEW.b)", stored: "SET NEW.a = 1 + NEW.a = NEW.b"},
		{name: "a comparison under a cast", dialect: platform.Postgres, declared: "BEGIN NEW.a := (a = 1)::integer; RETURN NEW; END", stored: "BEGIN NEW.a := a = 1::integer; RETURN NEW; END"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(triggerBodyChange(test), qt.Not(qt.Equals), "")
		})
	}
}

// TestTriggerDefinitions_OneStatementInTwoSpellingsIsNoChange holds a body and
// another spelling of it to no change.
func TestTriggerDefinitions_OneStatementInTwoSpellingsIsNoChange(t *testing.T) {
	tests := []spelledTrigger{
		{name: "case and spacing beside a comment", dialect: platform.SQLite, declared: "BEGIN\n -- don't touch\n UPDATE t SET s = 'Active';\nEND", stored: "begin\n\n -- don't   touch\n update t  set s = 'Active';\nend"},
		{name: "case and spacing beside a comment", dialect: platform.MySQL, declared: "BEGIN\n # it's\n SET NEW.s = 'Active';\nEND", stored: "begin\n # it's\n set new.s  = 'Active';\nend"},
		{name: "a line comment that ends in a backslash", dialect: platform.MySQL, declared: "BEGIN\n -- c:\\\n SET NEW.s = 'Active';\nEND", stored: "begin\n -- c:\\\n set new.s = 'Active';\nend"},
		{name: "a comparison in IF", dialect: platform.MySQL, declared: "BEGIN IF (NEW.a = 1) THEN SET NEW.b = 2; END IF; END", stored: "BEGIN IF NEW.a = 1 THEN SET NEW.b = 2; END IF; END"},
		{name: "comparisons under OR", dialect: platform.SQLite, declared: "BEGIN DELETE FROM u WHERE (a = 1) OR (b = 2); END", stored: "BEGIN DELETE FROM u WHERE a = 1 OR b = 2; END"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(triggerBodyChange(test), qt.Equals, "")
		})
	}
}
