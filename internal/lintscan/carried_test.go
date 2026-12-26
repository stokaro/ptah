package lintscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/sqlserverexec"
)

// carriedSQL are the statements the one statement of sql carries.
func carriedSQL(c *qt.C, dialect, sql string) (statements []blockLine, unread string) {
	c.Helper()
	mode := lintscan.ForDialect(dialect)
	split := lintscan.Split(sql, mode)
	c.Assert(split, qt.HasLen, 1)
	carried, ok := mode.Carries(split[0])
	c.Assert(ok, qt.IsTrue)
	for _, stmt := range carried.Statements {
		statements = append(statements, blockLine{SQL: stmt.SQL, Line: stmt.Line, Partial: stmt.Partial})
	}
	return statements, carried.Unread
}

// A statement that runs another is read for it, in each spelling the engine
// has.
func TestCarries_HappyPath(t *testing.T) {
	const dynamic = "runs SQL it builds when it runs"
	drop := []blockLine{{SQL: "DROP TABLE users", Line: 1}}
	deletes := []blockLine{{SQL: "DELETE FROM users", Line: 1}}
	for _, test := range []struct {
		name, dialect, sql string
		want               []blockLine
		unread             string
	}{
		{name: "EXPLAIN ANALYZE", dialect: platform.Postgres, sql: "EXPLAIN ANALYZE DELETE FROM users", want: deletes},
		{name: "EXPLAIN ANALYZE VERBOSE", dialect: platform.Postgres, sql: "EXPLAIN ANALYZE VERBOSE\nDELETE FROM users",
			want: []blockLine{{SQL: "DELETE FROM users", Line: 2}}},
		{name: "EXPLAIN with options", dialect: platform.Postgres, sql: "EXPLAIN (BUFFERS, ANALYZE true, FORMAT json) DELETE FROM users", want: deletes},
		{name: "EXPLAIN ANALYZE of a WITH query", dialect: platform.Postgres, sql: "explain (analyze) WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d",
			want: []blockLine{{SQL: "WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d", Line: 1}}},
		{name: "CockroachDB's options", dialect: platform.CockroachDB, sql: "EXPLAIN ANALYZE (DISTSQL) DELETE FROM users", want: deletes},
		{name: "MySQL's format", dialect: platform.MySQL, sql: "EXPLAIN ANALYZE FORMAT=TREE DELETE FROM users", want: deletes},
		{name: "DESCRIBE ANALYZE", dialect: platform.MySQL, sql: "DESCRIBE ANALYZE DELETE FROM users", want: deletes},
		{name: "DESC ANALYZE", dialect: platform.MySQL, sql: "DESC ANALYZE DELETE FROM users", want: deletes},
		{name: "MariaDB's ANALYZE", dialect: platform.MariaDB, sql: "ANALYZE FORMAT=JSON DELETE FROM users", want: deletes},
		{name: "PREPARE AS", dialect: platform.Postgres, sql: "PREPARE p AS DELETE FROM users", want: deletes},
		{name: "PREPARE AS with types", dialect: platform.Postgres, sql: "PREPARE p (int, numeric(3, 1)) AS DELETE FROM users", want: deletes},
		{name: "PREPARE FROM a string", dialect: platform.MySQL, sql: "PREPARE x FROM 'DROP TABLE users'", want: drop},
		{name: "PREPARE FROM a double-quoted string", dialect: platform.MySQL, sql: `PREPARE x FROM "DROP TABLE users"`, want: drop},
		{name: "PREPARE FROM an expression", dialect: platform.MariaDB, sql: "PREPARE x FROM CONCAT('DROP TABLE ', 'users')", want: drop},
		{name: "PREPARE FROM a variable", dialect: platform.MySQL, sql: "PREPARE x FROM @s", unread: dynamic},
		{name: "EXECUTE IMMEDIATE", dialect: platform.MariaDB, sql: "EXECUTE IMMEDIATE 'DROP TABLE users'", want: drop},
		{name: "EXECUTE IMMEDIATE of a part", dialect: platform.MariaDB, sql: "EXECUTE IMMEDIATE CONCAT('DROP TABLE ', @t) USING 1",
			want: []blockLine{{SQL: "DROP TABLE _", Line: 1, Partial: true}}, unread: dynamic},
		{name: "SET STATEMENT", dialect: platform.MariaDB, sql: "SET STATEMENT max_statement_time=1, sort_buffer_size=(SELECT 1) FOR DROP TABLE users", want: drop},
		{name: "PARALLEL WITH", dialect: platform.ClickHouse,
			sql:  "CREATE TABLE a (id Int8) ENGINE=Log PARALLEL WITH DROP TABLE users PARALLEL WITH DROP TABLE b",
			want: []blockLine{{SQL: "DROP TABLE users", Line: 1}, {SQL: "DROP TABLE b", Line: 1}}},
		{name: "a carrier in a carrier", dialect: platform.MariaDB, sql: "SET STATEMENT max_statement_time=1 FOR EXECUTE IMMEDIATE 'DROP TABLE users'",
			want: []blockLine{{SQL: "EXECUTE IMMEDIATE 'DROP TABLE users'", Line: 1}, {SQL: "DROP TABLE users", Line: 1}}},
		{name: "a carrier in a carrier that builds its text", dialect: platform.MariaDB, sql: "SET STATEMENT max_statement_time=1 FOR EXECUTE IMMEDIATE @s",
			want: []blockLine{{SQL: "EXECUTE IMMEDIATE @s", Line: 1}}, unread: dynamic},
		{name: "an EXEC in the text of an EXEC", dialect: platform.SQLServer, sql: "EXEC('EXEC(''DROP TABLE '' + @name)')",
			want: []blockLine{{SQL: "DROP TABLE _", Line: 1, Partial: true}}, unread: dynamic},
		{name: "a variable in the text of an EXEC", dialect: platform.SQLServer, sql: "EXEC('DROP TABLE ' + @name)",
			want: []blockLine{{SQL: "DROP TABLE _", Line: 1, Partial: true}}, unread: dynamic},
		{name: "an EXEC of a variable", dialect: platform.SQLServer, sql: "EXEC sp_executesql @sql", unread: dynamic},
		{name: "an EXEC on a linked server", dialect: platform.SQLServer, sql: "EXEC('DROP TABLE users') AT remote", unread: "runs SQL on a linked server"},
		{name: "no dialect", dialect: "", sql: "EXECUTE IMMEDIATE 'DROP TABLE users'", want: drop},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, unread := carriedSQL(c, test.dialect, test.sql)

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(unread, qt.Equals, test.unread)
		})
	}
}

// A statement that runs no other carries none: one the engine only plans, one
// whose option is off, and one of another engine.
func TestCarries_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"EXPLAIN", platform.Postgres, "EXPLAIN DELETE FROM users"},
		{"EXPLAIN with ANALYZE off", platform.Postgres, "EXPLAIN (ANALYZE off, VERBOSE) DELETE FROM users"},
		{"EXPLAIN with another option of that value", platform.Postgres, "EXPLAIN (FORMAT analyze) DELETE FROM users"},
		{"EXPLAIN of a statement that names analyze", platform.Postgres, "EXPLAIN SELECT analyze FROM users"},
		{"ANALYZE of a table", platform.MariaDB, "ANALYZE TABLE users"},
		{"PostgreSQL's ANALYZE", platform.Postgres, "ANALYZE users"},
		{"EXECUTE of a prepared statement", platform.MySQL, "EXECUTE x"},
		{"SET of a variable", platform.MariaDB, "SET statement = 1"},
		{"SET PASSWORD", platform.MariaDB, "SET PASSWORD FOR joe = 'x'"},
		{"the lookup of a default's name", platform.SQLServer, sqlserverexec.DefaultConstraintBatch([]string{"dbo", "users"}, "name", "")},
		{"a comparison with PARALLEL", platform.ClickHouse, "SELECT PARALLEL FROM users"},
		{"a transaction", platform.Oracle, "BEGIN TRANSACTION"},
		{"BEGIN on MariaDB", platform.MariaDB, "BEGIN"},
		{"an EXEC of a procedure", platform.SQLServer, "EXEC dbo.seed @name"},
		{"an EXEC of a literal", platform.SQLServer, "PRINT 'DROP TABLE users'"},
		{"a DO on SQLite", platform.SQLite, "DO $$BEGIN DROP TABLE users; END$$"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)
			split := lintscan.Split(test.sql, mode)
			c.Assert(split, qt.HasLen, 1)

			carried, ok := mode.Carries(split[0])

			c.Assert(ok, qt.IsFalse)
			c.Assert(carried, qt.DeepEquals, lintscan.Carried{})
		})
	}
}

// An anonymous block of Oracle and a compound statement of MariaDB run their
// statements as a DO block does.
func TestCarries_ReadsTheStatementsOfAnAnonymousBlock(t *testing.T) {
	drop := func(line int) []blockLine { return []blockLine{{SQL: "DROP TABLE users", Line: line}} }
	for _, test := range []struct {
		name, dialect, sql string
		want               []blockLine
	}{
		{name: "PL/SQL", dialect: platform.Oracle, sql: "BEGIN\n  EXECUTE IMMEDIATE 'DROP TABLE users';\nEND;\n/", want: drop(2)},
		{name: "PL/SQL with a DECLARE section", dialect: platform.Oracle,
			sql:  "DECLARE\n n NUMBER := 1;\n CURSOR c IS SELECT 1 FROM dual;\nBEGIN\n IF n = 1 THEN\n  EXECUTE IMMEDIATE 'DROP TABLE ' || 'users' INTO n;\n END IF;\nEND;\n/",
			want: drop(6)},
		{name: "a routine of the block", dialect: platform.Oracle,
			sql:  "DECLARE\n PROCEDURE p(a NUMBER) IS\n  n NUMBER;\n BEGIN\n  EXECUTE IMMEDIATE q'[DROP TABLE users]';\n END p;\nBEGIN\n p(1);\nEND;\n/",
			want: drop(5)},
		{name: "a labeled block", dialect: platform.Oracle, sql: "<<main>>\nBEGIN\n DELETE FROM users;\nEND main;\n/",
			want: []blockLine{{SQL: "DELETE FROM users", Line: 3}}},
		{name: "FORALL", dialect: platform.Oracle, sql: "BEGIN\n FORALL i IN 1..l.COUNT SAVE EXCEPTIONS DELETE FROM users WHERE id = l(i);\nEND;\n/",
			want: []blockLine{{SQL: "DELETE FROM users WHERE id = l(i)", Line: 2}}},
		{name: "FORALL over a text", dialect: platform.Oracle, sql: "BEGIN\n FORALL i IN 1..2 EXECUTE IMMEDIATE 'DELETE FROM users WHERE id = :1' USING l(i);\nEND;\n/",
			want: []blockLine{{SQL: "DELETE FROM users WHERE id = :1", Line: 2}}},
		{name: "a cursor loop", dialect: platform.Oracle,
			sql:  "BEGIN\n FOR r IN (SELECT 1 AS a FROM dual) LOOP\n  r.a := 2;\n  pkg.log(r.a);\n  EXECUTE IMMEDIATE 'DROP TABLE users';\n END LOOP;\nEXCEPTION\n WHEN OTHERS THEN NULL;\nEND;\n/",
			want: drop(5)},
		{name: "a compound statement", dialect: platform.MariaDB, sql: "DELIMITER //\nBEGIN NOT ATOMIC\n DROP TABLE users;\nEND//\nDELIMITER ;", want: drop(2)},
		{name: "IF outside a routine", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nIF EXISTS (SELECT 1) THEN DROP TABLE users; ELSEIF 1 THEN SELECT 2; ELSE SELECT 3; END IF//\nDELIMITER ;",
			want: []blockLine{{SQL: "DROP TABLE users", Line: 1}, {SQL: "SELECT 2", Line: 1}, {SQL: "SELECT 3", Line: 1}}},
		{name: "loops", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE i INT DEFAULT 0;\n a: WHILE i < 1 DO DROP TABLE users; END WHILE;\n" +
				" REPEAT DROP TABLE users; ITERATE a; UNTIL CASE WHEN i > 0 THEN 1 ELSE 0 END END REPEAT;\n" +
				" FOR j IN 1..2 DO DROP TABLE users; END FOR;\n b: LOOP DROP TABLE users; LEAVE b; END LOOP; END//\nDELIMITER ;",
			want: append(append(drop(2), drop(3)...), append(drop(4), drop(5)...)...)},
		{name: "an Oracle-mode block", dialect: platform.MariaDB,
			sql:  "BEGIN\n FOR i IN 1..2 LOOP DROP TABLE users; END LOOP; n := 1; wipe(1);\nEND;",
			want: drop(2)},
		{name: "a handler", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR SQLSTATE VALUE '42S02', NOT FOUND BEGIN SELECT 1; END;\n DROP TABLE users; END//\nDELIMITER ;",
			want: []blockLine{{SQL: "SELECT 1", Line: 1}, {SQL: "DROP TABLE users", Line: 2}}},
		{name: "declarations with the words of a handler", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC DECLARE c CURSOR FOR SELECT 1; DECLARE handler INT; DROP TABLE users; END//\nDELIMITER ;",
			want: drop(1)},
		{name: "a handler of a SQLSTATE with no VALUE", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR SQLSTATE '42S02' DROP TABLE users; END//\nDELIMITER ;",
			want: drop(1)},
		{name: "dynamic SQL in a compound statement", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC EXECUTE IMMEDIATE 'DROP TABLE users'; END//\nDELIMITER ;",
			want: append([]blockLine{{SQL: "EXECUTE IMMEDIATE 'DROP TABLE users'", Line: 1}}, drop(1)...)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, unread := carriedSQL(c, test.dialect, test.sql)

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(unread, qt.Equals, "")
		})
	}
}

// The expressions of a block are kept beside its statements, with a call that
// writes no parentheses, and without the calls of the block's own routines.
func TestCarries_KeepsTheExpressionsOfABlock(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{name: "PERFORM", dialect: platform.Postgres, sql: "DO $$BEGIN PERFORM wipe(1); END$$", want: []string{"WIPE", "(", "1", ")", ";"}},
		{name: "a condition", dialect: platform.Postgres, sql: "DO $$BEGIN IF wipe() THEN NULL; END IF; END$$",
			want: []string{"WIPE", "(", ")", "THEN", ";"}},
		{name: "the head of a WHILE", dialect: platform.Postgres, sql: "DO $$BEGIN WHILE wipe() IN (1) LOOP NULL; END LOOP; END$$",
			want: []string{"WIPE", "(", ")", "IN", "(", "1", ")", "LOOP", ";"}},
		{name: "the query of a loop", dialect: platform.Postgres, sql: "DO $$BEGIN FOR r IN SELECT wipe() LOOP NULL; END LOOP; END$$",
			want: []string{"SELECT", "WIPE", "(", ")", "LOOP", ";"}},
		{name: "a DO block in a text", dialect: platform.Postgres, sql: "DO $$BEGIN EXECUTE 'DO $x$BEGIN PERFORM wipe(); END$x$'; END$$",
			want: []string{"WIPE", "(", ")", ";"}},
		{name: "FORALL", dialect: platform.Oracle, sql: "BEGIN FORALL i IN 1..2 DELETE FROM a; END;\n/", want: nil},
		{name: "the operand of a CASE", dialect: platform.Postgres, sql: "DO $$BEGIN CASE wipe() WHEN 1 THEN NULL; END CASE; END$$",
			want: []string{"WIPE", "(", ")", "1", "THEN", ";"}},
		{name: "an assignment", dialect: platform.Postgres, sql: "DO $$BEGIN n := wipe(); END$$", want: []string{"N", ":", "=", "WIPE", "(", ")", ";"}},
		{name: "an assignment to a quoted name", dialect: platform.Postgres, sql: `DO $$BEGIN "n" := wipe(); END$$`,
			want: []string{`"n"`, ":", "=", "WIPE", "(", ")", ";"}},
		{name: "a default", dialect: platform.Postgres, sql: "DO $$DECLARE n int := wipe(); BEGIN END$$",
			want: []string{"INT", ":", "=", "WIPE", "(", ")", ";"}},
		{name: "the condition of an EXIT", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP EXIT WHEN wipe(); END LOOP; END$$",
			want: []string{"WHEN", "WIPE", "(", ")", ";"}},
		{name: "a default in SQL/PSM", dialect: platform.MariaDB, sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE n INT DEFAULT wipe(); END//\nDELIMITER ;",
			want: []string{"N", "INT", "DEFAULT", "WIPE", "(", ")", ";"}},
		{name: "the condition of a REPEAT", dialect: platform.MariaDB, sql: "DELIMITER //\nREPEAT SET @a = 1; UNTIL wipe() END REPEAT//\nDELIMITER ;",
			want: []string{"WIPE", "(", ")"}},
		{name: "the value a routine of the block returns", dialect: platform.Oracle,
			sql: "DECLARE FUNCTION f RETURN NUMBER AS BEGIN RETURN wipe(1); END; BEGIN NULL; END;\n/", want: []string{"WIPE", "(", "1", ")", ";", ";"}},
		{name: "a call", dialect: platform.Oracle, sql: "BEGIN wipe(1); END;\n/", want: []string{"WIPE", "(", "1", ")", ";"}},
		{name: "a procedure of a package", dialect: platform.Oracle, sql: "BEGIN pkg.wipe; END;\n/", want: []string{"PKG", ".", "WIPE", ";", "PKG", "(", ")"}},
		{name: "an assignment in PL/SQL", dialect: platform.Oracle, sql: "BEGIN n := 1; END;\n/", want: []string{"N", ":", "=", "1", ";"}},
		{name: "a procedure with no parentheses", dialect: platform.Oracle, sql: "BEGIN wipe; END;\n/", want: []string{"WIPE", ";", "WIPE", "(", ")"}},
		{name: "a procedure of the block", dialect: platform.Oracle, sql: "DECLARE PROCEDURE p IS BEGIN NULL; END; BEGIN p; END;\n/", want: []string{";", ";"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)

			carried, ok := mode.Carries(lintscan.Split(test.sql, mode)[0])

			c.Assert(ok, qt.IsTrue)
			c.Assert(carried.Expressions, qt.DeepEquals, test.want)
		})
	}
}

// branchCase is a text whose statements are SELECT 1, SELECT 2 and so on, with
// the pairs of them where the first runs whenever the second does.
type branchCase struct {
	name, dialect, sql string
	runsWith           [][2]int
}

func runsWithPairs(statements []lintext.Statement) [][2]int {
	var pairs [][2]int
	for i, first := range statements {
		for j := i + 1; j < len(statements); j++ {
			pairs = append(pairs, keepIf(first.RunsWith(statements[j]), [2]int{i + 1, j + 1})...)
		}
	}
	return pairs
}

func keepIf(keep bool, pair [2]int) [][2]int {
	return map[bool][][2]int{true: {pair}}[keep]
}

// A statement stands in the branches that may leave it out: an arm of a
// condition, a loop, a block whose error a handler answers, and what follows a
// statement that may leave the text.
func TestCarries_NumbersTheBranches(t *testing.T) {
	for _, test := range []branchCase{
		{name: "one after the other", sql: "SELECT 1; SELECT 2;", runsWith: [][2]int{{1, 2}}},
		{name: "one arm", sql: "IF a THEN SELECT 1; SELECT 2; END IF; SELECT 3;", runsWith: [][2]int{{1, 2}}},
		{name: "before a condition", sql: "SELECT 1; IF a THEN SELECT 2; END IF;", runsWith: [][2]int{{1, 2}}},
		{name: "two arms", sql: "IF a THEN SELECT 1; ELSIF b THEN SELECT 2; ELSE SELECT 3; END IF;"},
		{name: "the arms of a CASE", sql: "CASE a WHEN 1 THEN SELECT 1; WHEN 2 THEN SELECT 2; ELSE SELECT 3; END CASE;"},
		{name: "after a CASE", sql: "SELECT 1; CASE WHEN a THEN SELECT 2; END CASE; SELECT 3;", runsWith: [][2]int{{1, 2}, {1, 3}}},
		{name: "a loop over rows", sql: "FOR r IN SELECT 1 LOOP SELECT 1; END LOOP; SELECT 2;"},
		{name: "a LOOP runs once", sql: "LOOP SELECT 1; EXIT; END LOOP; SELECT 2;", runsWith: [][2]int{{1, 2}}},
		{name: "after EXIT WHEN", sql: "LOOP EXIT WHEN a; SELECT 1; END LOOP; SELECT 2;"},
		{name: "after CONTINUE WHEN", sql: "LOOP CONTINUE WHEN a; SELECT 1; END LOOP; SELECT 2;"},
		{name: "after a labeled EXIT", sql: "LOOP EXIT main; SELECT 1; END LOOP; SELECT 2; SELECT 3;", runsWith: [][2]int{{1, 2}, {1, 3}, {2, 3}}},
		{name: "after RETURN", sql: "SELECT 1; IF a THEN RETURN; END IF; SELECT 2; IF b THEN RETURN; END IF; SELECT 3;",
			runsWith: [][2]int{{1, 2}, {1, 3}, {2, 3}}},
		{name: "a block an error undoes", sql: "BEGIN SELECT 1; SELECT 2; EXCEPTION WHEN others THEN SELECT 3; END; SELECT 4;",
			runsWith: [][2]int{{1, 2}}},
		{name: "a nested block", sql: "BEGIN SELECT 1; END; SELECT 2;", runsWith: [][2]int{{1, 2}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(platform.Postgres)

			carried, ok := mode.Carries(lintscan.Split("DO $$BEGIN "+test.sql+" END$$", mode)[0])

			c.Assert(ok, qt.IsTrue)
			c.Assert(runsWithPairs(statementsOf(carried.Statements)), qt.DeepEquals, test.runsWith)
		})
	}
}

// What a statement that may leave the text passes over does not surely run
// before the statement behind the carrier.
func TestCarries_SaysWhatRunsBeforeTheNextStatement(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{name: "a plain body", dialect: platform.Postgres, sql: "DO $$BEGIN SELECT 1; SELECT 2; END$$", want: []string{"SELECT 1", "SELECT 2"}},
		{name: "RETURN", dialect: platform.Postgres, sql: "DO $$BEGIN SELECT 1; IF a THEN RETURN; END IF; SELECT 2; END$$", want: []string{"SELECT 1"}},
		{name: "EXIT", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP SELECT 1; EXIT; END LOOP; SELECT 2; END$$", want: []string{"SELECT 1", "SELECT 2"}},
		{name: "EXIT WHEN", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP EXIT WHEN a; SELECT 1; END LOOP; SELECT 2; END$$", want: []string{"SELECT 2"}},
		{name: "EXIT of a nested loop", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP LOOP EXIT; END LOOP; SELECT 1; EXIT; END LOOP; END$$",
			want: []string{"SELECT 1"}},
		{name: "EXIT in a condition", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP IF a THEN EXIT; END IF; SELECT 1; END LOOP; SELECT 2; END$$",
			want: []string{"SELECT 2"}},
		{name: "a handler of NOT FOUND that holds a block", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR NOT FOUND BEGIN SELECT 1; END; SELECT 2; END//\nDELIMITER ;",
			want: []string{"SELECT 2"}},
		{name: "an EXIT handler of NOT FOUND", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR NOT FOUND SELECT 1; SELECT 2; END//\nDELIMITER ;"},
		{name: "a labeled EXIT", dialect: platform.Postgres, sql: "DO $$BEGIN LOOP EXIT main; END LOOP; SELECT 1; END$$"},
		{name: "a block an error undoes", dialect: platform.Postgres, sql: "DO $$BEGIN BEGIN SELECT 1; EXCEPTION WHEN others THEN NULL; END; SELECT 2; END$$",
			want: []string{"SELECT 2"}},
		{name: "GOTO", dialect: platform.Oracle, sql: "BEGIN DELETE FROM a; GOTO last; DELETE FROM b; <<last>> NULL; END;\n/", want: []string{"DELETE FROM a"}},
		{name: "LEAVE", dialect: platform.MariaDB, sql: "DELIMITER //\nBEGIN NOT ATOMIC SELECT 1; IF 1 THEN LEAVE main; END IF; SELECT 2; END//\nDELIMITER ;",
			want: []string{"SELECT 1"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)

			carried, ok := mode.Carries(lintscan.Split(test.sql, mode)[0])

			c.Assert(ok, qt.IsTrue)
			c.Assert(sureStatements(carried.Statements), qt.DeepEquals, test.want)
		})
	}
}

// A later statement surely follows an earlier one where nothing between them can
// end the block: a RETURN, or an error that a handler answers. PL/pgSQL undoes
// the earlier statement with the block, so there it did not run either.
func TestCarries_SaysWhichLaterStatementFollows(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               [][2]int
	}{
		{name: "a plain body", dialect: platform.Postgres, sql: "DO $$BEGIN SELECT 1; SELECT 2; END$$", want: [][2]int{{1, 2}}},
		{name: "RETURN before each", dialect: platform.Postgres,
			sql: "DO $$BEGIN IF a THEN RETURN; END IF; SELECT 1; IF b THEN RETURN; END IF; SELECT 2; END$$"},
		{name: "a handler of PL/pgSQL", dialect: platform.Postgres, sql: "DO $$BEGIN SELECT 1; SELECT 2; EXCEPTION WHEN others THEN NULL; END$$",
			want: [][2]int{{1, 2}}},
		{name: "a handler of PL/SQL", dialect: platform.Oracle, sql: "BEGIN DELETE FROM a; DELETE FROM b; EXCEPTION WHEN OTHERS THEN NULL; END;\n/"},
		{name: "an EXIT handler", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR SQLEXCEPTION SET @a = 1; SELECT 2; SELECT 3; END//\nDELIMITER ;"},
		{name: "a handler of NOT FOUND", dialect: platform.MariaDB,
			sql:  "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR NOT FOUND SET @a = 1; SELECT 2; SELECT 3; END//\nDELIMITER ;",
			want: [][2]int{{1, 2}, {1, 3}, {2, 3}}},
		{name: "an EXIT handler of NOT FOUND", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR NOT FOUND SET @a = 1; SELECT 2; SELECT 3; END//\nDELIMITER ;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)

			carried, ok := mode.Carries(lintscan.Split(test.sql, mode)[0])

			c.Assert(ok, qt.IsTrue)
			c.Assert(followingPairs(statementsOf(carried.Statements)), qt.DeepEquals, test.want)
		})
	}
}

// followingPairs are the pairs of statements where the second runs whenever the
// first does.
func followingPairs(statements []lintext.Statement) [][2]int {
	var pairs [][2]int
	for i, first := range statements {
		for j := i + 1; j < len(statements); j++ {
			pairs = append(pairs, keepIf(statements[j].RunsWith(first), [2]int{i + 1, j + 1})...)
		}
	}
	return pairs
}

// sureStatements are the ones that run in every run of the carrier.
func sureStatements(carried []lintscan.CarriedStatement) []string {
	var sure []string
	for _, stmt := range carried {
		if stmt.RunsWith(lintext.Statement{}) {
			sure = append(sure, stmt.SQL)
		}
	}
	return sure
}

func statementsOf(carried []lintscan.CarriedStatement) []lintext.Statement {
	statements := make([]lintext.Statement, 0, len(carried))
	for _, stmt := range carried {
		statements = append(statements, stmt.Statement)
	}
	return statements
}

// PL/SQL and SQL/PSM keep what ran before an error that a handler answers, so
// a statement of such a block is known to have run only where a later one of
// the block runs.
func TestCarries_NumbersTheBranchesOfHandledBlocks(t *testing.T) {
	for _, test := range []branchCase{
		{name: "PL/SQL", dialect: platform.Oracle,
			sql:      "BEGIN DELETE FROM a; DELETE FROM b; EXCEPTION WHEN OTHERS THEN DELETE FROM c; END;\n/",
			runsWith: [][2]int{{1, 2}}},
		{name: "a routine of the block", dialect: platform.Oracle,
			sql: "DECLARE PROCEDURE p IS BEGIN DELETE FROM a; END; BEGIN DELETE FROM b; END;\n/"},
		{name: "a function of the block", dialect: platform.Oracle,
			sql: "DECLARE FUNCTION f RETURN NUMBER AS BEGIN DELETE FROM a; RETURN 1; END; BEGIN DELETE FROM b; END;\n/"},
		{name: "a cursor of the block", dialect: platform.Oracle,
			sql:      "BEGIN DECLARE CURSOR c IS SELECT 1 FROM dual; BEGIN DELETE FROM a; END; DELETE FROM b; END;\n/",
			runsWith: [][2]int{{1, 2}}},
		{name: "a GOTO", dialect: platform.Oracle,
			sql:      "BEGIN DELETE FROM a; IF n = 1 THEN GOTO last; END IF; DELETE FROM b; DELETE FROM c; <<last>> DELETE FROM d; END;\n/",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {2, 3}}},
		{name: "a GOTO back", dialect: platform.Oracle,
			sql:      "BEGIN <<again>> DELETE FROM a; DELETE FROM b; IF n = 1 THEN GOTO again; END IF; END;\n/",
			runsWith: [][2]int{{1, 2}}},
		{name: "FORALL", dialect: platform.Oracle, sql: "BEGIN FORALL i IN 1..n DELETE FROM a; DELETE FROM b; END;\n/"},
		{name: "an EXIT handler", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION SELECT 1; SELECT 2; SELECT 3; END; SELECT 4; END//\nDELIMITER ;",
			// The handler, the block's two statements, and the one after it.
			runsWith: [][2]int{{2, 3}}},
		{name: "a CONTINUE handler", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR 1062 SELECT 1; SELECT 2; SELECT 3; END//\nDELIMITER ;"},
		{name: "a CONTINUE handler of a SQLSTATE", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR SQLSTATE '42S02' SELECT 1; SELECT 2; SELECT 3; END//\nDELIMITER ;"},
		{name: "a CONTINUE handler and an EXIT handler", dialect: platform.MariaDB,
			sql: "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR 1062 SELECT 1; DECLARE EXIT HANDLER FOR SQLEXCEPTION SELECT 2; SELECT 3; SELECT 4; END//\nDELIMITER ;"},
		{name: "a handler of NOT FOUND", dialect: platform.MariaDB,
			sql:      "DELIMITER //\nBEGIN NOT ATOMIC DECLARE CONTINUE HANDLER FOR NOT FOUND SELECT 1; SELECT 2; SELECT 3; END//\nDELIMITER ;",
			runsWith: [][2]int{{2, 3}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)

			carried, ok := mode.Carries(lintscan.Split(test.sql, mode)[0])

			c.Assert(ok, qt.IsTrue)
			c.Assert(runsWithPairs(statementsOf(carried.Statements)), qt.DeepEquals, test.runsWith)
		})
	}
}

// T-SQL control flow numbers its branches too. Its statements are ones of the
// file, the head of an IF and of a WHILE among them.
func TestSplit_NumbersTheBranchesOfTransactSQL(t *testing.T) {
	for _, test := range []branchCase{
		{name: "IF and ELSE", sql: "IF 1 = 1 SELECT 1 ELSE SELECT 2; SELECT 3;", runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}}},
		{name: "a block in an IF", sql: "IF 1 = 1 BEGIN SELECT 1; SELECT 2; END; SELECT 3;",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {2, 3}}},
		{name: "WHILE", sql: "WHILE 1 = 1 BEGIN SELECT 1; BREAK; SELECT 2; END; SELECT 3;",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {2, 3}, {2, 4}, {3, 4}}},
		{name: "TRY and CATCH", sql: "BEGIN TRY SELECT 1; SELECT 2; END TRY BEGIN CATCH SELECT 3; END CATCH; SELECT 4;", runsWith: [][2]int{{1, 2}}},
		{name: "RETURN", sql: "BEGIN IF 1 = 1 RETURN; SELECT 1; IF 1 = 1 RETURN; SELECT 2; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {1, 6}, {3, 4}, {3, 5}, {3, 6}, {4, 5}, {4, 6}}},
		{name: "RETURN before each of two statements", sql: "BEGIN SELECT 1; RETURN; SELECT 2; RETURN; SELECT 3; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {2, 3}, {2, 4}, {2, 5}, {3, 4}, {3, 5}, {4, 5}}},
		// The statements are SELECT 1, the head of the IF, the GOTO, SELECT 2,
		// SELECT 3, the label and SELECT 4.
		{name: "a GOTO", sql: "BEGIN SELECT 1; IF 1 = 1 GOTO last; SELECT 2; SELECT 3; last: SELECT 4; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {1, 6}, {1, 7}, {2, 3}, {2, 4}, {2, 5}, {2, 6}, {2, 7}, {4, 5}, {6, 7}}},
		{name: "a GOTO into a block", sql: "BEGIN GOTO last; IF 1 = 1 BEGIN SELECT 1; last: SELECT 2; END; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {2, 3}, {4, 5}}},
		{name: "a GOTO back", sql: "BEGIN again: SELECT 1; SELECT 2; IF 1 = 1 GOTO again; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {2, 3}, {2, 4}, {2, 5}, {3, 4}, {3, 5}, {4, 5}}},
		// The statements are the head of the WHILE, the head of the IF, the
		// BREAK, SELECT 1 and SELECT 2.
		{name: "a BREAK in an IF", sql: "BEGIN WHILE 1 = 1 BEGIN IF 1 = 1 BREAK; SELECT 1; END; SELECT 2; END",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {1, 5}, {2, 3}, {2, 4}}},
		{name: "a RETURN in a WHILE", sql: "BEGIN WHILE 1 = 1 RETURN; SELECT 1; END; SELECT 2;",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}}},
		{name: "a BREAK in a WHILE", sql: "BEGIN WHILE 1 = 1 BREAK; SELECT 1; END; SELECT 2;",
			runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {3, 4}}},
		{name: "a label nothing jumps to", sql: "BEGIN SELECT 1; last: SELECT 2; END", runsWith: [][2]int{{1, 2}, {1, 3}, {2, 3}}},
		{name: "a RETURN in another piece", sql: "BEGIN IF 1 = 1 RETURN; SELECT 1; END; SELECT 2;", runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}}},
		{name: "the text of an EXEC", sql: "EXEC('IF 1 = 1 SELECT 1; SELECT 2'); SELECT 3;", runsWith: [][2]int{{1, 2}, {1, 3}, {1, 4}, {3, 4}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(runsWithPairs(lintscan.Split(test.sql, lintscan.ForDialect(platform.SQLServer))), qt.DeepEquals, test.runsWith)
		})
	}
}

// Within places the branches of a carrier inside those of the carrier, with
// numbers no other statement of the file has.
func TestCarried_Within(t *testing.T) {
	c := qt.New(t)
	carried := lintscan.Carried{Statements: []lintscan.CarriedStatement{
		{Statement: lintext.Statement{SQL: "a"}},
		{Statement: lintext.Statement{SQL: "b", Branches: []lintext.Branch{{ID: 1}, {ID: 3, Step: 2}}}},
	}}

	placed, last := carried.Within([]lintext.Branch{{ID: 2}}, 7)

	c.Assert(last, qt.Equals, 10)
	c.Assert(placed[0].Branches, qt.DeepEquals, []lintext.Branch{{ID: 2}})
	c.Assert(placed[1].Branches, qt.DeepEquals, []lintext.Branch{{ID: 2}, {ID: 8}, {ID: 10, Step: 2}})
	c.Assert(carried.Statements[1].Branches, qt.DeepEquals, []lintext.Branch{{ID: 1}, {ID: 3, Step: 2}})
}
