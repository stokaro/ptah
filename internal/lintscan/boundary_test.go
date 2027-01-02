package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/lintscan"
)

// boundaryTexts are texts that some dialect reads as a comment, a string, a
// name or a routine body and another does not, so each may hold what follows
// it or leave it a statement of its own. A lexical fact that reaches only one
// of the two splitters makes them disagree about one of these.
var boundaryTexts = []string{
	"SELECT 1",
	"SELECT 5--1",
	"SELECT 1 -- it's",
	"SELECT 1 --it's",
	"SELECT 1 # it's",
	"SELECT 1 #> 2",
	"SELECT 1 // it's",
	"SELECT 1 /* it's */",
	"SELECT 1 /* a /* b */",
	"SELECT 1 /* a /* b */ + 1 */",
	"SELECT 1 /*+ it's */",
	"CREATE TABLE a ([it's] INT)",
	"CREATE TABLE a ([x--y] INT)",
	"CREATE TABLE a ([x/*y] INT)",
	"CREATE TABLE a ([x;y] INT)",
	"CREATE TABLE a ([x]];y] INT)",
	"SELECT a[1]",
	"SELECT 'a;b'",
	"SELECT 'it''s;'",
	`SELECT 'C:\'`,
	`SELECT 'a\';b'`,
	`SELECT E'a\';b'`,
	`SELECT 1E'a\';b'`,
	`SELECT b'a\';b'`,
	"SELECT 'a'\n'b;c'",
	`SELECT U&'a\0062;' UESCAPE '!'`,
	"SELECT N'a;b'",
	`SELECT "a;b"`,
	`SELECT "a""b;c"`,
	`SELECT "a\";b"`,
	"SELECT `a;b`",
	"SELECT `a``b;c`",
	"SELECT `a\\`;b`",
	"SELECT \u2018a;b\u2019",
	"SELECT 1 AS \u201ca;b\u201d",
	"SELECT q'[it's;]'",
	"SELECT nq'{it's;}'",
	"SELECT $$a;b$$",
	"SELECT $a$b;c$a$",
	"SELECT $1abc$x;y$1abc$",
	"SELECT 1$a$b;c$a$",
	"SELECT $1$b$c;d$b$",
	"SELECT 1 AS a$b$",
	"SELECT 1 AS $ab$",
	"SELECT 1abc",
	"SELECT 1 AS x\u20ac$a$",
	"SELECT 1 AS a#b",
	"SELECT * FROM #t",
	"SELECT * FROM ##t",
	"SELECT @a, @@b, :c, ?",
	"SELECT\f1",
	"SELECT\v1",
	"SELECT\u00a01",
	"SELECT\u200b1",
	"SELECT 1\n/",
	"SELECT 1 /\n2",
	"SELECT 1\nGO",
	"\\restrict k",
	"\\unrestrict k;",
	"CREATE FUNCTION f(begin int, finish int) RETURNS boolean LANGUAGE sql AS $$ SELECT true; $$",
	"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; SELECT 2; END",
	"CREATE FUNCTION f(begin int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; END",
	"CREATE FUNCTION f AS (begin, finish) -> finish - begin",
	"CREATE TRIGGER t AFTER UPDATE OF begin ON b FOR EACH ROW EXECUTE FUNCTION tf()",
	"CREATE TRIGGER t AFTER UPDATE OF begin ON b BEGIN SELECT 1; END",
	"CREATE TRIGGER begin AFTER UPDATE OF a, begin ON begin WHEN NEW.begin > (SELECT begin FROM x) BEGIN SELECT begin FROM b; END",
	"CREATE TEMP TRIGGER t AFTER INSERT ON b BEGIN SELECT 1; SELECT CASE WHEN true THEN 1 END; END",
	"CREATE TRIGGER t AFTER INSERT ON b BEGIN SELECT end FROM b; UPDATE b SET begin = 1, end = 2; END",
	"CREATE TRIGGER t AFTER INSERT ON b BEGIN INSERT INTO l VALUES (NEW.end); INSERT INTO l VALUES (NEW.begin); END",
	"CREATE TRIGGER t BEFORE INSERT ON b FOR EACH ROW BEGIN SET NEW.a = 1; SET NEW.b = 2; END",
	"CREATE TRIGGER t BEFORE INSERT ON b FOR EACH ROW IF NEW.a > 1 THEN SET NEW.a = 1; END IF",
	"CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END",
	"CREATE PROCEDURE p AS BEGIN SELECT 1; SELECT 2; END",
	"CREATE FUNCTION f RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int'",
	"CREATE FUNCTION f(x NUMBER) RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return \"it's;\"; }}",
	"CREATE FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ return 'a;'; $$",
	"BEGIN; SELECT 1; END",
	"BEGIN SELECT 1; END",
	"DO $$ BEGIN PERFORM 1; END $$",
	"BEGIN WORK; SELECT 1; COMMIT",
	"BEGIN NOT ATOMIC SELECT 1; SELECT 2; END",
	"BEGIN NOT ATOMIC DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN SELECT 1; END; IF 1 THEN SELECT 2; END IF; END",
	"IF 1 THEN SELECT 1; ELSE SELECT 2; END IF",
	"CASE 1 WHEN 1 THEN SELECT CASE WHEN 1 THEN 2 END; END CASE",
	"LOOP SELECT 1; END LOOP",
	"WHILE 1 DO SELECT 1; END WHILE",
	"REPEAT SELECT 1; UNTIL 1 END REPEAT",
	"FOR i IN 1..2 DO SELECT i; END FOR",
	"<<main>> BEGIN SELECT 1; END main",
	"<<main>>\nDECLARE n NUMBER; BEGIN SELECT 1; END",
	"CREATE RULE r AS ON INSERT TO a DO ALSO (INSERT INTO b VALUES (1); DELETE FROM c)",
	"CREATE OR REPLACE RULE r AS ON INSERT TO a WHERE (NEW.a > 1) DO INSTEAD (DELETE FROM b; DELETE FROM c)",
	"DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END//\nDELIMITER ;\nSELECT 2",
}

// boundaryEnds are what stands between a boundary text and the statement
// after it.
var boundaryEnds = []string{
	"; DROP TABLE users;",
	";\nDROP TABLE users;\n",
	"\n;\nDROP TABLE users;\n",
	"\r;\rDROP TABLE users;\n",
	"; -- note\rDROP TABLE users;\nSELECT 9;",
	"; -- note\r\nDROP\fTABLE users;",
	"\n/\nDROP TABLE users;",
	"\nDROP TABLE users;",
}

// statementCode is a statement of the migrator's splitter without the comments
// and the white space around its code, which that splitter sends and a lint
// statement leaves out. It is empty for a statement of comments alone.
func statementCode(sql, dialect string) string {
	lexr := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	start, end := len(sql), 0
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
			continue
		}
		start, end = min(start, token.Start), token.End
	}
	return sql[min(start, end):end]
}

// migratedStatements are the statements the migrator sends for sql, as
// statementCode gives each.
func migratedStatements(sql, dialect string) []string {
	var texts []string
	for _, statement := range sqlutil.SplitStatementsWithCommentsForDialect(sql, dialect) {
		if code := statementCode(statement, dialect); code != "" {
			texts = append(texts, code)
		}
	}
	return texts
}

// lintedStatements are the statements lint judges in sql. A text that ends
// inside an open string or name runs to the end of the file in both splitters,
// and core/sqlutil trims the white space there.
func lintedStatements(sql, dialect string) []string {
	var texts []string
	for _, statement := range lintscan.Split(sql, lintscan.ForDialect(dialect)) {
		texts = append(texts, strings.TrimSpace(statement.SQL))
	}
	return texts
}

// semicolonDialects are the dialects whose statements a semicolon or a line of
// its own ends. T-SQL needs neither between two statements, so the migrator
// sends a batch that lint reads statement by statement;
// TestSplit_TransactSQLBatches pins that reading.
func semicolonDialects() []descriptor.Dialect {
	var dialects []descriptor.Dialect
	for _, dialect := range builtindialects.Descriptors() {
		if dialect.Scripts.Bodies != descriptor.BodiesTransactSQL {
			dialects = append(dialects, dialect)
		}
	}
	return dialects
}

// TestSplit_AgreesWithTheMigrator splits every boundary text with every end
// after it, in each dialect, as the migrator's splitter does. Lint and the
// destructive gate judge the statements of the first splitter, and `ptah
// migrations up` sends those of the second, so a text the two cut differently
// can hide a statement that runs.
func TestSplit_AgreesWithTheMigrator(t *testing.T) {
	for _, dialect := range semicolonDialects() {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			for _, text := range boundaryTexts {
				for _, end := range boundaryEnds {
					sql := text + end
					c.Check(lintedStatements(sql, dialect.Name), qt.DeepEquals, migratedStatements(sql, dialect.Name),
						qt.Commentf("%q", sql))
				}
			}
		})
	}
}

// TestSplit_SeesAStatementTheMigratorRuns pins the texts a scanner with rules
// of its own read past, with the statements the server runs.
func TestSplit_SeesAStatementTheMigratorRuns(t *testing.T) {
	drop := "DROP TABLE users"
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{"MySQL reads two dashes without white space as an operator", platform.MySQL, "SELECT 5--1; DROP TABLE users;",
			[]string{"SELECT 5--1", drop}},
		{"so does MariaDB", platform.MariaDB, "SELECT 5--1; DROP TABLE users;", []string{"SELECT 5--1", drop}},
		{"an apostrophe in a bracketed SQLite name", platform.SQLite, "CREATE TABLE a ([it's] INT); DROP TABLE users;",
			[]string{"CREATE TABLE a ([it's] INT)", drop}},
		{"two dashes in a bracketed SQLite name", platform.SQLite, "CREATE TABLE a ([x--y] INT); DROP TABLE users;",
			[]string{"CREATE TABLE a ([x--y] INT)", drop}},
		{"a PostgreSQL line comment a carriage return ends", platform.Postgres, "-- note\rDROP TABLE users;", []string{drop}},
		{"a line comment a carriage return ends, with no dialect", "", "-- note\rDROP TABLE users;", []string{drop}},
		{"a form feed on PostgreSQL", platform.Postgres, "DROP\fTABLE users;", []string{"DROP\fTABLE users"}},
		{"a dump restriction line", platform.Postgres, "\\restrict k\nDROP TABLE users;", []string{drop}},
		{"a terminator line", platform.Oracle, "SELECT 1 FROM dual\n/\nDROP TABLE users;", []string{"SELECT 1 FROM dual", drop}},
		{"code in a call spec", platform.Oracle,
			"CREATE FUNCTION f(x NUMBER) RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return \"it's\"; }};\nDROP TABLE users;",
			[]string{"CREATE FUNCTION f(x NUMBER) RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return \"it's\"; }};", drop}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintedStatements(test.sql, test.dialect), qt.DeepEquals, test.want)
		})
	}
}

// TestSplit_ReadsNoStatementInAComment is the control: text the server reads
// as a comment is no statement.
func TestSplit_ReadsNoStatementInAComment(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a nested comment on PostgreSQL", platform.Postgres, "SELECT 1; /* a /* b */ DROP TABLE users; */"},
		{"a nested comment on CockroachDB", platform.CockroachDB, "SELECT 1; /* a /* b */ DROP TABLE users; */"},
		{"a nested comment on YugabyteDB", platform.YugabyteDB, "SELECT 1; /* a /* b */ DROP TABLE users; */"},
		{"a carriage return in a MySQL comment", platform.MySQL, "SELECT 1; -- note\rDROP TABLE users;\n"},
		{"a carriage return in a SQLite comment", platform.SQLite, "SELECT 1; -- note\rDROP TABLE users;\n"},
		{"two dashes and white space on MySQL", platform.MySQL, "SELECT 1; -- DROP TABLE users;\n"},
		{"two dashes at once on SQLite", platform.SQLite, "SELECT 1; --DROP TABLE users;\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintedStatements(test.sql, test.dialect), qt.DeepEquals, []string{"SELECT 1"})
		})
	}
}

// executableForms is what a rule reads of a statement with an executable
// comment in it.
type executableForms struct {
	SQL, Runs string
	Words     string
}

// TestSplit_ExecutableComment reads the text of an executable comment as code
// wherever in a statement the comment opens and closes: the server runs `DROP
// TABLE users` for `/*!50000 DROP */ TABLE users`.
func TestSplit_ExecutableComment(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []executableForms
	}{
		{"around a statement", "/*!50000 DROP TABLE users */;",
			[]executableForms{{SQL: "DROP TABLE users", Words: "DROP TABLE USERS"}}},
		{"closed inside a statement", "/*!50000 DROP */ TABLE users;",
			[]executableForms{{SQL: "/*!50000 DROP */ TABLE users", Runs: "DROP   TABLE users", Words: "DROP TABLE USERS"}}},
		{"MariaDB's marker closed inside a statement", "/*M! DROP */ TABLE users;",
			[]executableForms{{SQL: "/*M! DROP */ TABLE users", Runs: "DROP   TABLE users", Words: "DROP TABLE USERS"}}},
		{"before a clause", "/*!50000 ALTER TABLE users */ DROP COLUMN email;",
			[]executableForms{{
				SQL: "/*!50000 ALTER TABLE users */ DROP COLUMN email", Runs: "ALTER TABLE users   DROP COLUMN email",
				Words: "ALTER TABLE USERS DROP COLUMN EMAIL",
			}}},
		{"at the end of a statement", "DROP /*!50000 TABLE users */;",
			[]executableForms{{SQL: "DROP /*!50000 TABLE users */", Runs: "DROP   TABLE users", Words: "DROP TABLE USERS"}}},
		{"with a comment in it", "/*!50000 ALTER TABLE /* a */ users */ DROP COLUMN email;",
			[]executableForms{{
				SQL:   "/*!50000 ALTER TABLE /* a */ users */ DROP COLUMN email",
				Runs:  "ALTER TABLE /* a */ users   DROP COLUMN email",
				Words: "ALTER TABLE USERS DROP COLUMN EMAIL",
			}}},
		{"a quote left open in it", "/*!50000 SELECT ' */; DROP TABLE users;",
			[]executableForms{{SQL: "SELECT ' ", Words: "SELECT ' "}, {SQL: "DROP TABLE users", Words: "DROP TABLE USERS"}}},
		{"several around a trigger", "/*!50003 CREATE*/ /*!50017 DEFINER=`r`@`l`*/ /*!50003 TRIGGER t BEFORE INSERT ON b FOR EACH ROW BEGIN SET NEW.a = 1; SET NEW.b = 2; END */; DROP TABLE users;",
			[]executableForms{
				{
					SQL:   "/*!50003 CREATE*/ /*!50017 DEFINER=`r`@`l`*/ /*!50003 TRIGGER t BEFORE INSERT ON b FOR EACH ROW BEGIN SET NEW.a = 1; SET NEW.b = 2; END */",
					Runs:  "CREATE    DEFINER=`r`@`l`    TRIGGER t BEFORE INSERT ON b FOR EACH ROW BEGIN SET NEW.a = 1; SET NEW.b = 2; END",
					Words: "CREATE DEFINER = `r` @ `l` TRIGGER T BEFORE INSERT ON B FOR EACH ROW BEGIN SET NEW . A = 1 ; SET NEW . B = 2 ; END",
				},
				{SQL: "DROP TABLE users", Words: "DROP TABLE USERS"},
			}},
		{"a body that opens in one and ends outside", "/*!50003 CREATE PROCEDURE p() BEGIN */ SELECT 1; DROP TABLE users;",
			[]executableForms{
				{SQL: "/*!50003 CREATE PROCEDURE p() BEGIN */ SELECT 1", Runs: "CREATE PROCEDURE p() BEGIN   SELECT 1", Words: "CREATE PROCEDURE P ( ) BEGIN SELECT 1"},
				{SQL: "DROP TABLE users", Words: "DROP TABLE USERS"},
			}},
	} {
		for _, dialect := range []string{platform.MySQL, platform.MariaDB, ""} {
			t.Run(test.name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)
				var got []executableForms
				for _, statement := range lintscan.Split(test.sql, lintscan.ForDialect(dialect)) {
					got = append(got, executableForms{SQL: statement.SQL, Runs: statement.Runs, Words: strings.Join(statement.Words, " ")})
				}
				c.Assert(got, qt.DeepEquals, test.want)
			})
		}
	}
}
