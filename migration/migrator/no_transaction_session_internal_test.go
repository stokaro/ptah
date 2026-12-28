package migrator

// White-box testing required: the session-prefix classifier is a recovery
// safety boundary whose replay/reject decisions are not observable separately
// through the exported migration API.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/filetx"
)

func TestNoTransactionResumeAction(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      noTransactionPrefixAction
	}{
		{name: "empty", statement: "-- comment only", want: noTransactionPrefixDurable},
		{name: "durable create", statement: "CREATE TABLE users (id BIGINT)", want: noTransactionPrefixDurable},
		{name: "durable insert", statement: "INSERT INTO users VALUES (1)", want: noTransactionPrefixDurable},
		{name: "replay set", statement: "SET search_path = app, public", want: noTransactionPrefixReplay},
		{name: "replay reset", statement: "RESET ROLE", want: noTransactionPrefixReplay},
		{name: "replay pragma", statement: "PRAGMA foreign_keys = ON", want: noTransactionPrefixReplay},
		{name: "reject temporary table", statement: "CREATE TEMP TABLE work (id BIGINT)", want: noTransactionPrefixReject},
		{name: "reject temporary view", statement: "CREATE TEMPORARY VIEW work AS SELECT 1", want: noTransactionPrefixReject},
		{name: "reject select side effect", statement: "SELECT set_config('search_path', 'app', false)", want: noTransactionPrefixReject},
		{name: "reject procedural body", statement: "DO $$ BEGIN NULL; END $$", want: noTransactionPrefixReject},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := noTransactionResumeAction(test.statement, grammarForDialect("postgres"))
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestNoTransactionResumeAction_EnginesWithoutATransaction reads the statements
// only ClickHouse or Oracle has, or reads its own way. Every file runs outside
// a transaction there, so a statement read wrongly here refuses the retry of an
// ordinary migration, replays a change that committed, or leaves out a setting
// that the rest of the file needs.
func TestNoTransactionResumeAction_EnginesWithoutATransaction(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		statement string
		want      noTransactionPrefixAction
	}{
		{name: "clickhouse create", dialect: "clickhouse", statement: "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id", want: noTransactionPrefixDurable},
		{name: "clickhouse rename", dialect: "clickhouse", statement: "RENAME TABLE a TO b", want: noTransactionPrefixDurable},
		{name: "clickhouse exchange", dialect: "clickhouse", statement: "EXCHANGE TABLES a AND b", want: noTransactionPrefixDurable},
		{name: "clickhouse optimize", dialect: "clickhouse", statement: "OPTIMIZE TABLE t FINAL", want: noTransactionPrefixDurable},
		{name: "clickhouse system", dialect: "clickhouse", statement: "SYSTEM RELOAD DICTIONARIES", want: noTransactionPrefixDurable},
		{name: "clickhouse detach", dialect: "clickhouse", statement: "DETACH TABLE t PERMANENTLY", want: noTransactionPrefixDurable},
		{name: "clickhouse attach", dialect: "clickhouse", statement: "ATTACH TABLE t", want: noTransactionPrefixDurable},
		{name: "clickhouse select", dialect: "clickhouse", statement: "SELECT 1", want: noTransactionPrefixDurable},
		{name: "clickhouse set", dialect: "clickhouse", statement: "SET mutations_sync = 2", want: noTransactionPrefixReplay},
		{name: "clickhouse use", dialect: "clickhouse", statement: "USE sales", want: noTransactionPrefixReplay},
		{name: "clickhouse temporary table", dialect: "clickhouse", statement: "CREATE TEMPORARY TABLE t (id UInt64)", want: noTransactionPrefixReject},
		{name: "sqlite attach is session state", dialect: "sqlite", statement: "ATTACH DATABASE 'a.db' AS a", want: noTransactionPrefixReplay},
		{name: "oracle alter table", dialect: "oracle", statement: "ALTER TABLE t ADD (c NUMBER)", want: noTransactionPrefixDurable},
		{name: "oracle alter session", dialect: "oracle", statement: "ALTER SESSION SET CURRENT_SCHEMA = app", want: noTransactionPrefixReplay},
		{name: "oracle set role", dialect: "oracle", statement: "SET ROLE app_admin", want: noTransactionPrefixReplay},
		{name: "oracle rename", dialect: "oracle", statement: "RENAME a TO b", want: noTransactionPrefixDurable},
		{name: "oracle purge", dialect: "oracle", statement: "PURGE TABLE a", want: noTransactionPrefixDurable},
		{name: "oracle global temporary table", dialect: "oracle", statement: "CREATE GLOBAL TEMPORARY TABLE t (id NUMBER)", want: noTransactionPrefixDurable},
		{name: "oracle private temporary table", dialect: "oracle", statement: "CREATE PRIVATE TEMPORARY TABLE ora$ptt_t (id NUMBER)", want: noTransactionPrefixReject},
		{name: "oracle block", dialect: "oracle", statement: "BEGIN INSERT INTO t VALUES (1); END;", want: noTransactionPrefixDurable},
		{name: "oracle block with a declaration", dialect: "oracle", statement: "DECLARE n NUMBER := 1; BEGIN INSERT INTO t VALUES (n); END;", want: noTransactionPrefixDurable},
		{name: "oracle block that sets the session", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY'''; END;", want: noTransactionPrefixReject},
		{name: "oracle block that sets a context", dialect: "oracle", statement: "BEGIN DBMS_SESSION.SET_ROLE('app'); END;", want: noTransactionPrefixReject},
		{name: "oracle block that runs unread SQL", dialect: "oracle", statement: "DECLARE s VARCHAR2(99); BEGIN EXECUTE IMMEDIATE s; END;", want: noTransactionPrefixReject},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(noTransactionResumeAction(test.statement, grammarForDialect(test.dialect)), qt.Equals, test.want)
		})
	}
}

// A resumed body that runs its own transactions replays the session state of
// its committed prefix by the transactions the statements ran in. Inside one,
// the body's BEGIN and COMMIT and the state that ended with the transaction
// are durable, and a plain SET outlived it. A statement no transaction holds
// keeps the no-transaction rule, under which a MySQL LOCK TABLES is session
// state to replay.
func TestOwnTransactionResumeAction(t *testing.T) {
	statements := []string{
		"SET search_path = app", "BEGIN", "LOCK TABLE a IN ACCESS EXCLUSIVE MODE", "SET LOCAL lock_timeout = '1s'",
		"SET application_name = 'owntx'", "COMMIT", "CREATE TABLE b (id int)",
	}
	blocks, err := filetx.ReadUnwrapped(statements)
	qt.New(t).Assert(err, qt.IsNil)
	oneQuery := ownTransactionRun{blocks: blocks, statements: statements, transactions: blocks.AsOneQuery(len(statements)), oneQuery: true}
	perStatement := ownTransactionRun{blocks: blocks, statements: statements, transactions: blocks}
	// A second file: control the unwrapped reading accepts, and statements
	// whose text sets no session state, inside committed transactions.
	more := []string{
		"DO $$ BEGIN CREATE TABLE c (id int); END $$", "SELECT setval('s', 10)", "COMMIT", "BEGIN", "BEGIN",
		"SAVEPOINT s", "ROLLBACK TO SAVEPOINT s", "WITH v AS (SELECT 1) INSERT INTO c SELECT * FROM v", "CALL p()",
		"DO $$ BEGIN PERFORM set_config('search_path', 'x', false); END $$", "SELECT pg_advisory_lock(1)", "COMMIT",
	}
	moreBlocks, err := filetx.ReadUnwrapped(more)
	qt.New(t).Assert(err, qt.IsNil)
	moreOneQuery := ownTransactionRun{blocks: moreBlocks, statements: more, transactions: moreBlocks.AsOneQuery(len(more)), oneQuery: true}
	morePerStatement := ownTransactionRun{blocks: moreBlocks, statements: more, transactions: moreBlocks}
	tests := []struct {
		name      string
		run       ownTransactionRun
		index     int
		statement string
		dialect   string
		want      noTransactionPrefixAction
	}{
		{name: "a setting before BEGIN in its transaction", run: oneQuery, index: 0, statement: statements[0], dialect: "postgres", want: noTransactionPrefixReplay},
		{name: "the file's BEGIN", run: oneQuery, index: 1, statement: statements[1], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a lock inside a transaction", run: oneQuery, index: 2, statement: statements[2], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "SET LOCAL inside a transaction", run: oneQuery, index: 3, statement: statements[3], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a plain SET inside a transaction", run: oneQuery, index: 4, statement: statements[4], dialect: "postgres", want: noTransactionPrefixReplay},
		{name: "the file's COMMIT", run: oneQuery, index: 5, statement: statements[5], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a lock inside a block run per statement", run: perStatement, index: 2, statement: statements[2], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a setting outside the blocks run per statement", run: perStatement, index: 0, statement: statements[0], dialect: "postgres", want: noTransactionPrefixReplay},
		{
			name: "a MySQL lock no transaction holds", run: ownTransactionRun{}, index: 0, statement: "LOCK TABLES a WRITE",
			dialect: "mysql", want: noTransactionPrefixReplay,
		},
		{name: "a DO in a committed transaction", run: moreOneQuery, index: 0, statement: more[0], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a SELECT in a committed transaction", run: moreOneQuery, index: 1, statement: more[1], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a COMMIT outside a block", run: moreOneQuery, index: 2, statement: more[2], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a COMMIT outside a block run per statement", run: morePerStatement, index: 2, statement: more[2], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a BEGIN inside a block", run: moreOneQuery, index: 4, statement: more[4], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a savepoint", run: moreOneQuery, index: 5, statement: more[5], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a rollback to a savepoint", run: moreOneQuery, index: 6, statement: more[6], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a WITH in a committed transaction", run: moreOneQuery, index: 7, statement: more[7], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a CALL in a committed transaction", run: moreOneQuery, index: 8, statement: more[8], dialect: "postgres", want: noTransactionPrefixDurable},
		{name: "a DO that sets a session setting", run: moreOneQuery, index: 9, statement: more[9], dialect: "postgres", want: noTransactionPrefixReject},
		{name: "a session advisory lock", run: moreOneQuery, index: 10, statement: more[10], dialect: "postgres", want: noTransactionPrefixReject},
		{name: "a DO no transaction holds", run: morePerStatement, index: 0, statement: more[0], dialect: "postgres", want: noTransactionPrefixReject},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(ownTransactionResumeAction(test.index, test.statement, grammarForDialect(test.dialect), test.run), qt.Equals, test.want)
		})
	}
}

func TestNoTransactionResumeAction_RejectsSQLServerTemporaryTable(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "local bare", statement: "CREATE TABLE #work (id BIGINT)"},
		{name: "global bare", statement: "CREATE TABLE ##work (id BIGINT)"},
		{name: "local bracketed", statement: "CREATE TABLE [#work] (id BIGINT)"},
		{name: "global bracketed", statement: "CREATE TABLE [##work] (id BIGINT)"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := noTransactionResumeAction(test.statement, grammarForDialect("sqlserver"))
			c.Assert(got, qt.Equals, noTransactionPrefixReject)
		})
	}
}

// A T-SQL block, IF or WHILE is one statement of the body, and its first word
// says nothing about the statements it runs: it is durable when each of them
// is, and refused when one of them set state a replay would have to restore,
// since a replay would run the others a second time.
func TestNoTransactionResumeAction_ReadsWhatATransactSQLStatementRuns(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      noTransactionPrefixAction
	}{
		{name: "a block of inserts", statement: "BEGIN\n  INSERT INTO dbo.t VALUES (1);\n  INSERT INTO dbo.t VALUES (2);\nEND", want: noTransactionPrefixDurable},
		{name: "a TRY block and its CATCH block", statement: "BEGIN TRY INSERT INTO dbo.t VALUES (1); END TRY BEGIN CATCH UPDATE dbo.t SET id = 0; END CATCH", want: noTransactionPrefixDurable},
		{name: "an IF that creates a table", statement: "IF OBJECT_ID(N'dbo.t') IS NULL CREATE TABLE dbo.t (id int)", want: noTransactionPrefixDurable},
		{name: "a WHILE that deletes", statement: "WHILE 1 = 0 DELETE FROM dbo.t WHERE id = 1", want: noTransactionPrefixDurable},
		{name: "a block that declares a variable", statement: "BEGIN DECLARE @n int = 1; SET @n = 2; INSERT INTO dbo.t VALUES (@n); END", want: noTransactionPrefixDurable},
		{name: "statements with no semicolon between them", statement: "CREATE TABLE dbo.a (id int) INSERT INTO dbo.a VALUES (1)", want: noTransactionPrefixDurable},
		{name: "a block that sets a session option", statement: "BEGIN SET NOCOUNT ON; INSERT INTO dbo.t VALUES (1); END", want: noTransactionPrefixReject},
		{name: "an IF that sets a session option", statement: "IF 1 = 1 SET XACT_ABORT ON", want: noTransactionPrefixReject},
		{name: "a session option after a statement", statement: "CREATE TABLE dbo.a (id int) SET NOCOUNT ON", want: noTransactionPrefixReject},
		{name: "a block that fills a temporary table", statement: "BEGIN INSERT INTO #work VALUES (1); END", want: noTransactionPrefixReject},
		{name: "a block that runs a procedure", statement: "BEGIN EXEC dbo.p; END", want: noTransactionPrefixReject},
		{name: "a session option alone", statement: "SET NOCOUNT ON", want: noTransactionPrefixReplay},
		{name: "a procedure body", statement: "CREATE PROCEDURE dbo.p AS BEGIN SET NOCOUNT ON; SELECT 1; END", want: noTransactionPrefixDurable},
		{name: "an unclosed block", statement: "BEGIN INSERT INTO dbo.t VALUES (1);", want: noTransactionPrefixReject},
		{name: "a variable declared on its own", statement: "DECLARE @m nvarchar(10) = N'a'", want: noTransactionPrefixDurable},
		{name: "a variable set on its own", statement: "SET @m = N'b'", want: noTransactionPrefixDurable},
		{name: "a PRINT in a CATCH block", statement: "BEGIN TRY INSERT INTO dbo.t VALUES (1); END TRY BEGIN CATCH PRINT ERROR_MESSAGE(); END CATCH", want: noTransactionPrefixDurable},
		{name: "an EXEC of a literal that inserts", statement: "EXEC(N'INSERT INTO dbo.t VALUES (1)')", want: noTransactionPrefixDurable},
		{name: "sp_executesql with no EXEC of a literal that sets a session option", statement: "sp_executesql N'SET NOCOUNT ON'", want: noTransactionPrefixReject},
		{name: "an EXEC of a literal that sets a session option", statement: "EXEC sp_executesql N'SET NOCOUNT ON'", want: noTransactionPrefixReject},
		{name: "an EXEC of a variable", statement: "EXEC(@sql)", want: noTransactionPrefixReject},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(noTransactionResumeAction(test.statement, grammarForDialect("sqlserver")), qt.Equals, test.want)
		})
	}
}

// A repair resumes after a statement that failed when the operator found its
// work done, so the words that keep an automatic resume from a CALL do not
// apply. A statement that says it sets session state is refused all the same.
func TestFinishedByHandResumeAction(t *testing.T) {
	tests := []struct {
		dialect   string
		statement string
		want      noTransactionPrefixAction
	}{
		{dialect: "postgres", statement: "CALL load_rows(1)", want: noTransactionPrefixDurable},
		{dialect: "postgres", statement: "DO $$ BEGIN CALL load_rows(1); COMMIT; END $$", want: noTransactionPrefixDurable},
		{dialect: "postgres", statement: "SELECT set_config('search_path', 'app', false)", want: noTransactionPrefixReject},
		{dialect: "postgres", statement: "CREATE TEMP TABLE work (id int)", want: noTransactionPrefixReject},
		{dialect: "postgres", statement: "SET search_path = app", want: noTransactionPrefixReplay},
		{dialect: "postgres", statement: "INSERT INTO led VALUES (1)", want: noTransactionPrefixDurable},
		{dialect: "mysql", statement: "CALL load_rows(1)", want: noTransactionPrefixDurable},
		{dialect: "sqlserver", statement: "EXEC load_rows 1", want: noTransactionPrefixDurable},
		{dialect: "sqlserver", statement: "BEGIN EXEC load_rows 1; UPDATE led SET v = 1; END", want: noTransactionPrefixDurable},
		{dialect: "sqlserver", statement: "BEGIN EXEC load_rows 1; SET LANGUAGE us_english; END", want: noTransactionPrefixReject},
		{dialect: "sqlserver", statement: "BEGIN SELECT 1 AS v INTO #work; EXEC load_rows 1; END", want: noTransactionPrefixReject},
		{
			dialect:   "oracle",
			statement: "BEGIN UPDATE led SET v = 1; EXECUTE IMMEDIATE text_of(1); END;",
			want:      noTransactionPrefixDurable,
		},
		{
			dialect:   "oracle",
			statement: "BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_COMP = ' || mode_of(1); END;",
			want:      noTransactionPrefixReject,
		},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(finishedByHandResumeAction(test.statement, grammarForDialect(test.dialect)), qt.Equals, test.want)
		})
	}
}

func TestUnrestorableSessionRead(t *testing.T) {
	for _, test := range []struct {
		name, first, next string
		want              int
	}{
		{"remember generated key", "SET @pid=LAST_INSERT_ID()", "INSERT INTO children SELECT @pid", 0},
		{"read committed key", "INSERT INTO parent VALUES (NULL)", "INSERT INTO children SELECT LAST_INSERT_ID()", 1},
		{"status from old session", "UPDATE t SET v=1", "INSERT INTO audit SELECT ROW_COUNT()", 1},
		{"result size", "INSERT INTO t VALUES (1)", "INSERT INTO audit SELECT FOUND_ROWS()", 1},
		{"computed variable", "SET @pid = RAND()", "INSERT INTO children SELECT @pid", 0},
		{"insert writes a variable", "INSERT INTO parent(id) VALUES (@pid := 42)", "INSERT INTO child VALUES (@pid)", 0},
		{"quoted variable", "UPDATE t SET id=(@`parent.key`:=42)", "INSERT INTO child VALUES (@`parent.key`)", 0},
		{"variable comparison", "UPDATE t SET active=(@pid=42)", "INSERT INTO log VALUES (1)", -1},
		{"select into variable", "SELECT id INTO @pid FROM parent", "INSERT INTO child VALUES (@pid)", 0},
		{"system read in insert", "INSERT INTO flags SELECT @@SESSION.sql_mode", "INSERT INTO log VALUES (1)", -1},
		{"assignment in literal", "INSERT INTO notes VALUES ('@pid := 42')", "INSERT INTO log VALUES (1)", -1},
		{"literal variable", "SET @pid=7", "INSERT INTO children SELECT @pid", -1},
		{"system variable", "SET @m=@@SESSION.sql_mode", "SET SESSION sql_mode=@m", -1},
		{"sql mode", "SET SESSION sql_mode='STRICT_ALL_TABLES'", "INSERT INTO audit VALUES ('LAST_INSERT_ID()')", -1},
		{"names", "SET NAMES utf8mb4", "UPDATE users SET name='x'", -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			for _, dialect := range []string{"mysql", "mariadb"} {
				c.Assert(unrestorableSessionRead([]string{test.first, test.next}, 1, dialect), qt.Equals, test.want, qt.Commentf("%s", dialect))
			}
		})
	}
}

func TestSessionResumeRefusesOverwrittenUserVariable(t *testing.T) {
	c := qt.New(t)
	statements := []string{
		"SET @pid=1",
		"INSERT INTO parent(id) VALUES (@pid := 42)",
		"INSERT INTO child(parent_id) VALUES (@pid)",
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		c.Assert(unrestorableSessionRead(statements, 2, dialect), qt.Equals, 1, qt.Commentf("%s", dialect))
	}
}
