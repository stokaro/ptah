package sensitivesql_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbanswer"
	"ptah.run/internal/sensitivesql"
)

// A marked statement is shown up to its first value and after its last one. PW
// stands for the secret.
func TestMarks_Statement(t *testing.T) {
	tests := []struct {
		dialect, sql, want string
	}{
		{dialect: "postgres", sql: `ALTER ROLE "api_user" WITH PASSWORD 'PW' VALID UNTIL 'infinity'`, want: `ALTER ROLE "api_user" WITH PASSWORD ***`},
		{dialect: "postgres", sql: "ALTER ROLE app PASSWORD $$PW$$", want: "ALTER ROLE app PASSWORD ***"},
		{dialect: "postgres", sql: "ALTER ROLE app -- before: PW\n  PASSWORD 'other'", want: "ALTER ROLE app ***"},
		{dialect: "postgres", sql: "CREATE USER MAPPING FOR app SERVER s OPTIONS (user 'bob', password 'PW')", want: "CREATE USER MAPPING FOR app SERVER s OPTIONS (user 'bob', password ***)"},
		{dialect: "mysql", sql: "CREATE USER 'bob'@'%' IDENTIFIED BY 'PW'", want: "CREATE USER 'bob'@'%' IDENTIFIED BY ***"},
		{dialect: "mysql", sql: `CREATE USER IF NOT EXISTS 'bob' IDENTIFIED WITH caching_sha2_password BY "PW" REQUIRE SSL`, want: "CREATE USER IF NOT EXISTS 'bob' IDENTIFIED WITH caching_sha2_password BY *** REQUIRE SSL"},
		{dialect: "mariadb", sql: "SET PASSWORD FOR 'bob'@'h' = PASSWORD('PW')", want: "SET PASSWORD FOR 'bob'@'h' = PASSWORD(***)"},
		{dialect: "oracle", sql: `ALTER USER bob IDENTIFIED BY "PW" REPLACE "old PW"`, want: "ALTER USER bob IDENTIFIED BY ***"},
		{dialect: "sqlserver", sql: "CREATE LOGIN [bob] WITH PASSWORD = 'PW', CHECK_POLICY = OFF", want: "CREATE LOGIN [bob] WITH PASSWORD = ***, CHECK_POLICY = OFF"},
		{dialect: "sqlite", sql: `INSERT INTO "vault" (name, pin) VALUES ('PW', 1234)`, want: `INSERT INTO "vault" (name, pin) VALUES (***)`},
		{dialect: "clickhouse", sql: "CREATE USER bob IDENTIFIED WITH plaintext_password BY 'PW'", want: "CREATE USER bob IDENTIFIED WITH plaintext_password BY ***"},
		{dialect: "spanner", sql: `INSERT INTO v (id, s) VALUES (1, "PW")`, want: "INSERT INTO v (id, s) VALUES (***)"},
		{dialect: "ydb", sql: "CREATE USER bob PASSWORD 'PW'", want: "CREATE USER bob PASSWORD ***"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.want, func(t *testing.T) {
			for _, secret := range []string{"Hunter2Sup3r", "s3cr%et/p@ss word", "s3cr#et;pw", "x"} {
				c := qt.New(t)
				sql := strings.ReplaceAll(test.sql, "PW", secret)
				marks := sensitivesql.Of("SELECT 1;\n-- atlas:sensitive\n"+sql+";\nSELECT 2;\n", test.dialect)
				c.Assert(marks.Statement(sql), qt.Equals, test.want)
				c.Assert(marks.Statement(sql+";"), qt.Equals, test.want+";")
				c.Assert(marks.Text("failed\nSQL: "+sql+"\n"), qt.Equals, "failed\nSQL: "+test.want+"\n")
				c.Assert(marks.Statement("SELECT 1"), qt.Equals, "SELECT 1")
			}
		})
	}
}

// A ClickHouse statement with the credentials of an integration needs no
// directive, and a statement beside it is shown as it is.
func TestMarks_StatementWithTheCredentialsOfAnIntegration(t *testing.T) {
	c := qt.New(t)
	const view = "CREATE VIEW v AS SELECT id FROM s3('http://h/x', 'K', 'S3cretKey', 'CSV')"
	const shown = "CREATE VIEW v AS SELECT id FROM s3('http://h/x', 'K', '[HIDDEN]', 'CSV')"
	const other = "INSERT INTO t VALUES ('S3cret')"
	body := "-- the bucket\n" + view + ";\n" + other + ";\n"

	marks := sensitivesql.Of(body, "clickhouse")

	c.Assert(marks.Statement(view), qt.Equals, shown)
	c.Assert(marks.Statement(other), qt.Equals, other)
	c.Assert(marks.Text("failed\nSQL: "+view+"\n"), qt.Equals, "failed\nSQL: "+shown+"\n")
	c.Assert(marks.Text("S3 refused the key S3cretKey"), qt.Equals, "S3 refused the key ***")
	c.Assert(sensitivesql.Of(body, "postgres").None(), qt.IsTrue)
	c.Assert(sensitivesql.Of(other, "clickhouse").None(), qt.IsTrue)
}

// A password that a template wrote with a quote of its own ends its literal early,
// and the literal its last quote opens runs to the end of the file.
// A statement with the values of a named collection needs no directive either.
// ClickHouse quotes it in a syntax error from the token it stopped at and cuts
// it after some characters, so the piece it shows can be a part of a value.
func TestMarks_StatementWithTheValuesOfANamedCollection(t *testing.T) {
	c := qt.New(t)
	secret := "S3cret-" + strings.Repeat("x", 200)
	statement := "ALTER NAMED COLLECTION c SET pw = '" + secret + "', b = 'other'"

	marks := sensitivesql.Of(statement+";\n", "clickhouse")

	c.Assert(marks.Statement(statement), qt.Equals, "ALTER NAMED COLLECTION c SET pw = '[HIDDEN]', b = '[HIDDEN]'")
	c.Assert(marks.Text("failed at position 30 (pw): pw = '"+secret[:40]+"... Expected one of: Dot"), qt.Equals,
		"failed at position 30 (pw): pw = ***... Expected one of: Dot")
}

// A literal that never ends is hidden to the end of the text.
func TestMarks_StatementOfABrokenLiteral(t *testing.T) {
	c := qt.New(t)
	const sql = "ALTER ROLE app PASSWORD 's3cr'et p@ss' VALID UNTIL 'infinity'"
	marks := sensitivesql.Of("-- atlas:sensitive\n"+sql, "postgres")
	c.Assert(marks.Statement(sql), qt.Equals, "ALTER ROLE app PASSWORD ***")
	c.Assert(marks.Text(`syntax error at or near "et"`), qt.Equals, `syntax error at or near "***"`)
}

func TestMarks_StatementOracleName(t *testing.T) {
	c := qt.New(t)
	marks := sensitivesql.Of("-- atlas:sensitive\nALTER USER bob IDENTIFIED BY S3cret_pw REPLACE old_pw;", "oracle")
	c.Assert(marks.Statement("ALTER USER bob IDENTIFIED BY S3cret_pw REPLACE old_pw"), qt.Equals, "ALTER USER bob IDENTIFIED BY ***")
}

func TestMarks_StatementNumber(t *testing.T) {
	c := qt.New(t)
	const sql = "CREATE LOGIN bob WITH PASSWORD = 0x0200AB HASHED"
	c.Assert(sensitivesql.Of("-- atlas:sensitive\n"+sql, "sqlserver").Statement(sql), qt.Equals, "CREATE LOGIN bob WITH PASSWORD = *** HASHED")
}

// The author marked the statement, so the secret is hidden also where it is no
// string: a name in double quotes, a bare word, or one the grammar splits.
func TestMarks_StatementWhoseSecretIsNoString(t *testing.T) {
	tests := []struct{ dialect, sql, want string }{
		{dialect: "postgres", sql: `ALTER ROLE nosuch PASSWORD "PW"`, want: "ALTER ROLE nosuch PASSWORD ***"},
		{dialect: "postgres", sql: `CREATE USER app WITH LOGIN PASSWORD "PW" VALID UNTIL 'infinity'`, want: "CREATE USER app WITH LOGIN PASSWORD ***"},
		{dialect: "postgres", sql: "ALTER ROLE nosuch PASSWORD PW", want: "ALTER ROLE nosuch PASSWORD ***"},
		{dialect: "postgres", sql: "ALTER ROLE nosuch CONNECTION LIMIT 5 PASSWORD PW", want: "ALTER ROLE nosuch CONNECTION LIMIT ***"},
		{dialect: "postgres", sql: "ALTER ROLE nosuch /* a */ PASSWORD /* b */ PW LOGIN", want: "ALTER ROLE nosuch ***"},
		{dialect: "cockroachdb", sql: "ALTER USER app WITH PASSWORD PW LOGIN", want: "ALTER USER app WITH PASSWORD ***"},
		{dialect: "mysql", sql: "ALTER USER 'bob'@'%' IDENTIFIED BY PW", want: "ALTER USER 'bob'@'%' IDENTIFIED BY ***"},
		{dialect: "mysql", sql: "SET PASSWORD FOR 'bob'@'%' = PASSWORD(PW)", want: "SET PASSWORD FOR 'bob'@'%' = PASSWORD(***"},
		{dialect: "sqlserver", sql: `ALTER LOGIN bob WITH PASSWORD = "PW"`, want: "ALTER LOGIN bob WITH PASSWORD = ***"},
		{dialect: "sqlserver", sql: "EXEC sp_addlogin 'bob', PW", want: "EXEC sp_addlogin ***"},
		{dialect: "postgres", sql: `INSERT INTO vault (word, n) VALUES (1, "PW")`, want: "INSERT INTO vault (word, n) VALUES (***)"},
		{dialect: "postgres", sql: "SELECT set_config('app.word', PW, false)", want: "SELECT set_config(***)"},
		{dialect: "postgres", sql: "UPDATE vault SET word = PW, note = 'x' WHERE n = 1", want: "UPDATE vault SET word = ***"},
		{dialect: "postgres", sql: "UPDATE vault SET word = PW WHERE n = 1", want: "UPDATE ***"},
		{dialect: "postgres", sql: "CREATE OR REPLACE VIEW v AS SELECT PW", want: "CREATE OR REPLACE VIEW ***"},
		{dialect: "postgres", sql: "SET /* PW */ app.word TO PW", want: "SET ***"},
		{dialect: "mysql", sql: "CREATE USER 'bob'@'%' IDENTIFIED WITH mysql_native_password BY PW COMMENT 'main'", want: "CREATE USER 'bob'@'%' IDENTIFIED WITH mysql_native_password BY ***"},
		{dialect: "mysql", sql: "ALTER USER 'bob'@'%' IDENTIFIED WITH mysql_native_password AS PW ATTRIBUTE '{}'", want: "ALTER USER 'bob'@'%' IDENTIFIED WITH mysql_native_password AS ***"},
		{dialect: "mariadb", sql: "CREATE USER bob IDENTIFIED VIA ed25519 USING PW REQUIRE SUBJECT 's'", want: "CREATE USER bob IDENTIFIED VIA ed25519 USING ***"},
		{dialect: "clickhouse", sql: "CREATE USER bob IDENTIFIED WITH plaintext_password BY PW HOST LIKE '%.x'", want: "CREATE USER bob IDENTIFIED WITH plaintext_password BY ***"},
		{dialect: "postgres", sql: "CREATE SERVER s FOREIGN DATA WRAPPER f OPTIONS (host 'h', password PW)", want: "CREATE SERVER s FOREIGN DATA WRAPPER f OPTIONS (host ***"},
		{dialect: "postgres", sql: `ALTER USER MAPPING FOR app SERVER s OPTIONS (SET user 'bob', SET auth_token "PW")`, want: "ALTER USER MAPPING FOR app SERVER s OPTIONS (SET user 'bob', SET auth_token ***)"},
		{dialect: "mysql", sql: "CREATE SERVER s FOREIGN DATA WRAPPER mysql OPTIONS (PASSWORD PW, HOST 'h')", want: "CREATE SERVER s FOREIGN DATA WRAPPER mysql OPTIONS (PASSWORD ***"},
		{dialect: "sqlserver", sql: "CREATE CREDENTIAL c WITH IDENTITY = 'bob', SECRET = PW", want: "CREATE CREDENTIAL c WITH IDENTITY = ***"},
		{dialect: "sqlserver", sql: "CREATE CREDENTIAL c WITH SECRET = PW, IDENTITY = 'bob'", want: "CREATE CREDENTIAL c WITH SECRET = ***"},
		{dialect: "sqlserver", sql: "OPEN SYMMETRIC KEY k DECRYPTION BY PASSWORD = PW", want: "OPEN SYMMETRIC KEY k DECRYPTION BY PASSWORD = ***"},
		{dialect: "mysql", sql: "CHANGE REPLICATION SOURCE TO SOURCE_USER = 'bob', SOURCE_PASSWORD = PW", want: "CHANGE REPLICATION SOURCE TO SOURCE_USER = ***"},
		{dialect: "clickhouse", sql: "CREATE NAMED COLLECTION c AS secret_access_key = PW, url = 'https://h/'", want: "CREATE NAMED COLLECTION c AS secret_access_key = ***"},
		{dialect: "postgres", sql: "UPDATE vault SET password = PW WHERE n = 1", want: "UPDATE vault SET password = ***"},
		{dialect: "postgres", sql: "PW", want: "PW"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.sql, func(t *testing.T) {
			for _, secret := range []string{"Hunter2Sup3r", "s3cret_Word", "pw1"} {
				c := qt.New(t)
				sql := strings.ReplaceAll(test.sql, "PW", secret)
				want := strings.ReplaceAll(test.want, "PW", secret)
				marks := sensitivesql.Of("SELECT 1;\n-- atlas:sensitive\n"+sql+";\n", test.dialect)
				c.Assert(marks.Statement(sql), qt.Equals, want)
				c.Assert(marks.Text("failed: "+sql), qt.Equals, "failed: "+want)
			}
		})
	}
}

// PostgreSQL folds a bare name to lower case and Oracle to upper case, and
// quotes it that way.
func TestMarks_TextOfAFoldedName(t *testing.T) {
	c := qt.New(t)
	marks := sensitivesql.Of("-- atlas:sensitive\nALTER ROLE app PASSWORD Hunter2Sup3r;", "postgres")
	c.Assert(marks.Text(`syntax error at or near "Hunter2Sup3r"`), qt.Equals, `syntax error at or near "***"`)
	c.Assert(marks.Text(`column "hunter2sup3r" does not exist`), qt.Equals, `column "***" does not exist`)
	c.Assert(marks.Text("ORA-00904: HUNTER2SUP3R: invalid identifier"), qt.Equals, "ORA-00904: ***: invalid identifier")
	c.Assert(marks.Text(`role "app" does not exist`), qt.Equals, `role "app" does not exist`)
}

// What a statement refers to rather than holds is shown, and so is a statement
// that nothing marks.
func TestMarks_KeepsAStatementWithoutAValue(t *testing.T) {
	tests := []struct{ name, body, statement string }{
		{name: "a reference to a password", body: "-- atlas:sensitive\nALTER ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP;", statement: "ALTER ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP"},
		{name: "no directive", body: "-- sensitive\nALTER ROLE app PASSWORD 'other';", statement: "ALTER ROLE app PASSWORD 'other'"},
		{name: "another directive", body: "-- atlas:sensitively\nALTER ROLE app PASSWORD 'other';", statement: "ALTER ROLE app PASSWORD 'other'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			marks := sensitivesql.Of(test.body, "postgres")
			c.Assert(marks.None(), qt.IsTrue)
			c.Assert(marks.Statement(test.statement), qt.Equals, test.statement)
			c.Assert(marks.Text("at or near \"other\""), qt.Equals, "at or near \"other\"")
		})
	}
}

// A server quotes a value whole, cut short, or as the token it stopped at. What
// is left says why the statement failed.
func TestMarks_TextOfAServer(t *testing.T) {
	const body = "-- atlas:sensitive\nALTER USER 'bob'@'%' IDENTIFIED BI 's3cr%et/p@ss word''s end';\n"
	tests := []struct{ name, text, want string }{
		{
			name: "MySQL, whole", text: "Error 1064 (42000): You have an error in your SQL syntax; check the manual for the right syntax to use near 'BI 's3cr%et/p@ss word''s end'' at line 1",
			want: "Error 1064 (42000): You have an error in your SQL syntax; check the manual for the right syntax to use near 'BI '***'' at line 1",
		},
		{
			name: "MySQL, cut", text: "the right syntax to use near 'BI 's3cr%et/p@s' at line 1",
			want: "the right syntax to use near 'BI ***' at line 1",
		},
		{name: "PostgreSQL", text: `ERROR: syntax error at or near "'s3cr%et/p@ss word''s end'" (SQLSTATE 42601)`, want: `ERROR: syntax error at or near "'***'" (SQLSTATE 42601)`},
		{name: "a value without its quotes", text: `invalid input syntax for type integer: "s3cr%et/p@ss word's end"`, want: `invalid input syntax for type integer: "***"`},
		{name: "a token of a broken value", text: `syntax error at or near "et"`, want: `syntax error at or near "***"`},
		{name: "nothing of it", text: `role "app" does not exist (SQLSTATE 42704)`, want: `role "app" does not exist (SQLSTATE 42704)`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sensitivesql.Of(body, "mysql").Text(test.text), qt.Equals, test.want)
		})
	}
}

// A short value goes where the server quotes it and stays a letter elsewhere.
func TestMarks_TextOfAShortValue(t *testing.T) {
	c := qt.New(t)
	marks := sensitivesql.Of("-- atlas:sensitive\nALTER ROLE app PASSWORD 'x1';", "postgres")
	c.Assert(marks.Text(`max1 failed: "x1" is too short, 'x1'`), qt.Equals, `max1 failed: "***" is too short, '***'`)
}

// The message is rewritten at every level, so a reader that looks for the
// server's own words below Ptah's finds them without the value, and the errors
// themselves are still found by value and by type.
func TestMarks_Error(t *testing.T) {
	c := qt.New(t)
	marks := sensitivesql.Of("-- atlas:sensitive\nALTER ROLE app PASSWORD 'Hunter2Sup3r';", "postgres")
	server := &serverError{text: `syntax error at or near "'Hunter2Sup3r'"`}
	failure := fmt.Errorf("SQL execution failed: %w\nSQL: ALTER ROLE app PASSWORD 'Hunter2Sup3r'", server)

	hidden := marks.Error(failure)

	c.Assert(hidden, qt.ErrorMatches, "SQL execution failed: syntax error at or near \"'\\*\\*\\*'\"\nSQL: ALTER ROLE app PASSWORD \\*\\*\\*")
	c.Assert(dbanswer.Of(hidden).Error(), qt.Equals, `syntax error at or near "'***'"`)
	c.Assert(hidden, qt.ErrorIs, server)
	var found *serverError
	c.Assert(hidden, qt.ErrorAs, &found)
	c.Assert(found, qt.Equals, server)
	other := errors.New("connection refused")
	c.Assert(marks.Error(other), qt.Equals, other)
	c.Assert(marks.Error(nil), qt.IsNil)
}

// The error holds no statement and no value of the marks, so a dump that prints
// its fields shows none of them. The error it hides stays in it for errors.As,
// and a dump still prints one that the driver returned by value.
func TestMarks_ErrorHoldsNoValue(t *testing.T) {
	c := qt.New(t)
	marks := sensitivesql.Of("-- atlas:sensitive\nALTER ROLE app PASSWORD 'Hunter2Sup3r';", "postgres")

	hidden := marks.Error(fmt.Errorf("SQL: ALTER ROLE app PASSWORD 'Hunter2Sup3r'"))

	c.Assert(fmt.Sprintf("%#v", hidden), qt.Contains, "ALTER ROLE app PASSWORD ***")
	c.Assert(fmt.Sprintf("%#v", hidden), qt.Not(qt.Contains), "Hunter2")
}

type serverError struct{ text string }

func (e *serverError) Error() string { return e.text }
