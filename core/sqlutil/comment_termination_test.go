package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// A script whose block comments all close passes, and so does one in a
// dialect whose block comments do not nest, where the first */ closes a
// comment and only one the author left open runs to the end.
func TestVerifyCommentsTerminated_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{
			name:    "nested comment that closes",
			dialect: platform.ClickHouse,
			sql:     "/* a /* b */ c */\nCREATE TABLE a (id UInt64) ENGINE = Memory;",
		},
		{
			name:    "glob closed by a second closing",
			dialect: platform.Postgres,
			sql:     "/* load logs/*.csv */ */\nCREATE TABLE a (id int);",
		},
		{
			name:    "glob inside a string",
			dialect: platform.ClickHouse,
			sql:     "SELECT '/* logs/*.csv';\nCREATE TABLE a (id UInt64) ENGINE = Memory;",
		},
		{
			name:    "glob inside a typographic quote",
			dialect: platform.ClickHouse,
			sql:     "SELECT \u2018logs/*.csv\u2019;\nCREATE TABLE a (id UInt64) ENGINE = Memory;",
		},
		{
			name:    "glob in a comment where comments do not nest",
			dialect: platform.MySQL,
			sql:     "/* load logs/*.csv */\nCREATE TABLE a (id int);",
		},
		{
			name:    "empty script",
			dialect: platform.ClickHouse,
			sql:     "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.VerifyCommentsTerminated(test.sql, test.dialect), qt.IsNil)
		})
	}
}

// A script that ends inside a block comment is refused at the comment's
// opening, where the statements after it would become comment text.
func TestVerifyCommentsTerminated_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "glob in a comment before every statement",
			dialect: platform.ClickHouse,
			sql:     "/* load files logs/*.csv */\nCREATE TABLE a (id UInt64) ENGINE = Memory;\nCREATE TABLE b (id UInt64) ENGINE = Memory;",
			wantErr: `the script ends inside a block comment that begins at line 1, column 1: each /\* inside a block comment opens a comment ` +
				`that needs a \*/ of its own, so the statements after it are comment text; close it, or take the /\* out`,
		},
		{
			name:    "glob in a comment between statements",
			dialect: platform.ClickHouse,
			sql: "CREATE TABLE a (id UInt64) ENGINE = Memory;\n/* backfill from logs/*.csv */\n" +
				"CREATE TABLE b (id UInt64) ENGINE = Memory;\nCREATE TABLE c (id UInt64) ENGINE = Memory;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`,
		},
		{
			name:    "indented comment on PostgreSQL",
			dialect: platform.Postgres,
			sql:     "SELECT 1;\n  /* see logs/*.csv */ SELECT 2;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 3: .*`,
		},
		{
			name:    "comment on SQL Server",
			dialect: platform.SQLServer,
			sql:     "SELECT 1;\nGO\n/* /* */\nSELECT 2;\nGO",
			wantErr: `the script ends inside a block comment that begins at line 3, column 1: .*`,
		},
		{
			name:    "column counted in characters",
			dialect: platform.ClickHouse,
			sql:     "SELECT 'é'; /* a/* */",
			wantErr: `the script ends inside a block comment that begins at line 1, column 13: .*`,
		},
		{name: "sqlite open comment", dialect: platform.SQLite, sql: "SELECT 1;\n/* note\nSELECT 2;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`},
		{name: "mysql open comment", dialect: platform.MySQL, sql: "SELECT 1;\n/* note\nSELECT 2;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`},
		{name: "mariadb open comment", dialect: platform.MariaDB, sql: "SELECT 1;\n/* note\nSELECT 2;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`},
		{name: "oracle open comment", dialect: platform.Oracle, sql: "SELECT 1 FROM dual;\n/* note\nSELECT 2 FROM dual;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := sqlutil.VerifyCommentsTerminated(test.sql, test.dialect)
			c.Assert(err, qt.ErrorIs, sqlutil.ErrUnterminatedComment)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// The position a refusal names is the error's too, for a caller that reports
// it as a finding of its own.
func TestVerifyCommentsTerminated_FailurePathPosition(t *testing.T) {
	c := qt.New(t)
	var position *sqlutil.PositionError

	err := sqlutil.VerifyCommentsTerminated("SELECT 1;\n  /* a/* */", platform.ClickHouse)

	c.Assert(err, qt.ErrorAs, &position)
	c.Assert(position.Line, qt.Equals, 2)
	c.Assert(position.Column, qt.Equals, 3)
}

// A carriage return ends a line comment where a line feed follows it, and a
// carriage return outside a line comment is whitespace; a dialect whose line
// comments end at a carriage return reads every one alike.
func TestVerifyLineCommentEnds_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{
			name:    "line ends in a carriage return and a line feed",
			dialect: platform.ClickHouse,
			sql:     "-- create the table\r\nCREATE TABLE a (id UInt64) ENGINE = Memory;\r\n",
		},
		{
			name:    "carriage return in a block comment",
			dialect: platform.ClickHouse,
			sql:     "/* create\rthe table */ CREATE TABLE a (id UInt64) ENGINE = Memory;",
		},
		{
			name:    "carriage return between statements",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE a (id UInt64) ENGINE = Memory;\rCREATE TABLE b (id UInt64) ENGINE = Memory;\r",
		},
		{
			name:    "carriage return in a comment where it ends the comment",
			dialect: platform.Postgres,
			sql:     "-- create the table\rCREATE TABLE a (id int);\r",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.VerifyLineCommentEnds(test.sql, test.dialect), qt.IsNil)
		})
	}
}

// ClickHouse, MySQL, MariaDB and SQLite read a line comment up to the next line feed,
// so a carriage return no line feed follows makes the text after it comment
// text, and a file whose lines end in a carriage return alone runs nothing
// after its first comment.
func TestVerifyLineCommentEnds_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "dash comment on ClickHouse",
			dialect: platform.ClickHouse,
			sql:     "-- create the table\rCREATE TABLE a (id UInt64) ENGINE = Memory;\r",
			wantErr: `a line comment holds a carriage return that no line feed follows at line 1, column 20: the server reads ` +
				`the text after it as part of the comment, up to the next line feed, so the statements there do not run; ` +
				`end the line with a line feed`,
		},
		{
			name:    "double slash comment after a statement on ClickHouse",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE a (id UInt64) ENGINE = Memory;\n// then b\rCREATE TABLE b (id UInt64) ENGINE = Memory;",
			wantErr: `a line comment holds a carriage return that no line feed follows at line 2, column 10: .*`,
		},
		{
			name:    "hash comment on MySQL",
			dialect: platform.MySQL,
			sql:     "# note\rDROP TABLE a;\n",
			wantErr: `a line comment holds a carriage return that no line feed follows at line 1, column 7: .*`,
		},
		{
			name:    "dash comment on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE k (id INT); -- retired:\rDROP TABLE users;\nCREATE TABLE z (id INT);\n",
			wantErr: `a line comment holds a carriage return that no line feed follows at line 1, column 37: .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := sqlutil.VerifyLineCommentEnds(test.sql, test.dialect)
			c.Assert(err, qt.ErrorIs, sqlutil.ErrCarriageReturnInLineComment)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// VerifyCommentsEnd passes a script whose comments all end where the split
// ends them, on an engine that nests block comments and ends a line comment at
// a line feed alone, and on one that does neither.
func TestVerifyCommentsEnd_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
	}{
		{"closed comments on ClickHouse", platform.ClickHouse, "/* a /* b */ c */\n-- d\r\nSELECT 1;\n"},
		{"an inner opening on SQLite", platform.SQLite, "/* load logs/*.csv */\n-- d\r\nSELECT 1;\n"},
		{"a carriage return and an inner opening on Oracle", platform.Oracle, "/* load logs/*.csv */\n-- d\rSELECT 1;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.VerifyCommentsEnd(test.sql, test.dialect), qt.IsNil)
		})
	}
}

// VerifyCommentsEnd refuses a script that ends inside a block comment, and one
// whose line comment holds a carriage return no line feed follows, with the
// error each of the two checks gives; an open block comment is named first.
func TestVerifyCommentsEnd_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
		wantIs             error
		wantErr            string
	}{
		{"an open block comment", platform.ClickHouse, "SELECT 1;\n/* load logs/*.csv */\nSELECT 2;\n",
			sqlutil.ErrUnterminatedComment, `the script ends inside a block comment that begins at line 2, column 1: .*`},
		{"a carriage return in a line comment", platform.ClickHouse, "SELECT 1;\n-- d\rSELECT 2;\n",
			sqlutil.ErrCarriageReturnInLineComment, `a line comment holds a carriage return that no line feed follows at line 2, column 5: .*`},
		{"both", platform.ClickHouse, "-- d\rSELECT 1;\n/* load logs/*.csv */\nSELECT 2;\n",
			sqlutil.ErrUnterminatedComment, `the script ends inside a block comment that begins at line 3, column 1: .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := sqlutil.VerifyCommentsEnd(test.sql, test.dialect)
			c.Assert(err, qt.ErrorIs, test.wantIs)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
