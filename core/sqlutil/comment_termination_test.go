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
			name:    "glob in a comment where comments do not nest",
			dialect: platform.MySQL,
			sql:     "/* load logs/*.csv */\nCREATE TABLE a (id int);",
		},
		{
			name:    "open comment where comments do not nest",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE a (id int);\n/* note",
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

// A script that ends inside a block comment, in a dialect whose block comments
// nest, is refused with the line and column where the open comment begins:
// split anyway, every statement after that point is comment text.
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
