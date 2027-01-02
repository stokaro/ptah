package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

func TestSplitStatementsWithoutComments(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		expected []string
	}{
		{
			name: "single statement",
			sql:  "CREATE TABLE users (id SERIAL PRIMARY KEY);",
			expected: []string{
				"CREATE TABLE users (id SERIAL PRIMARY KEY)",
			},
		},
		{
			name: "multiple statements",
			sql:  "CREATE TABLE users (id SERIAL PRIMARY KEY); CREATE INDEX idx_users_id ON users(id);",
			expected: []string{
				"CREATE TABLE users (id SERIAL PRIMARY KEY)",
				"CREATE INDEX idx_users_id ON users(id)",
			},
		},
		{
			name: "statements with comments",
			sql:  "-- Create users table\nCREATE TABLE users (id SERIAL PRIMARY KEY);\n-- Create index\nCREATE INDEX idx_users_id ON users(id);",
			expected: []string{
				"CREATE TABLE users (id SERIAL PRIMARY KEY)",
				"CREATE INDEX idx_users_id ON users(id)",
			},
		},
		{
			name:     "empty SQL",
			sql:      "",
			expected: make([]string, 0),
		},
		{
			name:     "only comments",
			sql:      "-- This is a comment\n/* Another comment */",
			expected: make([]string, 0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result := sqlutil.SplitStatementsWithoutComments(tt.sql)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

// TestSplitStatementsWithoutComments_AtlasDelimiterBeforeCommentStripping
// pins the order the composition works in: the `-- atlas:delimiter` directive
// lives in a comment, so normalizing client delimiters must happen before
// comments are stripped or the directive is destroyed with the comment that
// carries it.
func TestSplitStatementsWithoutComments_AtlasDelimiterBeforeCommentStripping(t *testing.T) {
	c := qt.New(t)

	sql := `-- atlas:delimiter -- end
CREATE PROCEDURE dorepeat(p1 INT)
BEGIN
    SET @x = 0;
    REPEAT SET @x = @x + 1; UNTIL @x > p1 END REPEAT;
END;
-- end
CALL dorepeat(1000);`

	result := sqlutil.SplitStatementsWithoutComments(sql)

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE PROCEDURE dorepeat(p1 INT)
BEGIN
    SET @x = 0;
    REPEAT SET @x = @x + 1; UNTIL @x > p1 END REPEAT;
END`,
		"CALL dorepeat(1000)",
	})
}

func TestSplitStatementsWithoutCommentsForDialect_BlankDialectFallsBack(t *testing.T) {
	c := qt.New(t)

	// A blank dialect falls back to the dialect-blind split, matching
	// SplitStatementsWithoutComments exactly.
	sql := "CREATE TABLE users (id SERIAL PRIMARY KEY); CREATE INDEX idx ON users(id);"
	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(sql, ""), qt.DeepEquals, sqlutil.SplitStatementsWithoutComments(sql))
	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(sql, "  "), qt.DeepEquals, sqlutil.SplitStatementsWithoutComments(sql))
}

// TestSplitStatementsWithoutCommentsForDialect_StripsCommentsPerStatement pins the dialect
// path's shape: statements are split first, then each is stripped and dropped
// when only comments remain.
func TestSplitStatementsWithoutCommentsForDialect_StripsCommentsPerStatement(t *testing.T) {
	c := qt.New(t)

	sql := "-- create users\nCREATE TABLE users (id INT);\n-- trailing comment only\n"

	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(sql, platform.MySQL), qt.DeepEquals, []string{
		"CREATE TABLE users (id INT)",
	})
}

// TestSplitStatementsWithoutCommentsForDialect_MySQLBackslashEscape pins the reason the
// dialect-aware entry point exists: a semicolon inside a backslash-escaped
// string literal must not leak out into a separately-executed statement on the
// engines that process C-style escapes.
func TestSplitStatementsWithoutCommentsForDialect_MySQLBackslashEscape(t *testing.T) {
	c := qt.New(t)

	sql := `INSERT INTO t (v) VALUES ('a\';b'); INSERT INTO t (v) VALUES ('c');`

	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(sql, platform.MySQL), qt.DeepEquals, []string{
		`INSERT INTO t (v) VALUES ('a\';b')`,
		`INSERT INTO t (v) VALUES ('c')`,
	})
}
