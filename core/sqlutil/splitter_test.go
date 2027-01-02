package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

func TestSplitStatementsWithComments_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "single statement",
			input:    "CREATE TABLE users (id INT PRIMARY KEY)",
			expected: []string{"CREATE TABLE users (id INT PRIMARY KEY)"},
		},
		{
			name:  "multiple simple statements",
			input: "CREATE TABLE users (id INT); CREATE TABLE posts (id INT);",
			expected: []string{
				"CREATE TABLE users (id INT)",
				"CREATE TABLE posts (id INT)",
			},
		},
		{
			name: "statements with whitespace",
			input: `
				CREATE TABLE users (id INT PRIMARY KEY);
				
				CREATE TABLE posts (id INT, user_id INT);
			`,
			expected: []string{
				"CREATE TABLE users (id INT PRIMARY KEY)",
				"CREATE TABLE posts (id INT, user_id INT)",
			},
		},
		{
			name:  "statements with line comments",
			input: "-- Create users table\nCREATE TABLE users (id INT); -- Create posts table\nCREATE TABLE posts (id INT);",
			expected: []string{
				"-- Create users table\nCREATE TABLE users (id INT)",
				"-- Create posts table\nCREATE TABLE posts (id INT)",
			},
		},
		{
			name:  "statements with block comments",
			input: "/* Users table */ CREATE TABLE users (id INT); /* Posts table */ CREATE TABLE posts (id INT);",
			expected: []string{
				"/* Users table */ CREATE TABLE users (id INT)",
				"/* Posts table */ CREATE TABLE posts (id INT)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_StringLiterals(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "semicolon in single quoted string",
			input:    "INSERT INTO users (name) VALUES ('John; Doe')",
			expected: []string{"INSERT INTO users (name) VALUES ('John; Doe')"},
		},
		{
			name:     "semicolon in double quoted string",
			input:    `INSERT INTO users (name) VALUES ("John; Doe")`,
			expected: []string{`INSERT INTO users (name) VALUES ("John; Doe")`},
		},
		{
			name:  "multiple statements with semicolons in strings",
			input: "INSERT INTO users (name) VALUES ('John; Doe'); INSERT INTO users (name) VALUES ('Jane; Smith');",
			expected: []string{
				"INSERT INTO users (name) VALUES ('John; Doe')",
				"INSERT INTO users (name) VALUES ('Jane; Smith')",
			},
		},
		{
			// The dialect-less splitter is PostgreSQL-safe: a backslash is an
			// ordinary character (standard_conforming_strings), so a quote is
			// escaped by doubling it. A doubled quote keeps the embedded
			// semicolon inside the single statement. The backslash-escaped form
			// is covered per-dialect in TestSplitStatementsWithCommentsForDialect_StringEscaping.
			name:     "standard doubled-quote escape keeps semicolon in one statement",
			input:    `INSERT INTO users (name) VALUES ('John''s; data')`,
			expected: []string{`INSERT INTO users (name) VALUES ('John''s; data')`},
		},
		{
			name:  "complex example with strings and comments",
			input: "-- POSTGRES TABLE: products --\nCREATE TABLE products (\n  id SERIAL PRIMARY KEY NOT NULL,\n  name VARCHAR(255) NOT NULL DEFAULT 'default; value',\n  description TEXT\n);\n\n-- POSTGRES TABLE: users --\nCREATE TABLE users (\n  id SERIAL PRIMARY KEY NOT NULL,\n  email VARCHAR(255) UNIQUE NOT NULL,\n  bio TEXT DEFAULT 'No bio; available'\n);",
			expected: []string{
				"-- POSTGRES TABLE: products --\nCREATE TABLE products (\n  id SERIAL PRIMARY KEY NOT NULL,\n  name VARCHAR(255) NOT NULL DEFAULT 'default; value',\n  description TEXT\n)",
				"-- POSTGRES TABLE: users --\nCREATE TABLE users (\n  id SERIAL PRIMARY KEY NOT NULL,\n  email VARCHAR(255) UNIQUE NOT NULL,\n  bio TEXT DEFAULT 'No bio; available'\n)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

// TestSplitStatementsWithComments_StringLiteralInjection guards against a semicolon
// inside a string literal leaking out and being mis-split into an extra
// statement. The dialect-less splitter is standard-conforming (PostgreSQL-safe:
// backslash is literal, quotes are escaped by doubling).
func TestSplitStatementsWithComments_StringLiteralInjection(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			// Attack shape: a backslash-then-quote followed by a doubled quote
			// makes '\''; ... --' a single standard-conforming literal, so the
			// embedded "DROP TABLE regions;" must NOT become its own statement.
			name:     "postgres backslash-quote injection stays one statement",
			input:    `UPDATE "regions" SET "name" = '\''; DROP TABLE regions; --' WHERE "code" = 'US';`,
			expected: []string{`UPDATE "regions" SET "name" = '\''; DROP TABLE regions; --' WHERE "code" = 'US'`},
		},
		{
			name:     "multiple semicolons inside one literal",
			input:    `SELECT 'a; b; c; d' AS x; SELECT 1;`,
			expected: []string{`SELECT 'a; b; c; d' AS x`, "SELECT 1"},
		},
		{
			name:     "standard doubled-quote literal then a real terminator",
			input:    `INSERT INTO t (n) VALUES ('O''Brien'); SELECT 1;`,
			expected: []string{`INSERT INTO t (n) VALUES ('O''Brien')`, "SELECT 1"},
		},
		{
			name:     "plain multi-statement script is unaffected",
			input:    "CREATE TABLE a (id INT); CREATE TABLE b (id INT);",
			expected: []string{"CREATE TABLE a (id INT)", "CREATE TABLE b (id INT)"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_StringEscaping verifies that string-literal
// escaping is applied per dialect: PostgreSQL treats a backslash literally
// (standard_conforming_strings) while MySQL processes C-style backslash
// escapes. The same bytes therefore split differently, which is correct.
func TestSplitStatementsWithCommentsForDialect_StringEscaping(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		input    string
		expected []string
	}{
		{
			name:     "postgres backslash-quote injection stays one statement",
			dialect:  "postgres",
			input:    `UPDATE "regions" SET "name" = '\''; DROP TABLE regions; --' WHERE "code" = 'US';`,
			expected: []string{`UPDATE "regions" SET "name" = '\''; DROP TABLE regions; --' WHERE "code" = 'US'`},
		},
		{
			name:     "postgres doubled-quote literal then terminator",
			dialect:  "postgres",
			input:    `INSERT INTO t (n) VALUES ('O''Brien'); SELECT 1;`,
			expected: []string{`INSERT INTO t (n) VALUES ('O''Brien')`, "SELECT 1"},
		},
		{
			name:     "postgres escape string keeps semicolon inside literal",
			dialect:  "postgres",
			input:    `SELECT E'it\'s; safe'; SELECT 2;`,
			expected: []string{`SELECT E'it\'s; safe'`, "SELECT 2"},
		},
		{
			// MySQL encoding of the same attack value \'; DROP ... -- is a
			// doubled backslash then a doubled quote; the embedded semicolons
			// stay inside the single literal.
			name:     "mysql escaped injection stays one statement",
			dialect:  "mysql",
			input:    `UPDATE t SET n = '\\''; DROP TABLE regions; --' WHERE id = 1;`,
			expected: []string{`UPDATE t SET n = '\\''; DROP TABLE regions; --' WHERE id = 1`},
		},
		{
			// A hand-written MySQL '\'' is the literal for a single quote, so
			// the following semicolon is a genuine terminator: it splits sanely
			// rather than swallowing the rest of the script.
			name:     "mysql backslash-escaped quote splits sanely",
			dialect:  "mysql",
			input:    `SELECT '\''; SELECT 2;`,
			expected: []string{`SELECT '\''`, "SELECT 2"},
		},
		{
			name:     "mysql plain multi-statement script is unaffected",
			dialect:  "mysql",
			input:    "CREATE TABLE a (id INT); CREATE TABLE b (id INT);",
			expected: []string{"CREATE TABLE a (id INT)", "CREATE TABLE b (id INT)"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithCommentsForDialect(tt.input, tt.dialect)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestStripCommentsForDialect_MySQLPreservesSemanticSyntax(t *testing.T) {
	t.Run("dash dash without whitespace is arithmetic", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("SELECT -1--1", "mysql")
		c.Assert(got, qt.Equals, "SELECT -1--1")
	})

	t.Run("executable comment", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("SELECT 0 /*! + 1 */", "mysql")
		c.Assert(got, qt.Equals, "SELECT 0 /*! + 1 */")
	})

	t.Run("MariaDB executable comment", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("SELECT 0 /*M! + 1 */", "mariadb")
		c.Assert(got, qt.Equals, "SELECT 0 /*M! + 1 */")
	})

	t.Run("MySQL removes MariaDB executable comment", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("/*M! SELECT 0 */ SELECT 1", "mysql")
		c.Assert(got, qt.Equals, " SELECT 1")
	})

	t.Run("MariaDB removes ignored MySQL 50700 comment", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("/*!50700 SELECT 0 */ SELECT 1", "mariadb")
		c.Assert(got, qt.Equals, " SELECT 1")
	})

	t.Run("optimizer hint remains non-executable comment syntax", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("SELECT /*+ MAX_EXECUTION_TIME(10) */ 1", "mysql")
		c.Assert(got, qt.Equals, "SELECT  1")
	})

	t.Run("ordinary comments are removed", func(t *testing.T) {
		c := qt.New(t)
		got := sqlutil.StripCommentsForDialect("SELECT 1 -- comment\n", "mysql")
		c.Assert(got, qt.Equals, "SELECT 1 \n")
	})
}

func TestSplitStatementsWithComments_PostgreSQLDollarQuoted(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:  "simple dollar quoted function",
			input: "CREATE FUNCTION test() RETURNS TEXT AS $$ BEGIN RETURN 'hello'; END; $$ LANGUAGE plpgsql;",
			expected: []string{
				"CREATE FUNCTION test() RETURNS TEXT AS $$ BEGIN RETURN 'hello'; END; $$ LANGUAGE plpgsql",
			},
		},
		{
			name:  "dollar quoted with tag",
			input: "CREATE FUNCTION test() RETURNS TEXT AS $func$ BEGIN RETURN 'hello'; END; $func$ LANGUAGE plpgsql;",
			expected: []string{
				"CREATE FUNCTION test() RETURNS TEXT AS $func$ BEGIN RETURN 'hello'; END; $func$ LANGUAGE plpgsql",
			},
		},
		{
			name:  "function with semicolon in body",
			input: "CREATE OR REPLACE FUNCTION get_current_tenant_id() RETURNS TEXT AS $$ BEGIN RETURN current_setting('app.current_tenant_id', true); END; $$ LANGUAGE plpgsql STABLE;",
			expected: []string{
				"CREATE OR REPLACE FUNCTION get_current_tenant_id() RETURNS TEXT AS $$ BEGIN RETURN current_setting('app.current_tenant_id', true); END; $$ LANGUAGE plpgsql STABLE",
			},
		},
		{
			name:  "multiple statements with dollar quoted",
			input: "CREATE TABLE users (id INT); CREATE FUNCTION test() AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql;",
			expected: []string{
				"CREATE TABLE users (id INT)",
				"CREATE FUNCTION test() AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_MySQLCompoundTrigger(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name: "trigger compound body",
			input: `DROP TRIGGER IF EXISTS set_updated_at;
CREATE TRIGGER set_updated_at BEFORE UPDATE ON users FOR EACH ROW BEGIN
  SET NEW.updated_at = NOW();
  SET NEW.name = TRIM(NEW.name);
END;
CREATE VIEW active_users AS SELECT id FROM users;`,
			expected: []string{
				"DROP TRIGGER IF EXISTS set_updated_at",
				`CREATE TRIGGER set_updated_at BEFORE UPDATE ON users FOR EACH ROW BEGIN
  SET NEW.updated_at = NOW();
  SET NEW.name = TRIM(NEW.name);
END`,
				"CREATE VIEW active_users AS SELECT id FROM users",
			},
		},
		{
			name: "trigger compound body with nested if",
			input: `CREATE TRIGGER set_updated_at BEFORE UPDATE ON users FOR EACH ROW BEGIN
  IF NEW.name <> OLD.name THEN
    SET NEW.updated_at = NOW();
  END IF;
  SET NEW.touched = 1;
END;`,
			expected: []string{
				`CREATE TRIGGER set_updated_at BEFORE UPDATE ON users FOR EACH ROW BEGIN
  IF NEW.name <> OLD.name THEN
    SET NEW.updated_at = NOW();
  END IF;
  SET NEW.touched = 1;
END`,
			},
		},
		{
			name:  "transaction begin still splits normally",
			input: "BEGIN; INSERT INTO users (id) VALUES (1); COMMIT;",
			expected: []string{
				"BEGIN",
				"INSERT INTO users (id) VALUES (1)",
				"COMMIT",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_ClientDelimiters(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name: "mysql delimiter command",
			input: `DELIMITER $$
CREATE FUNCTION gen_uuid() RETURNS VARCHAR(22)
BEGIN
    RETURN concat(NOW(6), RAND());
END;$$
DELIMITER ;
CALL gen_uuid();`,
			expected: []string{
				`CREATE FUNCTION gen_uuid() RETURNS VARCHAR(22)
BEGIN
    RETURN concat(NOW(6), RAND());
END`,
				"CALL gen_uuid()",
			},
		},
		{
			name: "atlas comment delimiter",
			input: `-- atlas:delimiter -- end

CREATE PROCEDURE dorepeat(p1 INT)
BEGIN
    SET @x = 0;
END;
-- end
CALL dorepeat(1000);`,
			expected: []string{
				`CREATE PROCEDURE dorepeat(p1 INT)
BEGIN
    SET @x = 0;
END`,
				"CALL dorepeat(1000)",
			},
		},
		{
			name: "atlas comment delimiter requires exact line",
			input: `-- atlas:delimiter -- end

CREATE PROCEDURE setup()
BEGIN
    -- end of setup is a normal routine comment
    SELECT 1;
END
-- end
CREATE TABLE after_proc (id INT);`,
			expected: []string{
				`CREATE PROCEDURE setup()
BEGIN
    -- end of setup is a normal routine comment
    SELECT 1;
END`,
				"CREATE TABLE after_proc (id INT)",
			},
		},
		{
			name: "atlas escaped blank line delimiter",
			input: `-- atlas:delimiter \n\n

CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE OR REPLACE FUNCTION public.slugify(
    v TEXT
) RETURNS TEXT STRICT IMMUTABLE AS $$
BEGIN
    RETURN lower(v);
END;
LANGUAGE plpgsql;
`,
			expected: []string{
				"CREATE EXTENSION IF NOT EXISTS unaccent",
				`CREATE OR REPLACE FUNCTION public.slugify(
    v TEXT
) RETURNS TEXT STRICT IMMUTABLE AS $$
BEGIN
    RETURN lower(v);
END;
LANGUAGE plpgsql;`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_CompoundRoutineBodies(t *testing.T) {
	c := qt.New(t)

	input := `CREATE PROCEDURE CompProc(IN p INT)
BEGIN
    DECLARE v1 INT DEFAULT 0;
    BEGIN
        IF v1 > 100 THEN
            CALL OtherProc(p);
        END IF;
    END;
END;

CREATE FUNCTION CompFunc(eID INT) RETURNS INT
BEGIN
    DECLARE b INT;
    RETURN b;
END;

CREATE TABLE after_routines (id INT);`

	result := sqlutil.SplitStatementsWithComments(input)

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE PROCEDURE CompProc(IN p INT)
BEGIN
    DECLARE v1 INT DEFAULT 0;
    BEGIN
        IF v1 > 100 THEN
            CALL OtherProc(p);
        END IF;
    END;
END`,
		`CREATE FUNCTION CompFunc(eID INT) RETURNS INT
BEGIN
    DECLARE b INT;
    RETURN b;
END`,
		"CREATE TABLE after_routines (id INT)",
	})
}

func TestSplitStatementsWithComments_CompoundRoutineWithScalarAndParenthesizedIF(t *testing.T) {
	c := qt.New(t)

	input := `CREATE PROCEDURE parenthesized_if()
BEGIN
    DECLARE seen INT DEFAULT 0;
    IF (seen = 0) THEN
        SET seen = 1;
    END IF;
    SELECT IF(seen = 1, 'yes', 'no') AS result;
END;

CREATE TABLE after_proc (id INT);`

	result := sqlutil.SplitStatementsWithComments(input)

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE PROCEDURE parenthesized_if()
BEGIN
    DECLARE seen INT DEFAULT 0;
    IF (seen = 0) THEN
        SET seen = 1;
    END IF;
    SELECT IF(seen = 1, 'yes', 'no') AS result;
END`,
		"CREATE TABLE after_proc (id INT)",
	})
}

func TestSplitStatementsWithCommentsForDialect_SQLServerProcedureWithoutBegin(t *testing.T) {
	c := qt.New(t)

	input := `CREATE PROCEDURE [dbo].[list_users] AS
SELECT 1 AS [first];
SELECT 2 AS [second];
GO /* deploy */
CREATE TABLE after_proc (id int);`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE PROCEDURE [dbo].[list_users] AS
SELECT 1 AS [first];
SELECT 2 AS [second];`,
		"CREATE TABLE after_proc (id int)",
	})
}

func TestSplitStatementsWithCommentsForDialect_SQLServerGoBatchCount(t *testing.T) {
	c := qt.New(t)

	input := `INSERT INTO audit_log ([message]) VALUES ('repeat me');
GO 2
INSERT INTO audit_log ([message]) VALUES ('once');`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		`INSERT INTO audit_log ([message]) VALUES ('repeat me')`,
		`INSERT INTO audit_log ([message]) VALUES ('repeat me')`,
		`INSERT INTO audit_log ([message]) VALUES ('once')`,
	})
}

func TestSplitStatementsWithCommentsForDialect_SQLServerBracketIdentifierIsAtomic(t *testing.T) {
	c := qt.New(t)

	input := `CREATE TABLE [semi;GO--/*name] ([id] int);
GO
CREATE TABLE [next] ([id] int);`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		"CREATE TABLE [semi;GO--/*name] ([id] int)",
		"CREATE TABLE [next] ([id] int)",
	})
}

// TestSplitStatementsWithCommentsForDialect_SQLiteBracketIdentifierIsAtomic: SQLite
// quotes a name with brackets, and SQLite 3.51 creates every table below, so
// nothing between the brackets ends a statement or opens a comment or a
// string, whichever spelling names the dialect.
func TestSplitStatementsWithCommentsForDialect_SQLiteBracketIdentifierIsAtomic(t *testing.T) {
	input := "CREATE TABLE [a;b] ([c--d] INTEGER);\nCREATE TABLE [it's/*x] ([e] INTEGER);\nSELECT 1;"
	for _, dialect := range []string{"sqlite", "sqlite3", "libsql"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			result := sqlutil.SplitStatementsWithCommentsForDialect(input, dialect)

			c.Assert(result, qt.DeepEquals, []string{
				"CREATE TABLE [a;b] ([c--d] INTEGER)",
				"CREATE TABLE [it's/*x] ([e] INTEGER)",
				"SELECT 1",
			})
		})
	}
}

func TestStripCommentsForDialect_SQLitePreservesBracketIdentifier(t *testing.T) {
	c := qt.New(t)

	result := sqlutil.StripCommentsForDialect("CREATE TABLE [a--b] (x INTEGER); -- outside", "sqlite")

	c.Assert(result, qt.Equals, "CREATE TABLE [a--b] (x INTEGER); ")
}

func TestStripCommentsForDialect_SQLServerPreservesBracketIdentifier(t *testing.T) {
	c := qt.New(t)

	input := "CREATE TABLE [owner's--/*value]]x] ([id] int); -- outside"

	result := sqlutil.StripCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.Equals, "CREATE TABLE [owner's--/*value]]x] ([id] int); ")
}

func TestStripCommentsForDialect_SQLServerPreservesTemporaryTable(t *testing.T) {
	c := qt.New(t)

	input := "CREATE TABLE #stage ([id] int); -- outside"

	result := sqlutil.StripCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.Equals, "CREATE TABLE #stage ([id] int); ")
}

func TestSplitStatementsWithCommentsForDialect_SQLServerPreservesTemporaryTables(t *testing.T) {
	c := qt.New(t)

	input := `CREATE TABLE #stage ([id] int);
INSERT INTO #stage VALUES (1);
CREATE TABLE ##shared_stage ([id] int);`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		"CREATE TABLE #stage ([id] int)",
		"INSERT INTO #stage VALUES (1)",
		"CREATE TABLE ##shared_stage ([id] int)",
	})
}

func TestSplitStatementsWithCommentsForDialect_SQLServerCreateOrAlterProc(t *testing.T) {
	c := qt.New(t)

	input := `CREATE OR ALTER PROC [dbo].[list_users] AS
SELECT 1 AS [first];
SELECT 2 AS [second];
GO
CREATE TABLE after_proc (id int);`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE OR ALTER PROC [dbo].[list_users] AS
SELECT 1 AS [first];
SELECT 2 AS [second];`,
		"CREATE TABLE after_proc (id int)",
	})
}

func TestSplitStatementsWithCommentsForDialect_SQLServerTriggerWithoutBegin(t *testing.T) {
	c := qt.New(t)

	input := `CREATE TRIGGER [dbo].[audit_users]
ON [dbo].[users]
AFTER INSERT
AS
INSERT INTO [dbo].[audit_log] ([message]) VALUES ('first');
INSERT INTO [dbo].[audit_log] ([message]) VALUES ('second');
GO
CREATE TABLE after_trigger (id int);`

	result := sqlutil.SplitStatementsWithCommentsForDialect(input, "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE TRIGGER [dbo].[audit_users]
ON [dbo].[users]
AFTER INSERT
AS
INSERT INTO [dbo].[audit_log] ([message]) VALUES ('first');
INSERT INTO [dbo].[audit_log] ([message]) VALUES ('second');`,
		"CREATE TABLE after_trigger (id int)",
	})
}

func TestSplitStatementsWithComments_CompoundBodiesWithCaseExpressions(t *testing.T) {
	c := qt.New(t)

	input := `CREATE TRIGGER before_tbl_insert BEFORE INSERT ON tbl BEGIN SELECT CASE
    WHEN (new.a = 4) THEN RAISE(IGNORE) END;
END;

CREATE FUNCTION functest_S_15(x int) RETURNS boolean
    LANGUAGE SQL
BEGIN ATOMIC
select case when x % 2 = 0 then true else false end;
END;`

	result := sqlutil.SplitStatementsWithComments(input)

	c.Assert(result, qt.DeepEquals, []string{
		`CREATE TRIGGER before_tbl_insert BEFORE INSERT ON tbl BEGIN SELECT CASE
    WHEN (new.a = 4) THEN RAISE(IGNORE) END;
END`,
		`CREATE FUNCTION functest_S_15(x int) RETURNS boolean
    LANGUAGE SQL
BEGIN ATOMIC
select case when x % 2 = 0 then true else false end;
END`,
	})
}

func TestSplitStatementsWithComments_Comments(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "semicolon in line comment",
			input:    "CREATE TABLE users (id INT) -- comment with; semicolon",
			expected: []string{"CREATE TABLE users (id INT) -- comment with; semicolon"},
		},
		{
			name:     "semicolon in block comment",
			input:    "CREATE TABLE users (id INT) /* comment with; semicolon */",
			expected: []string{"CREATE TABLE users (id INT) /* comment with; semicolon */"},
		},
		{
			name:  "multiple statements with comments containing semicolons",
			input: "CREATE TABLE users (id INT) -- comment; here\n; CREATE TABLE posts (id INT) /* another; comment */;",
			expected: []string{
				"CREATE TABLE users (id INT) -- comment; here",
				"CREATE TABLE posts (id INT) /* another; comment */",
			},
		},
		{
			name:  "multiline block comment with semicolons",
			input: "CREATE TABLE users (id INT) /* \n  multiline comment;\n  with semicolons;\n */; CREATE TABLE posts (id INT);",
			expected: []string{
				"CREATE TABLE users (id INT) /* \n  multiline comment;\n  with semicolons;\n */",
				"CREATE TABLE posts (id INT)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_EdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "empty string",
			input:    "",
			expected: make([]string, 0),
		},
		{
			name:     "only whitespace",
			input:    "   \n\t  ",
			expected: make([]string, 0),
		},
		{
			name:     "only semicolons",
			input:    ";;;",
			expected: make([]string, 0),
		},
		{
			name:     "only comments",
			input:    "-- just a comment\n/* another comment */",
			expected: []string{"-- just a comment\n/* another comment */"},
		},
		{
			name:     "unterminated string",
			input:    "INSERT INTO users (name) VALUES ('unterminated",
			expected: []string{"INSERT INTO users (name) VALUES ('unterminated"},
		},
		{
			name:     "unterminated block comment",
			input:    "CREATE TABLE users (id INT) /* unterminated comment",
			expected: []string{"CREATE TABLE users (id INT) /* unterminated comment"},
		},
		{
			name:  "trailing semicolon",
			input: "CREATE TABLE users (id INT);",
			expected: []string{
				"CREATE TABLE users (id INT)",
			},
		},
		{
			name:  "multiple trailing semicolons",
			input: "CREATE TABLE users (id INT);;;",
			expected: []string{
				"CREATE TABLE users (id INT)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.SplitStatementsWithComments(tt.input)
			c.Assert(result, qt.DeepEquals, tt.expected)
		})
	}
}

func TestSplitStatementsWithComments_RealWorldExample(t *testing.T) {
	c := qt.New(t)

	// This is the exact example from the user's issue
	input := ` -- POSTGRES TABLE: products --
CREATE TABLE products (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  category VARCHAR(100),
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  description TEXT
);


-- POSTGRES TABLE: users --
CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  age INTEGER,
  email VARCHAR(255) UNIQUE NOT NULL,
  bio TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);`

	expected := []string{
		`-- POSTGRES TABLE: products --
CREATE TABLE products (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  category VARCHAR(100),
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  description TEXT
)`,
		`-- POSTGRES TABLE: users --
CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  age INTEGER,
  email VARCHAR(255) UNIQUE NOT NULL,
  bio TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
)`,
	}

	result := sqlutil.SplitStatementsWithComments(input)
	c.Assert(result, qt.DeepEquals, expected)
}

func TestRemoveComments_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "no comments",
			input:    "SELECT * FROM users WHERE id = 1",
			expected: "SELECT * FROM users WHERE id = 1",
		},
		{
			name:     "single line comment at end",
			input:    "SELECT * FROM users -- get all users",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "single line comment at beginning",
			input:    "-- get all users\nSELECT * FROM users",
			expected: "\nSELECT * FROM users",
		},
		{
			name:     "single line comment in middle",
			input:    "SELECT * FROM users -- get all users\nWHERE id = 1",
			expected: "SELECT * FROM users \nWHERE id = 1",
		},
		{
			name:     "multiple line comments",
			input:    "-- First comment\nSELECT * FROM users -- Second comment\nWHERE id = 1 -- Third comment",
			expected: "\nSELECT * FROM users \nWHERE id = 1 ",
		},
		{
			name:     "simple block comment",
			input:    "SELECT * FROM users /* get all users */ WHERE id = 1",
			expected: "SELECT * FROM users  WHERE id = 1",
		},
		{
			name:     "block comment at beginning",
			input:    "/* get all users */ SELECT * FROM users",
			expected: " SELECT * FROM users",
		},
		{
			name:     "block comment at end",
			input:    "SELECT * FROM users /* get all users */",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "multiple block comments",
			input:    "/* First */ SELECT * FROM users /* Second */ WHERE id = 1 /* Third */",
			expected: " SELECT * FROM users  WHERE id = 1 ",
		},
		{
			name:     "mixed line and block comments",
			input:    "-- Line comment\nSELECT * FROM users /* block comment */ WHERE id = 1 -- another line",
			expected: "\nSELECT * FROM users  WHERE id = 1 ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.StripComments(tt.input)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestRemoveComments_StringLiterals(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "line comment syntax in single quoted string",
			input:    "INSERT INTO users (name) VALUES ('John -- not a comment')",
			expected: "INSERT INTO users (name) VALUES ('John -- not a comment')",
		},
		{
			name:     "line comment syntax in double quoted string",
			input:    `INSERT INTO users (name) VALUES ("John -- not a comment")`,
			expected: `INSERT INTO users (name) VALUES ("John -- not a comment")`,
		},
		{
			name:     "block comment syntax in single quoted string",
			input:    "INSERT INTO users (name) VALUES ('John /* not a comment */ Doe')",
			expected: "INSERT INTO users (name) VALUES ('John /* not a comment */ Doe')",
		},
		{
			name:     "block comment syntax in double quoted string",
			input:    `INSERT INTO users (name) VALUES ("John /* not a comment */ Doe")`,
			expected: `INSERT INTO users (name) VALUES ("John /* not a comment */ Doe")`,
		},
		{
			name:     "real comment after string with comment syntax",
			input:    "INSERT INTO users (name) VALUES ('John -- fake') -- real comment",
			expected: "INSERT INTO users (name) VALUES ('John -- fake') ",
		},
		{
			name:     "escaped quotes with comment syntax",
			input:    `INSERT INTO users (name) VALUES ('John\'s -- data') -- real comment`,
			expected: `INSERT INTO users (name) VALUES ('John\'s -- data') `,
		},
		{
			name:     "complex string with both comment types",
			input:    `INSERT INTO users (bio) VALUES ('Bio: -- line /* block */ comment') /* real comment */`,
			expected: `INSERT INTO users (bio) VALUES ('Bio: -- line /* block */ comment') `,
		},
		{
			name:     "multiple strings with comments between",
			input:    "INSERT INTO users (first, last) VALUES ('John' -- comment\n, 'Doe')",
			expected: "INSERT INTO users (first, last) VALUES ('John' \n, 'Doe')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.StripComments(tt.input)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestRemoveComments_EdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "empty string",
			input:    "",
			expected: "",
		},
		{
			name:     "only whitespace",
			input:    "   \n\t  ",
			expected: "   \n\t  ",
		},
		{
			name:     "only line comment",
			input:    "-- just a comment",
			expected: "",
		},
		{
			name:     "only block comment",
			input:    "/* just a comment */",
			expected: "",
		},
		{
			name:     "multiple only comments",
			input:    "-- first\n/* second */ -- third",
			expected: "\n ",
		},
		{
			name:     "unterminated line comment at EOF",
			input:    "SELECT * FROM users -- comment without newline",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "unterminated block comment",
			input:    "SELECT * FROM users /* unterminated comment",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "nested block comment syntax",
			input:    "SELECT * FROM users /* outer /* inner */ still in comment */",
			expected: "SELECT * FROM users  still in comment */",
		},
		{
			name:     "line comment with carriage return",
			input:    "SELECT * FROM users -- comment\r\nWHERE id = 1",
			expected: "SELECT * FROM users \r\nWHERE id = 1",
		},
		{
			name:     "block comment spanning multiple lines",
			input:    "SELECT * FROM users /*\n  multiline\n  comment\n*/ WHERE id = 1",
			expected: "SELECT * FROM users  WHERE id = 1",
		},
		{
			name:     "comment with special characters",
			input:    "SELECT * FROM users -- comment with émojis 🚀 and unicode ñ",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "empty block comment",
			input:    "SELECT * FROM users /**/ WHERE id = 1",
			expected: "SELECT * FROM users  WHERE id = 1",
		},
		{
			name:     "comment with SQL keywords",
			input:    "SELECT * FROM users -- SELECT * FROM posts WHERE id = 1",
			expected: "SELECT * FROM users ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.StripComments(tt.input)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestRemoveComments_ComplexScenarios(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name: "real world CREATE TABLE with comments",
			input: `-- Create users table
CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL, -- Primary key
  name VARCHAR(255) NOT NULL, /* User's full name */
  email VARCHAR(255) UNIQUE NOT NULL -- Must be unique
); -- End of table`,
			expected: `
CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL, 
  name VARCHAR(255) NOT NULL, 
  email VARCHAR(255) UNIQUE NOT NULL 
); `,
		},
		{
			name: "mixed comments with string literals",
			input: `-- Insert test data
INSERT INTO users (name, bio) VALUES
  ('John Doe', 'Bio: -- not a comment'), -- First user
  ('Jane Smith', 'Bio: /* also not a comment */'); /* End insert */`,
			expected: `
INSERT INTO users (name, bio) VALUES
  ('John Doe', 'Bio: -- not a comment'), 
  ('Jane Smith', 'Bio: /* also not a comment */'); `,
		},
		{
			name: "complex query with multiple comment types",
			input: `-- Get user statistics
SELECT
  u.name, -- User name
  COUNT(p.id) as post_count /* Total posts */
FROM users u /* Users table */
LEFT JOIN posts p ON u.id = p.user_id -- Join condition
WHERE u.active = true -- Only active users
GROUP BY u.id, u.name /* Group by user */
ORDER BY post_count DESC; -- Sort by post count`,
			expected: `
SELECT
  u.name, 
  COUNT(p.id) as post_count 
FROM users u 
LEFT JOIN posts p ON u.id = p.user_id 
WHERE u.active = true 
GROUP BY u.id, u.name 
ORDER BY post_count DESC; `,
		},
		{
			name:     "comments with escaped characters in strings",
			input:    `INSERT INTO logs (message) VALUES ('Error: can\'t connect -- not a comment'); -- Real comment`,
			expected: `INSERT INTO logs (message) VALUES ('Error: can\'t connect -- not a comment'); `,
		},
		{
			name:     "block comment with asterisks inside",
			input:    `SELECT * FROM users /* comment with * asterisks * inside */ WHERE id = 1`,
			expected: `SELECT * FROM users  WHERE id = 1`,
		},
		{
			name: "line comment followed immediately by block comment",
			input: `SELECT * FROM users -- line comment
/* block comment */ WHERE id = 1`,
			expected: `SELECT * FROM users 
 WHERE id = 1`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := sqlutil.StripComments(tt.input)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestRemoveComments_RealWorldExample(t *testing.T) {
	c := qt.New(t)

	// Same example as used in SplitStatementsWithComments test
	input := ` -- POSTGRES TABLE: products --
CREATE TABLE products (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  category VARCHAR(100),
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  description TEXT
);


-- POSTGRES TABLE: users --
CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  age INTEGER,
  email VARCHAR(255) UNIQUE NOT NULL,
  bio TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);`

	expected := ` 
CREATE TABLE products (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  category VARCHAR(100),
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  description TEXT
);



CREATE TABLE users (
  id SERIAL PRIMARY KEY NOT NULL,
  active BOOLEAN NOT NULL DEFAULT 'true',
  name VARCHAR(255) NOT NULL,
  age INTEGER,
  email VARCHAR(255) UNIQUE NOT NULL,
  bio TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);`

	result := sqlutil.StripComments(input)
	c.Assert(result, qt.Equals, expected)
}

func TestRemoveComments_Integration(t *testing.T) {
	c := qt.New(t)

	// Test that StripComments + SplitStatementsWithComments works correctly together
	input := `-- First statement
SELECT * FROM users -- get users
WHERE active = true; -- only active

-- Second statement
INSERT INTO logs (message) VALUES ('Test -- not a comment'); /* Real comment */`

	// First remove comments
	withoutComments := sqlutil.StripComments(input)
	expected := `
SELECT * FROM users 
WHERE active = true; 


INSERT INTO logs (message) VALUES ('Test -- not a comment'); `

	c.Assert(withoutComments, qt.Equals, expected)

	// Then split into statements
	statements := sqlutil.SplitStatementsWithComments(withoutComments)
	expectedStatements := []string{
		"SELECT * FROM users \nWHERE active = true",
		"INSERT INTO logs (message) VALUES ('Test -- not a comment')",
	}

	c.Assert(statements, qt.DeepEquals, expectedStatements)
}

// TestSplitStatementsWithCommentsForDialect_SQLServerProcedureEndsWhereItsBlockEnds is
// stokaro/ptah#4461.
//
// A T-SQL BEGIN opens a block unless the word after it makes it a statement
// of its own, END CONVERSATION closes nothing, and an END closes its block
// without a semicolon. Counting every BEGIN, and closing only at "END;", made
// a transaction or a TRY/CATCH swallow the table after the procedure and made
// END CONVERSATION cut the procedure in two. Each body is followed by the same
// CREATE TABLE, which must stay a statement of its own.
func TestSplitStatementsWithCommentsForDialect_SQLServerProcedureEndsWhereItsBlockEnds(t *testing.T) {
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "TRY and CATCH", body: "BEGIN TRY\n    UPDATE t SET c = 1;\n  END TRY\n  BEGIN CATCH\n    SELECT 1;\n  END CATCH;"},
		{name: "BEGIN TRAN", body: "BEGIN TRAN;\n  COMMIT;"},
		{name: "BEGIN TRANSACTION", body: "BEGIN TRANSACTION;\n  COMMIT;"},
		{name: "BEGIN DISTRIBUTED TRANSACTION", body: "BEGIN DISTRIBUTED TRANSACTION;\n  COMMIT;"},
		{name: "BEGIN DIALOG", body: "BEGIN DIALOG @h FROM SERVICE a TO SERVICE 'b';"},
		{name: "END CONVERSATION", body: "END CONVERSATION @h;"},
		{name: "a block that ends without a semicolon", body: "IF 1 = 1 BEGIN SELECT 1 END"},
		{name: "an END followed by a statement", body: "BEGIN SELECT 1 END IF 1 = 1 SELECT 2;"},
		{name: "a CASE expression", body: "SELECT CASE WHEN 1 = 1 THEN 1 END;"},
		{name: "a BEGIN followed by a semicolon", body: "BEGIN; SELECT 1; END;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			procedure := "CREATE PROCEDURE p AS\nBEGIN\n  " + test.body + "\nEND"

			result := sqlutil.SplitStatementsWithCommentsForDialect(procedure+";\nCREATE TABLE after_p (id int);\n", "sqlserver")

			c.Assert(result, qt.DeepEquals, []string{procedure, "CREATE TABLE after_p (id int)"})
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_SQLServerBodyOfTryAndCatch covers a body
// that is a TRY and a CATCH with no block around them. The routine ends at the
// semicolon after END CATCH, and a semicolon inside the CATCH does not end it.
func TestSplitStatementsWithCommentsForDialect_SQLServerBodyOfTryAndCatch(t *testing.T) {
	c := qt.New(t)
	procedure := "CREATE PROCEDURE p AS\nBEGIN TRY\n  UPDATE t SET c = 1;\nEND TRY\nBEGIN CATCH\n  SELECT 1;\nEND CATCH"

	result := sqlutil.SplitStatementsWithCommentsForDialect(procedure+";\nCREATE TABLE after_p (id int);\n", "sqlserver")

	c.Assert(result, qt.DeepEquals, []string{procedure, "CREATE TABLE after_p (id int)"})
}

// TestSplitSourceStatements_SQLServerProcedureEndsWhereItsBlockEnds is the
// same rule through the source splitter, which shares the state.
func TestSplitSourceStatements_SQLServerProcedureEndsWhereItsBlockEnds(t *testing.T) {
	c := qt.New(t)
	procedure := "CREATE PROCEDURE p AS\nBEGIN\n  BEGIN TRY\n    BEGIN TRAN;\n    COMMIT;\n  END TRY\n  BEGIN CATCH\n" +
		"    END CONVERSATION @h;\n  END CATCH;\nEND;"

	statements := sqlutil.SplitSourceStatements(procedure+"\nCREATE TABLE after_p (id int);\n", "sqlserver")

	texts := make([]string, 0, len(statements))
	for _, statement := range statements {
		texts = append(texts, statement.Text)
	}
	c.Assert(texts, qt.DeepEquals, []string{procedure, "CREATE TABLE after_p (id int);"})
}

func TestStripCommentsPreservesTokenBoundaries(t *testing.T) {
	c := qt.New(t)
	const input = "INSERT INTO t/*note*/SELECT 5-/*minus*/-3"
	const want = "INSERT INTO t SELECT 5- -3"
	c.Assert(sqlutil.StripComments(input), qt.Equals, want)
	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(input, "sqlite"), qt.DeepEquals, []string{want})
}
