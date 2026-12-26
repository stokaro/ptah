package sqlserverbatch_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverbatch"
)

// TestEndsInModule_HappyPath holds the bodies that only a batch separator ends.
func TestEndsInModule_HappyPath(t *testing.T) {
	tests := []struct{ name, text string }{
		{"trigger", "CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1"},
		{"trigger with a semicolon at its end", "CREATE TRIGGER tr ON dbo.t FOR INSERT, UPDATE AS SELECT 1;"},
		{"trigger with quoted names", "CREATE TRIGGER [dbo].[my trigger] ON [dbo].[my table] INSTEAD OF DELETE AS SELECT 1"},
		{"trigger of a database", "CREATE TRIGGER tr ON DATABASE FOR CREATE_TABLE AS SELECT 1"},
		{"trigger of the server", "CREATE TRIGGER tr ON ALL SERVER WITH EXECUTE AS 'sa' FOR LOGON AS SELECT 1"},
		{"changed trigger", "ALTER TRIGGER tr ON t AFTER INSERT AS SELECT 1"},
		{"procedure", "CREATE PROCEDURE p AS SELECT 1"},
		{"procedure with a block", "CREATE PROCEDURE p AS BEGIN SELECT 1; END;"},
		{"procedure with parameters", "CREATE PROCEDURE p @select int, @b AS varchar(10) = 'AS' OUTPUT WITH RECOMPILE AS SET NOCOUNT ON; SELECT @b"},
		{"procedure that runs as its owner", "CREATE PROCEDURE p (@a int) WITH EXECUTE AS OWNER AS SELECT 1"},
		{"short word", "create proc p as select 1"},
		{"procedure with a semicolon in front of its body", "CREATE PROCEDURE p AS\n;WITH c AS (SELECT 1 a) SELECT * FROM c"},
		{"procedure with parameters and a semicolon", "CREATE PROCEDURE p (@a int) AS ; SELECT @a"},
		{"procedure without a body", "CREATE PROCEDURE p AS"},
		{"function", "CREATE FUNCTION f(@a int) RETURNS int AS BEGIN RETURN @a; END"},
		{"function that returns a table", "CREATE FUNCTION f(@a int) RETURNS TABLE WITH SCHEMABINDING AS RETURN (SELECT 1 AS a)"},
		{"replaced view", "CREATE OR ALTER VIEW v AS SELECT 1 AS a"},
		{"after a comment", "-- the trigger\nCREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1"},
		{"after another statement", "CREATE TABLE t (a int); CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1"},
		{"after an earlier batch", "CREATE TRIGGER a ON t AFTER INSERT AS SELECT 1\nGO\nCREATE TRIGGER b ON t AFTER INSERT AS SELECT 1"},
		{"money constant in the body", "CREATE PROCEDURE p AS SELECT $5"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlserverbatch.EndsInModule(test.text), qt.IsTrue)
		})
	}
}

// TestEndsInModule_OtherText_HappyPath holds what a statement can follow: a body
// another engine marks the end of, a separator, and a view, whose batch SQL Server
// refuses.
func TestEndsInModule_OtherText_HappyPath(t *testing.T) {
	tests := []struct{ name, text string }{
		{"no text", ""},
		{"no module", "CREATE TABLE t (a int); INSERT INTO t VALUES (1)"},
		{"ended by a separator", "CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1\nGO"},
		{"ended by a separator and a line break", "CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1\nGO\n"},
		{"statement after a separator", "CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1\nGO\nSELECT 1"},
		{"view", "CREATE VIEW v AS SELECT 1 AS a"},
		{"PostgreSQL trigger", "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()"},
		{"PostgreSQL trigger under a new name", "ALTER TRIGGER tr ON t RENAME TO other"},
		{"PostgreSQL event trigger", "CREATE EVENT TRIGGER tr ON ddl_command_start EXECUTE FUNCTION f()"},
		{"PostgreSQL function", "CREATE FUNCTION f(a int) RETURNS int AS $$ BEGIN RETURN a; END $$ LANGUAGE plpgsql"},
		{"PostgreSQL function with a tag", "CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $body$ BEGIN RETURN NEW; END; $body$"},
		{"PostgreSQL function in quotes", "CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT a'"},
		{"PostgreSQL function without a string", "CREATE FUNCTION f(a int) RETURNS int BEGIN ATOMIC SELECT a AS b; END"},
		{"PostgreSQL procedure", "CREATE PROCEDURE p() LANGUAGE sql AS $$ SELECT 1 $$"},
		{"MySQL trigger", "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW SET @a = 1"},
		{"MySQL procedure", "CREATE PROCEDURE p() SELECT 1 AS a"},
		{"MySQL procedure with a block", "CREATE PROCEDURE `p`(IN a INT) BEGIN SELECT a AS b; END"},
		{"MySQL procedure that creates a table", "CREATE PROCEDURE p() CREATE TABLE u AS SELECT 1 AS a"},
		{"MySQL procedure with a name in front of a semicolon", "CREATE PROCEDURE p() SELECT 1 AS a; SELECT 2 AS b"},
		{"MySQL function", "CREATE FUNCTION f(a INT) RETURNS INT DETERMINISTIC RETURN a"},
		{"SQLite trigger", "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1 AS a; END"},
		{"Oracle procedure", "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END;"},
		{"ClickHouse function", "CREATE FUNCTION f AS (x) -> x + 1"},
		{"words in a string", "SELECT 'x; CREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1'"},
		{"parentheses that do not close", "CREATE PROCEDURE p (@a int AS SELECT 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlserverbatch.EndsInModule(test.text), qt.IsFalse)
		})
	}
}
