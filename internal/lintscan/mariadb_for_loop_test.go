package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// forLoopStatements are MariaDB statements written without their semicolons:
// a procedure whose BEGIN ... END body runs a FOR loop, and a trigger whose
// body is a FOR loop written without BEGIN.
var forLoopStatements = []string{
	"CREATE PROCEDURE fill(IN n INT)\nBEGIN\n  FOR i IN 1 .. n DO\n    INSERT INTO t VALUES (i);\n  END FOR;\n  SELECT 1;\nEND",
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW FOR i IN 1 .. 2 DO\n  SET NEW.n = NEW.n + i;\nEND FOR",
	"SELECT 1",
}

// forLoopScript is forLoopStatements as a script.
var forLoopScript = strings.Join(forLoopStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_MariaDBForLoop keeps each statement whole:
// END FOR names the loop it closes and ends no BEGIN block.
func TestSplitStatementsWithCommentsForDialect_MariaDBForLoop(t *testing.T) {
	c := qt.New(t)

	statements := sqlutil.SplitStatementsWithCommentsForDialect(forLoopScript, "mariadb")

	c.Assert(statements, qt.DeepEquals, forLoopStatements)
}

// TestSplit_MariaDBForLoop cuts the same script where the migrator does.
func TestSplit_MariaDBForLoop(t *testing.T) {
	c := qt.New(t)

	statements := lintscan.Split(forLoopScript, lintscan.ForDialect("mariadb"))

	got := make([]string, 0, len(statements))
	for _, statement := range statements {
		got = append(got, statement.SQL)
	}
	c.Assert(got, qt.DeepEquals, forLoopStatements)
}
