package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// eventAndAggregateStatements are MySQL and MariaDB statements, written
// without their semicolons, whose BEGIN ... END bodies hold semicolons: an
// event, one created with a DEFINER, and a MariaDB aggregate function.
var eventAndAggregateStatements = []string{
	"CREATE EVENT ev ON SCHEDULE EVERY 1 DAY DISABLE DO BEGIN\n  INSERT INTO t VALUES (1, 'a');\n  INSERT INTO t VALUES (2, 'b');\nEND",
	"CREATE DEFINER=root@localhost EVENT ev2 ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 HOUR DO BEGIN\n  IF 1 THEN DELETE FROM t; END IF;\nEND",
	"CREATE EVENT ev3 ON SCHEDULE EVERY 1 HOUR DO DELETE FROM t",
	"CREATE OR REPLACE AGGREGATE FUNCTION agg_sum(x INT) RETURNS INT\nBEGIN\n  DECLARE s INT DEFAULT 0;\n" +
		"  DECLARE CONTINUE HANDLER FOR NOT FOUND RETURN s;\n  LOOP\n    FETCH GROUP NEXT ROW;\n    SET s = s + x;\n  END LOOP;\nEND",
	"SELECT 1",
}

// eventAndAggregateScript is eventAndAggregateStatements as a script.
var eventAndAggregateScript = strings.Join(eventAndAggregateStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_EventAndAggregate keeps each body whole.
// Read as no compound CREATE, the event and the aggregate function are cut at
// the first semicolon inside their bodies (stokaro/ptah#7270,
// stokaro/ptah#7271).
func TestSplitStatementsWithCommentsForDialect_EventAndAggregate(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(eventAndAggregateScript, dialect)

			c.Assert(statements, qt.DeepEquals, eventAndAggregateStatements)
		})
	}
}

// TestSplit_EventAndAggregate cuts the same script where the migrator does.
func TestSplit_EventAndAggregate(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(eventAndAggregateScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, eventAndAggregateStatements)
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_PostgresEventTrigger leaves PostgreSQL's
// CREATE EVENT TRIGGER as the one statement it is, beside the statement after
// it.
func TestSplitStatementsWithCommentsForDialect_PostgresEventTrigger(t *testing.T) {
	c := qt.New(t)
	want := []string{
		"CREATE EVENT TRIGGER audit ON ddl_command_start EXECUTE FUNCTION audit_ddl()",
		"CREATE TABLE t (id int)",
	}

	statements := sqlutil.SplitStatementsWithCommentsForDialect(strings.Join(want, ";\n")+";", "postgres")

	c.Assert(statements, qt.DeepEquals, want)
}

// alterEventStatements are MySQL and MariaDB statements, written without their
// semicolons, that start with ALTER: events whose new bodies are BEGIN ... END
// blocks, one with a DEFINER, and statements that hold no body.
var alterEventStatements = []string{
	"ALTER EVENT ev DO BEGIN\n  INSERT INTO t VALUES (3, 'c');\n  INSERT INTO t VALUES (4, 'd');\nEND",
	"ALTER DEFINER=root@localhost EVENT ev ON SCHEDULE EVERY 2 DAY DO BEGIN DELETE FROM t; DELETE FROM t; END",
	"ALTER EVENT ev RENAME TO ev2",
	"ALTER PROCEDURE p COMMENT 'BEGIN'",
	"ALTER TABLE t ADD COLUMN begin int",
	"GRANT ALTER, EVENT ON db.* TO someone",
	"SELECT 1",
}

// alterEventScript is alterEventStatements as a script.
var alterEventScript = strings.Join(alterEventStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_AlterEvent keeps each event's new body
// whole. Read only after CREATE, an event's body is cut at its first semicolon
// (stokaro/ptah#7281).
func TestSplitStatementsWithCommentsForDialect_AlterEvent(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(alterEventScript, dialect)

			c.Assert(statements, qt.DeepEquals, alterEventStatements)
		})
	}
}

// TestSplit_AlterEvent cuts the same script where the migrator does.
func TestSplit_AlterEvent(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(alterEventScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, alterEventStatements)
		})
	}
}
