package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/parser"
)

// compoundTriggerBody is a MySQL trigger body holding every compound statement
// MySQL 26.10.0 and MariaDB 12.3.3 run in a trigger: a labeled block, IF with
// ELSEIF, a CASE statement, a labeled LOOP, WHILE, REPEAT and a labeled nested
// block, beside the IF() and REPEAT() functions and a CASE expression, whose
// words close nothing.
const compoundTriggerBody = "body: BEGIN\n" +
	"  DECLARE i INT DEFAULT 0;\n" +
	"  IF NEW.a > 1 THEN\n" +
	"    SET NEW.note = 'big';\n" +
	"  ELSEIF NEW.a = 1 THEN\n" +
	"    SET NEW.note = 'one';\n" +
	"  ELSE\n" +
	"    SET NEW.note = IF(NEW.a IS NULL, 'none', 'small');\n" +
	"  END IF;\n" +
	"  CASE NEW.a WHEN 0 THEN SET NEW.note = CONCAT(NEW.note, '!'); ELSE SET NEW.note = NEW.note; END CASE;\n" +
	"  counter: LOOP\n" +
	"    SET i = i + 1;\n" +
	"    IF i >= 2 THEN LEAVE counter; END IF;\n" +
	"  END LOOP counter;\n" +
	"  WHILE i < 4 DO\n" +
	"    SET i = i + 1;\n" +
	"  END WHILE;\n" +
	"  REPEAT\n" +
	"    SET i = i + 1;\n" +
	"  UNTIL i >= 5 END REPEAT;\n" +
	"  inner_block: BEGIN\n" +
	"    SET NEW.note = CONCAT(NEW.note, REPEAT('.', CASE WHEN i > 4 THEN 1 ELSE 0 END));\n" +
	"  END inner_block;\n" +
	"END body"

// triggerBodies parses sql as dialect and returns the body of every statement
// in it, in order, failing on a statement that is not a trigger.
func triggerBodies(c *qt.C, dialect, sql string) []string {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(dialect)).Parse()
	c.Assert(err, qt.IsNil)
	bodies := make([]string, 0, len(statements.Statements))
	for _, statement := range statements.Statements {
		trigger, ok := statement.(*ast.CreateTriggerNode)
		c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statement))
		bodies = append(bodies, trigger.Body)
	}
	return bodies
}

// TestParseCreateTrigger_CompoundBody_HappyPath reads a MySQL-family trigger
// body to the END that closes it: an END IF, END CASE, END LOOP, END WHILE or
// END REPEAT closes no block, and the statement after the trigger is read as
// one of its own. Counting BEGIN and END alone would cut the body at the END
// of the first END IF and refuse the IF after it (stokaro/ptah#7247).
func TestParseCreateTrigger_CompoundBody_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "every compound statement on MySQL",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW\n" + compoundTriggerBody + ";\nCREATE TRIGGER tr2 AFTER INSERT ON t FOR EACH ROW BEGIN END;",
			want:    []string{compoundTriggerBody, "BEGIN END"},
		},
		{
			name:    "every compound statement on MariaDB",
			dialect: "mariadb",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW\n" + compoundTriggerBody + ";",
			want:    []string{compoundTriggerBody},
		},
		{
			name:    "every compound statement with no dialect",
			dialect: "",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW\n" + compoundTriggerBody + ";",
			want:    []string{compoundTriggerBody},
		},
		{
			name:    "a client delimiter",
			dialect: "mysql",
			sql: "DELIMITER $$\nCREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN\n" +
				"  IF NEW.a > 1 THEN SET NEW.note = 'big'; END IF;\nEND$$\nDELIMITER ;\n",
			want: []string{"BEGIN\n  IF NEW.a > 1 THEN SET NEW.note = 'big'; END IF;\nEND"},
		},
		{
			name:    "a body ending at the end of the input",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN IF NEW.a > 1 THEN SET NEW.a = 1; END IF; END",
			want:    []string{"BEGIN IF NEW.a > 1 THEN SET NEW.a = 1; END IF; END"},
		},
		{
			name:    "a block whose CASE expressions follow each other and end with literals",
			dialect: "mysql",
			sql: "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.s = CONCAT(CASE WHEN NEW.a THEN 'a' END, " +
				"CASE WHEN NEW.b THEN 'b' ELSE '' END); SET NEW.n = 1; END;\nCREATE TRIGGER tr2 AFTER INSERT ON t FOR EACH ROW BEGIN END;",
			want: []string{
				"BEGIN SET NEW.s = CONCAT(CASE WHEN NEW.a THEN 'a' END, CASE WHEN NEW.b THEN 'b' ELSE '' END); SET NEW.n = 1; END",
				"BEGIN END",
			},
		},
		{
			name:    "a SQLite block whose statements hold CASE expressions",
			dialect: "sqlite",
			sql: "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW BEGIN\n" +
				"  UPDATE t SET note = CASE NEW.a WHEN 1 THEN 'one' ELSE 'many' END WHERE id = NEW.id;\nEND;\n" +
				"CREATE TRIGGER tr2 AFTER DELETE ON t BEGIN DELETE FROM u; END;",
			want: []string{
				"BEGIN\n  UPDATE t SET note = CASE NEW.a WHEN 1 THEN 'one' ELSE 'many' END WHERE id = NEW.id;\nEND",
				"BEGIN DELETE FROM u; END",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			bodies := triggerBodies(c, tt.dialect, tt.sql)

			c.Assert(bodies, qt.DeepEquals, tt.want)
		})
	}
}

// compoundStatementBodies are MySQL trigger bodies that are each one compound
// statement written without BEGIN, the shapes MySQL 26.10 and MariaDB 12.3
// store as written.
var compoundStatementBodies = []string{
	"IF NEW.a > 1 THEN\n  IF NEW.a > 5 THEN SET NEW.note = 'big'; END IF;\nELSE\n  SET NEW.note = IF(NEW.a = 1, 'one', REPEAT('o', 2));\nEND IF",
	"CASE NEW.a WHEN 1 THEN SET NEW.note = CASE WHEN NEW.id > 1 THEN 'x' ELSE 'y' END; ELSE BEGIN SET NEW.note = 'z'; END; END CASE",
	"counter: LOOP SET NEW.a = NEW.a + 1; IF NEW.a > 3 THEN LEAVE counter; END IF; END LOOP counter",
	"WHILE NEW.a < 3 DO SET NEW.a = NEW.a + 1; END WHILE",
	"steps: REPEAT SET NEW.a = NEW.a + 1; UNTIL NEW.a > 3 END REPEAT steps",
}

// TestParseCreateTrigger_CompoundStatementBody_HappyPath reads a MySQL-family
// trigger body that is one compound statement without BEGIN to the END that
// closes it, and the statement after the trigger as one of its own. A FOLLOWS
// clause stands between the header and such a body. Reading the body as one
// plain statement would end it at its first semicolon and refuse the ELSE,
// END or UNTIL after it (stokaro/ptah#7253).
func TestParseCreateTrigger_CompoundStatementBody_HappyPath(t *testing.T) {
	const next = "\nCREATE TRIGGER tr2 AFTER INSERT ON t FOR EACH ROW SET @n = 1;"
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "an IF on MySQL",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW " + compoundStatementBodies[0] + ";" + next,
			want:    []string{compoundStatementBodies[0], "SET @n = 1"},
		},
		{
			name:    "a CASE on MariaDB",
			dialect: "mariadb",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW " + compoundStatementBodies[1] + ";" + next,
			want:    []string{compoundStatementBodies[1], "SET @n = 1"},
		},
		{
			name:    "a labeled LOOP with no dialect",
			dialect: "",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW " + compoundStatementBodies[2] + ";" + next,
			want:    []string{compoundStatementBodies[2], "SET @n = 1"},
		},
		{
			name:    "a WHILE after FOLLOWS",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW FOLLOWS other " + compoundStatementBodies[3] + ";" + next,
			want:    []string{compoundStatementBodies[3], "SET @n = 1"},
		},
		{
			name:    "a labeled REPEAT after a quoted PRECEDES name",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW PRECEDES `other` " + compoundStatementBodies[4] + ";" + next,
			want:    []string{compoundStatementBodies[4], "SET @n = 1"},
		},
		{
			name:    "an IF ending at the end of the input",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW " + compoundStatementBodies[0],
			want:    []string{compoundStatementBodies[0]},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			bodies := triggerBodies(c, tt.dialect, tt.sql)

			c.Assert(bodies, qt.DeepEquals, tt.want)
		})
	}
}

// TestParseCreateTrigger_CompoundBody_FailurePath refuses a block the input
// ends inside, where an END IF is the last word: it closes no block.
func TestParseCreateTrigger_CompoundBody_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "an input ending after END IF",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN IF NEW.a > 1 THEN SET NEW.a = 1; END IF",
			wantErr: `(?s).*unterminated trigger body.*`,
		},
		{
			name:    "an input ending inside a nested block",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN inner_block: BEGIN SET NEW.a = 1; END inner_block;",
			wantErr: `(?s).*unterminated trigger body.*`,
		},
		{
			name:    "an input ending inside an IF body",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW IF NEW.a > 1 THEN IF NEW.a > 5 THEN SET NEW.a = 5; END IF;",
			wantErr: `(?s).*unterminated trigger body.*`,
		},
		{
			name:    "an input ending inside a WHILE condition",
			dialect: "mysql",
			sql:     "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW WHILE NEW.a < 3",
			wantErr: `(?s).*unterminated trigger body.*`,
		},
		{
			name:    "a SQLite body without BEGIN",
			dialect: "sqlite",
			sql:     "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW UPDATE t SET a = 1;",
			wantErr: `(?s).*expected trigger body BEGIN.*`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(tt.sql, parser.WithDialect(tt.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
