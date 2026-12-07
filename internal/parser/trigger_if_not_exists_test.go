package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/parser"
)

// CREATE TRIGGER IF NOT EXISTS is read where the server takes the guard:
// SQLite 3.54.0, MySQL 26.10, MariaDB 12.3 and Oracle 23.26.4 each create the
// trigger, and skip a second statement of the same name. A trigger named if
// is a name on every dialect, the PostgreSQL family's included.
func TestParseCreateTrigger_IfNotExists_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		sql         string
		wantName    string
		wantGuarded bool
	}{
		{
			name: "SQLite", dialect: "sqlite",
			sql:      "CREATE TRIGGER IF NOT EXISTS g AFTER INSERT ON t BEGIN SELECT 1; END;",
			wantName: "g", wantGuarded: true,
		},
		{
			name: "MySQL", dialect: "mysql",
			sql:      "CREATE TRIGGER IF NOT EXISTS g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;",
			wantName: "g", wantGuarded: true,
		},
		{
			name: "MariaDB", dialect: "mariadb",
			sql:      "CREATE TRIGGER IF NOT EXISTS g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;",
			wantName: "g", wantGuarded: true,
		},
		{
			name: "Oracle", dialect: "oracle",
			sql:      "CREATE TRIGGER IF NOT EXISTS g BEFORE INSERT ON t FOR EACH ROW BEGIN NULL; END;",
			wantName: "g", wantGuarded: true,
		},
		{
			name: "no dialect", dialect: "",
			sql:      "CREATE TRIGGER IF NOT EXISTS g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();",
			wantName: "g", wantGuarded: true,
		},
		{
			name: "PostgreSQL, a trigger named if", dialect: "postgres",
			sql:      "CREATE TRIGGER if BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();",
			wantName: "if",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			trigger, ok := statements.Statements[0].(*ast.CreateTriggerNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statements.Statements[0]))
			c.Assert(trigger.Name, qt.Equals, test.wantName)
			c.Assert(trigger.IfNotExists, qt.Equals, test.wantGuarded)
		})
	}
}

// The guard is refused by name where the server refuses it. PostgreSQL 18.7
// and CockroachDB 26.4.2 answer a syntax error at NOT. Without the refusal
// the guard is dropped and `ptah schema apply` creates the trigger from a
// file the server refuses.
func TestParseCreateTrigger_IfNotExists_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		wantErr string
	}{
		{
			name: "PostgreSQL", dialect: "postgres",
			wantErr: `line 1, column 16: CREATE TRIGGER IF NOT EXISTS: postgres takes no IF NOT EXISTS on CREATE TRIGGER`,
		},
		{
			name: "CockroachDB", dialect: "cockroachdb",
			wantErr: `line 1, column 16: CREATE TRIGGER IF NOT EXISTS: cockroachdb takes no IF NOT EXISTS on CREATE TRIGGER`,
		},
		{
			name: "YugabyteDB", dialect: "yugabytedb",
			wantErr: `line 1, column 16: CREATE TRIGGER IF NOT EXISTS: yugabytedb takes no IF NOT EXISTS on CREATE TRIGGER`,
		},
	}
	const sql = "CREATE TRIGGER IF NOT EXISTS g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();"
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
