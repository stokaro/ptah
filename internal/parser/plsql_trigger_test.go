package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// plsqlTrigger is the part of a parsed Oracle trigger these tests compare.
type plsqlTrigger struct {
	Name     string
	Table    string
	Timing   string
	Event    string
	ForEach  string
	When     string
	OldAlias string
	NewAlias string
	Disabled bool
	Replace  bool
	Body     string
}

// parsePLSQLTriggers reads sql as Oracle and returns every trigger in it,
// failing on any other statement.
func parsePLSQLTriggers(c *qt.C, sql string) []plsqlTrigger {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(platform.Oracle)).Parse()
	c.Assert(err, qt.IsNil)
	triggers := make([]plsqlTrigger, 0, len(statements.Statements))
	for _, statement := range statements.Statements {
		trigger, ok := statement.(*ast.CreateTriggerNode)
		c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statement))
		triggers = append(triggers, plsqlTrigger{
			Name: trigger.Name, Table: trigger.Table, Timing: trigger.Timing, Event: trigger.Event,
			ForEach: trigger.ForEach, When: trigger.When, OldAlias: trigger.OldAlias, NewAlias: trigger.NewAlias,
			Disabled: trigger.Disabled, Replace: trigger.Replace, Body: trigger.Body,
		})
	}
	return triggers
}

// TestParseCreateTrigger_PLSQL_HappyPath reads the Oracle trigger header 21.3
// and 23.26.4 accept. A trigger without FOR EACH ROW fires for each statement,
// except an INSTEAD OF trigger; the body keeps the semicolon after its END,
// which the server needs to compile it; and a slash alone on the line after
// the unit ends it, as SQL*Plus and SQLcl read it.
func TestParseCreateTrigger_PLSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []plsqlTrigger
	}{
		{
			name: "a row trigger ended by a slash",
			sql:  "CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW\nBEGIN\n  :NEW.a := 1;\nEND;\n/\n",
			want: []plsqlTrigger{{
				Name: "t_bi", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
				Body: "BEGIN\n  :NEW.a := 1;\nEND;",
			}},
		},
		{
			name: "no FOR EACH ROW is a statement trigger",
			sql:  "CREATE TRIGGER t_as AFTER INSERT OR DELETE ON t BEGIN NULL; END;",
			want: []plsqlTrigger{{
				Name: "t_as", Table: "t", Timing: "AFTER", Event: "INSERT OR DELETE", ForEach: "STATEMENT",
				Body: "BEGIN NULL; END;",
			}},
		},
		{
			name: "an instead of trigger fires for each row",
			sql:  "CREATE TRIGGER v_io INSTEAD OF INSERT ON v BEGIN NULL; END;",
			want: []plsqlTrigger{{
				Name: "v_io", Table: "v", Timing: "INSTEAD OF", Event: "INSERT", ForEach: "ROW",
				Body: "BEGIN NULL; END;",
			}},
		},
		{
			name: "aliases, a condition and a declare block with an END IF",
			sql: "CREATE OR REPLACE TRIGGER t_bu BEFORE UPDATE OF b, a ON t\nREFERENCING OLD AS o NEW AS n\n" +
				"FOR EACH ROW WHEN (n.a > 0)\nDECLARE\n  v NUMBER;\nBEGIN\n  IF :n.a > 1 THEN\n    :n.b := 2;\n  END IF;\nEND;\n/\n",
			want: []plsqlTrigger{{
				Name: "t_bu", Table: "t", Timing: "BEFORE", Event: "UPDATE OF b, a", ForEach: "ROW",
				When: "n.a > 0", OldAlias: "o", NewAlias: "n", Replace: true,
				Body: "DECLARE\n  v NUMBER;\nBEGIN\n  IF :n.a > 1 THEN\n    :n.b := 2;\n  END IF;\nEND;",
			}},
		},
		{
			name: "an alias equal to its row's name is none",
			sql:  "CREATE TRIGGER t_bi BEFORE INSERT ON t REFERENCING NEW AS NEW OLD old FOR EACH ROW BEGIN NULL; END;",
			want: []plsqlTrigger{{
				Name: "t_bi", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "BEGIN NULL; END;",
			}},
		},
		{
			name: "created disabled",
			sql:  "CREATE TRIGGER t_ad AFTER DELETE ON t FOR EACH ROW DISABLE BEGIN NULL; END;",
			want: []plsqlTrigger{{
				Name: "t_ad", Table: "t", Timing: "AFTER", Event: "DELETE", ForEach: "ROW", Disabled: true,
				Body: "BEGIN NULL; END;",
			}},
		},
		{
			name: "ENABLE is the default",
			sql:  "CREATE TRIGGER t_ad AFTER DELETE ON t FOR EACH ROW ENABLE BEGIN NULL; END;",
			want: []plsqlTrigger{{
				Name: "t_ad", Table: "t", Timing: "AFTER", Event: "DELETE", ForEach: "ROW", Body: "BEGIN NULL; END;",
			}},
		},
		{
			name: "two units, each ended by a slash",
			sql:  "CREATE TRIGGER a BEFORE INSERT ON t BEGIN NULL; END;\n/\nCREATE TRIGGER b AFTER INSERT ON t BEGIN NULL; END;\n  /  \n",
			want: []plsqlTrigger{
				{Name: "a", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "STATEMENT", Body: "BEGIN NULL; END;"},
				{Name: "b", Table: "t", Timing: "AFTER", Event: "INSERT", ForEach: "STATEMENT", Body: "BEGIN NULL; END;"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parsePLSQLTriggers(c, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// TestParse_PLSQLUnitTerminator_HappyPath skips the slash after a routine too,
// so a script SQL*Plus runs reads the same here.
func TestParse_PLSQLUnitTerminator_HappyPath(t *testing.T) {
	c := qt.New(t)
	sql := "CREATE TABLE t (a NUMBER);\nCREATE OR REPLACE FUNCTION f RETURN NUMBER IS\nBEGIN\n  RETURN 1;\nEND;\n/\nCREATE TABLE u (a NUMBER);\n"
	statements, err := parser.NewParser(sql, parser.WithDialect(platform.Oracle)).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 3)
}

// TestParseCreateTrigger_PLSQL_FailurePath refuses by name each Oracle trigger
// the model does not hold, before reading its body, and refuses a slash that
// does not end a PL/SQL unit, which SQL*Plus would read as running the
// statement before it a second time.
func TestParseCreateTrigger_PLSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a compound trigger",
			sql:     "CREATE TRIGGER c FOR INSERT ON t COMPOUND TRIGGER BEFORE STATEMENT IS BEGIN NULL; END BEFORE STATEMENT; END c;",
			wantErr: `.*trigger c is a compound trigger, which Ptah does not model; keep it out of the schema`,
		},
		{
			name:    "a DDL trigger on the schema",
			sql:     "CREATE TRIGGER d AFTER DDL ON SCHEMA BEGIN NULL; END;",
			wantErr: `.*trigger d fires on the DDL event of a schema or a database, and Ptah models triggers on a table or a view; keep it out of the schema`,
		},
		{
			name:    "a logon trigger on the database",
			sql:     "CREATE TRIGGER l AFTER LOGON ON DATABASE BEGIN NULL; END;",
			wantErr: `.*trigger l fires on the LOGON event of a schema or a database.*`,
		},
		{
			name:    "a trigger on a nested table column",
			sql:     "CREATE TRIGGER n INSTEAD OF INSERT ON NESTED TABLE c OF v BEGIN NULL; END;",
			wantErr: `.*trigger n fires on NESTED, and Ptah models triggers on a table or a view; keep it out of the schema`,
		},
		{
			name:    "a parent row alias",
			sql:     "CREATE TRIGGER p BEFORE INSERT ON t REFERENCING PARENT AS pr FOR EACH ROW BEGIN NULL; END;",
			wantErr: `.*trigger p names a parent row, which only a nested table trigger has, and Ptah does not model one; keep it out of the schema`,
		},
		{
			name:    "an order clause",
			sql:     "CREATE TRIGGER o BEFORE INSERT ON t FOR EACH ROW FOLLOWS other BEGIN NULL; END;",
			wantErr: `.*trigger o states FOLLOWS, which Ptah does not model on Oracle; keep it out of the schema`,
		},
		{
			name:    "a crossedition trigger",
			sql:     "CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW FORWARD CROSSEDITION BEGIN NULL; END;",
			wantErr: `.*trigger x is a crossedition trigger, which Ptah does not model; keep it out of the schema`,
		},
		{
			name:    "a call body",
			sql:     "CREATE TRIGGER k BEFORE INSERT ON t FOR EACH ROW CALL audit_row(:NEW.a)",
			wantErr: `.*trigger k runs a CALL of a routine, and Ptah models a trigger whose body is a PL/SQL block; keep it out of the schema`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := parser.NewParser(test.sql, parser.WithDialect(platform.Oracle)).Parse()
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestParseCreateTrigger_PLSQL_MalformedFailurePath refuses a header the
// grammar does not have, a WHEN that Oracle refuses on an INSTEAD OF trigger
// with ORA-25004, and a slash that ends no PL/SQL unit.
func TestParseCreateTrigger_PLSQL_MalformedFailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a row named twice",
			sql:     "CREATE TRIGGER t_bi BEFORE INSERT ON t REFERENCING OLD AS a OLD AS b FOR EACH ROW BEGIN NULL; END;",
			wantErr: `.*REFERENCING names the OLD row twice`,
		},
		{
			name:    "a WHEN condition on an INSTEAD OF trigger",
			sql:     "CREATE TRIGGER v_ioi INSTEAD OF INSERT ON v FOR EACH ROW WHEN (NEW.id > 0) BEGIN NULL; END;",
			wantErr: `line 1, column 58: trigger v_ioi fires INSTEAD OF and has a WHEN condition; Oracle takes a WHEN only on a BEFORE or AFTER trigger`,
		},
		{
			name:    "a body that is not a block",
			sql:     "CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW NULL;",
			wantErr: `.*expected the trigger body, a PL/SQL block opened by DECLARE or BEGIN`,
		},
		{
			name:    "a slash after a table",
			sql:     "CREATE TABLE t (a NUMBER);\n/\n",
			wantErr: `line 2, column 1: expected SQL keyword, got Operator`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := parser.NewParser(test.sql, parser.WithDialect(platform.Oracle)).Parse()
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}
