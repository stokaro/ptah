package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// TestRenderCreateTrigger_Oracle_HappyPath writes each part of an Oracle
// trigger in the order the grammar fixes, and a status change as an ALTER
// TRIGGER that keeps the body the server holds.
func TestRenderCreateTrigger_Oracle_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		node *ast.CreateTriggerNode
		want string
	}{
		{
			name: "aliases, a disabled row trigger and a condition",
			node: ast.NewCreateTrigger("t_bu", "t").SetTiming("BEFORE").SetEvent("UPDATE OF b, a").SetForEach("ROW").
				SetRowAliases("o", "n").SetDisabled(true).SetWhen("n.a > 0").SetBody("BEGIN :n.b := 1; END;"),
			want: "CREATE TRIGGER t_bu BEFORE UPDATE OF b, a ON t\nREFERENCING OLD AS o NEW AS n\nFOR EACH ROW\nDISABLE\n" +
				"WHEN (n.a > 0)\nBEGIN :n.b := 1; END;\n",
		},
		{
			name: "a statement trigger writes no FOR EACH ROW",
			node: ast.NewCreateTrigger("t_as", "t").SetTiming("AFTER").SetEvent("INSERT OR DELETE").SetForEach("STATEMENT").
				SetBody("BEGIN NULL; END;"),
			want: "CREATE TRIGGER t_as AFTER INSERT OR DELETE ON t\nBEGIN NULL; END;\n",
		},
		{
			name: "the body gets the semicolon its END needs",
			node: ast.NewCreateTrigger("t_bi", "t").SetTiming("BEFORE").SetEvent("INSERT").SetForEach("ROW").
				SetBody("BEGIN NULL; END"),
			want: "CREATE TRIGGER t_bi BEFORE INSERT ON t\nFOR EACH ROW\nBEGIN NULL; END;\n",
		},
		{
			name: "an instead of trigger on a view",
			node: ast.NewCreateTrigger("v_io", "v").SetTiming("INSTEAD OF").SetEvent("INSERT").SetForEach("ROW").
				SetBody("BEGIN NULL; END;"),
			want: "CREATE TRIGGER v_io INSTEAD OF INSERT ON v\nFOR EACH ROW\nBEGIN NULL; END;\n",
		},
		{
			name: "a status change enables",
			node: ast.NewCreateTrigger("t_ad", "t").SetTiming("AFTER").SetEvent("DELETE").SetBody("BEGIN NULL; END;").SetStatusOnly(),
			want: "ALTER TRIGGER t_ad ENABLE;\n",
		},
		{
			name: "a status change disables",
			node: ast.NewCreateTrigger("t_ad", "t").SetTiming("AFTER").SetEvent("DELETE").SetBody("BEGIN NULL; END;").
				SetDisabled(true).SetStatusOnly(),
			want: "ALTER TRIGGER t_ad DISABLE;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(platform.Oracle, test.node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

// TestRenderCreateTrigger_Oracle_FailurePath refuses by name a trigger Ptah
// does not model on Oracle and a clause Oracle refuses on a statement trigger
// or an INSTEAD OF trigger, rather than sending a statement the server answers
// with an error or creates as a different program.
func TestRenderCreateTrigger_Oracle_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		node    *ast.CreateTriggerNode
		wantErr string
	}{
		{
			name:    "a compound trigger",
			node:    ast.NewCreateTrigger("c", "t").SetTiming("FOR").SetEvent("INSERT").SetBody("COMPOUND TRIGGER END c;"),
			wantErr: `.*trigger "c" fires "FOR"; Ptah models Oracle triggers that fire BEFORE, AFTER or INSTEAD OF a statement on a table or a view, and no compound trigger`,
		},
		{
			name:    "a system event",
			node:    ast.NewCreateTrigger("l", "t").SetTiming("AFTER").SetEvent("LOGON").SetBody("BEGIN NULL; END;"),
			wantErr: `.*trigger "l" fires on LOGON; Ptah models Oracle triggers on INSERT, UPDATE and DELETE of a table or a view, and no schema, database or system event trigger`,
		},
		{
			name:    "an instead of trigger for each statement",
			node:    ast.NewCreateTrigger("v_io", "v").SetTiming("INSTEAD OF").SetEvent("INSERT").SetForEach("STATEMENT").SetBody("BEGIN NULL; END;"),
			wantErr: `.*trigger "v_io" fires INSTEAD OF for each statement; Oracle runs an INSTEAD OF trigger for each row`,
		},
		{
			name: "a WHEN condition on an instead of trigger",
			node: ast.NewCreateTrigger("v_iw", "v").SetTiming("INSTEAD OF").SetEvent("INSERT").SetForEach("ROW").
				SetWhen("NEW.id > 0").SetBody("BEGIN NULL; END;"),
			wantErr: `.*trigger "v_iw" has a WHEN condition and fires INSTEAD OF; Oracle takes a WHEN only on a BEFORE or AFTER trigger`,
		},
		{
			name: "row aliases on a statement trigger",
			node: ast.NewCreateTrigger("t_as", "t").SetTiming("AFTER").SetEvent("INSERT").SetForEach("STATEMENT").
				SetRowAliases("o", "").SetBody("BEGIN NULL; END;"),
			wantErr: `.*trigger "t_as" names row aliases and fires for each statement; Oracle takes REFERENCING only on a row trigger`,
		},
		{
			name:    "no body",
			node:    ast.NewCreateTrigger("t_bi", "t").SetTiming("BEFORE").SetEvent("INSERT").SetForEach("ROW"),
			wantErr: `.*trigger "t_bi" has no body; an Oracle trigger runs a PL/SQL block`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(platform.Oracle, test.node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

// TestRenderCreateTrigger_OracleOnlyParts_FailurePath refuses row aliases and
// a status on every other target that renders triggers: rendered without them
// the trigger would fire where the declaration says it does not, or read its
// rows under names its body does not use.
func TestRenderCreateTrigger_OracleOnlyParts_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		node    *ast.CreateTriggerNode
		wantErr string
	}{
		{
			name:    "postgres row aliases",
			dialect: platform.Postgres,
			node: ast.NewCreateTrigger("t", "x").SetTiming("BEFORE").SetEvent("UPDATE").SetForEach("ROW").
				SetRowAliases("o", "n").SetFunctionName("f"),
			wantErr: `.*trigger "t" names Oracle row aliases or a trigger status, which Ptah does not render for PostgreSQL`,
		},
		{
			name:    "mysql disabled",
			dialect: platform.MySQL,
			node: ast.NewCreateTrigger("t", "x").SetTiming("BEFORE").SetEvent("UPDATE").SetForEach("ROW").
				SetDisabled(true).SetBody("BEGIN END"),
			wantErr: `.*names Oracle row aliases or a trigger status, which have no trigger here.*`,
		},
		{
			name:    "sqlite row aliases",
			dialect: platform.SQLite,
			node: ast.NewCreateTrigger("t", "x").SetTiming("BEFORE").SetEvent("UPDATE").SetForEach("ROW").
				SetRowAliases("", "n").SetBody("BEGIN SELECT 1; END"),
			wantErr: `.*trigger "t" names Oracle row aliases or a trigger status, which SQLite does not have`,
		},
		{
			name:    "sql server status change",
			dialect: platform.SQLServer,
			node: ast.NewCreateTrigger("t", "x").SetTiming("AFTER").SetEvent("UPDATE").SetForEach("STATEMENT").
				SetBody("BEGIN SET NOCOUNT ON; END").SetStatusOnly(),
			wantErr: `.*trigger "t" names Oracle row aliases or a trigger status, which Ptah does not render for SQL Server`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(test.dialect, test.node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
