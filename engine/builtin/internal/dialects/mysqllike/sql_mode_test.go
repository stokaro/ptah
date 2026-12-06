package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
)

// The statements a routine or a trigger that carries a sql_mode is written
// between.
const (
	saveMode    = "SET @ptah_sql_mode = @@SESSION.sql_mode;\n"
	restoreMode = "SET SESSION sql_mode = @ptah_sql_mode;\n"
)

// TestVisitNode_SQLModeHappyPath writes a routine and a trigger that carry a
// sql_mode between the statements that save the session's mode, set the
// carried one and set the session's again, as mysqldump writes them. The mode
// is written as the server stores it, and without the modes that decide only
// how the server reads the text. A node that carries none is written alone.
func TestVisitNode_SQLModeHappyPath(t *testing.T) {
	const (
		function = "CREATE FUNCTION `f`() RETURNS tinyint DETERMINISTIC RETURN 200;\n"
		trigger  = "CREATE TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.n = 1;\n"
	)
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{name: "a function", node: modeFunction(new("NO_ENGINE_SUBSTITUTION")),
			want: saveMode + "SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';\n" + function + restoreMode},
		{name: "a function with no mode", node: modeFunction(new("")),
			want: saveMode + "SET SESSION sql_mode = '';\n" + function + restoreMode},
		{name: "a function in lower case with a reading mode", node: modeFunction(new("ansi_quotes, no_engine_substitution")),
			want: saveMode + "SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';\n" + function + restoreMode},
		{name: "a function that carries none", node: modeFunction(nil), want: function},
		{name: "a trigger", node: modeTrigger(new("STRICT_ALL_TABLES,NO_ZERO_DATE")),
			want: saveMode + "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE';\n" + trigger + restoreMode},
		{name: "a trigger that carries none", node: modeTrigger(nil), want: trigger},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer("mysql")

			c.Assert(r.VisitNode(test.node), qt.IsNil)
			c.Assert(r.Output(), qt.Equals, test.want)
		})
	}
}

// TestVisitNode_SQLModeFailurePath refuses a mode no object can be created
// under, before anything of the object is written: a name no mode has, which
// a quote in it would also break out of the literal, and a mode that changes
// how the server reads a body, which the reader refuses to read back.
func TestVisitNode_SQLModeFailurePath(t *testing.T) {
	tests := []struct {
		name    string
		node    ast.Node
		wantErr string
	}{
		{name: "a function with a quote", node: modeFunction(new("NO_ENGINE_SUBSTITUTION'; DROP TABLE t; --")),
			wantErr: `function f: sql_mode "NO_ENGINE_SUBSTITUTION'; DROP TABLE t; --" names "NO_ENGINE_SUBSTITUTION'; DROP TABLE t; --", which is not a mode: .*`},
		{name: "a function under PIPES_AS_CONCAT", node: modeFunction(new("PIPES_AS_CONCAT")),
			wantErr: `function f: sql_mode "PIPES_AS_CONCAT" includes PIPES_AS_CONCAT, which changes how the server reads a body; .*`},
		{name: "a trigger under ORACLE", node: modeTrigger(new("ORACLE")),
			wantErr: `trigger trg: sql_mode "ORACLE" includes ORACLE, which changes how the server reads a body; .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer("mariadb")

			err := r.VisitNode(test.node)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorAs, new(*ptaherr.RenderError))
			c.Assert(r.Output(), qt.Equals, "")
		})
	}
}

// modeFunction is a function that carries mode.
func modeFunction(mode *string) *ast.CreateFunctionNode {
	return ast.NewCreateFunction("f").SetReturns("tinyint").SetVolatility("IMMUTABLE").SetBody("RETURN 200").SetSQLMode(mode)
}

// modeTrigger is a trigger that carries mode.
func modeTrigger(mode *string) *ast.CreateTriggerNode {
	return ast.NewCreateTrigger("trg", "t").SetTiming("BEFORE").SetEvent("INSERT").SetBody("SET NEW.n = 1").SetSQLMode(mode)
}
