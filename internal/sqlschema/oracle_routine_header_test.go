package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// TestToDatabase_ReadsAnOracleRoutineHeader reads the PL/SQL headers `schema
// inspect --format sql` writes, and the forms a hand-written file uses: a
// header without parameters, parameter modes, RETURN without parentheses, a
// return type of several words, AUTHID, DETERMINISTIC, a declaration section,
// and the body's closing name. The body is the text after IS or AS through the
// semicolon after END, which the statement keeps, so the next routine starts
// after it.
func TestToDatabase_ReadsAnOracleRoutineHeader(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "what schema inspect writes for a function",
			sql:  "CREATE OR REPLACE FUNCTION RT(p in number, q in varchar2) RETURN number AUTHID DEFINER IS\nv NUMBER := 1;\nBEGIN\n  RETURN p + v;\nEND;\n",
			want: []string{"RT", "function", "p in number, q in varchar2", "number", "plsql", "DEFINER", "VOLATILE", "v NUMBER := 1;\nBEGIN\n  RETURN p + v;\nEND;"},
		},
		{
			name: "no parameters, DETERMINISTIC and the closing name",
			sql:  "CREATE OR REPLACE FUNCTION RT0 RETURN number DETERMINISTIC AUTHID DEFINER IS\nBEGIN\n  RETURN 1;\nEND rt0;\n",
			want: []string{"RT0", "function", "", "number", "plsql", "DEFINER", "IMMUTABLE", "BEGIN\n  RETURN 1;\nEND rt0;"},
		},
		{
			name: "a procedure with an OUT parameter and the invoker's rights",
			sql:  "CREATE OR REPLACE PROCEDURE PR(p_id in number, p_out out varchar2) AUTHID CURRENT_USER IS\nBEGIN\n  SELECT name INTO p_out FROM t1 WHERE id = p_id;\nEND;\n",
			want: []string{"PR", "procedure", "p_id in number, p_out out varchar2", "", "plsql", "INVOKER", "VOLATILE", "BEGIN\n  SELECT name INTO p_out FROM t1 WHERE id = p_id;\nEND;"},
		},
		{
			name: "a return type of several words, AS and a schema",
			sql:  "CREATE FUNCTION app.ts_of(p IN DATE) RETURN TIMESTAMP WITH TIME ZONE AS BEGIN RETURN p; END;",
			want: []string{"app.ts_of", "function", "p in date", "timestamp with time zone", "plsql", "", "VOLATILE", "BEGIN RETURN p; END;"},
		},
		{
			name: "a nested block and a CASE in the body",
			sql: "CREATE PROCEDURE nest IS\n  n NUMBER;\nBEGIN\n  BEGIN\n    n := CASE WHEN 1 = 1 THEN 1 ELSE 2 END;\n  END;\n" +
				"  IF n = 1 THEN NULL; END IF;\nEND nest;",
			want: []string{"nest", "procedure", "", "", "plsql", "", "VOLATILE",
				"n NUMBER;\nBEGIN\n  BEGIN\n    n := CASE WHEN 1 = 1 THEN 1 ELSE 2 END;\n  END;\n  IF n = 1 THEN NULL; END IF;\nEND nest;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			routines := routinesOf(c, "oracle", test.sql+"\nCREATE TABLE after_routine (id NUMBER);")

			c.Assert(routines, qt.HasLen, 1)
			r := routines[0]
			c.Assert([]string{r.Name, r.Kind, r.Parameters, r.Returns, r.Language, r.Security, r.Volatility, r.Body}, qt.DeepEquals, test.want)
		})
	}
}

// TestToDatabase_ReadsAnOracleRoutineHeader_FailurePath refuses, by name, a
// header clause the model has no place for: kept without it, the routine
// would be one the author did not write.
func TestToDatabase_ReadsAnOracleRoutineHeader_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a clause alone",
			sql:     "CREATE FUNCTION f RETURN NUMBER PARALLEL_ENABLE IS BEGIN RETURN 1; END;",
			wantErr: `.*the oracle function f states PARALLEL_ENABLE, which Ptah can neither write nor compare back.*`,
		},
		{
			name:    "a clause with an argument list",
			sql:     "CREATE FUNCTION f RETURN NUMBER ACCESSIBLE BY (pkg) IS BEGIN RETURN 1; END;",
			wantErr: `.*the oracle function f states ACCESSIBLE BY \(pkg\), which Ptah can neither write nor compare back.*`,
		},
		{
			name:    "a clause after one the model holds",
			sql:     "CREATE FUNCTION f RETURN NUMBER AUTHID DEFINER RESULT_CACHE IS BEGIN RETURN 1; END;",
			wantErr: `.*the oracle function f states RESULT_CACHE, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parser.NewParser(test.sql, parser.WithDialect("oracle")).Parse()
			c.Assert(err, qt.IsNil)

			database, err := sqlschema.ToDatabase(statements, "oracle")

			c.Assert(err, qt.ErrorIs, sqlschema.ErrUnmodeledStatement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Functions, qt.HasLen, 0)
		})
	}
}

// TestParse_AnOracleRoutineHeader_FailurePath refuses a header the server
// refuses, at the place it goes wrong, rather than reading it as something
// else.
func TestParse_AnOracleRoutineHeader_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a procedure with a return type",
			sql:     "CREATE PROCEDURE p RETURN NUMBER IS BEGIN NULL; END;",
			wantErr: `line 1, column 20: a procedure has no RETURN type`,
		},
		{
			name:    "a function without a return type",
			sql:     "CREATE FUNCTION f IS BEGIN RETURN 1; END;",
			wantErr: `line 1, column 19: expected RETURN, got IS`,
		},
		{
			name:    "AUTHID twice",
			sql:     "CREATE FUNCTION f RETURN NUMBER AUTHID DEFINER AUTHID CURRENT_USER IS BEGIN RETURN 1; END;",
			wantErr: `.*the function states AUTHID more than once`,
		},
		{
			name:    "an AUTHID Oracle does not have",
			sql:     "CREATE FUNCTION f RETURN NUMBER AUTHID OWNER IS BEGIN RETURN 1; END;",
			wantErr: `.*expected AUTHID DEFINER or AUTHID CURRENT_USER, got AUTHID OWNER`,
		},
		{
			name:    "a body that never ends",
			sql:     "CREATE PROCEDURE p IS BEGIN NULL;",
			wantErr: `.*unterminated CREATE routine body`,
		},
		{
			name:    "CREATE PROC, which Oracle does not have",
			sql:     "CREATE PROC p AS BEGIN NULL; END;",
			wantErr: `.*unsupported CREATE target: PROC`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect("oracle")).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
