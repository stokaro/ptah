package oraclecompile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/oraclecompile"
)

func TestCreated_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      oraclecompile.Unit
	}{
		{
			name:      "function as Ptah renders it",
			statement: "CREATE OR REPLACE FUNCTION syn_f(p IN odcinumberlist) RETURN odcinumberlist IS BEGIN RETURN p; END;",
			want:      oraclecompile.Unit{Kind: "FUNCTION", Name: "SYN_F"},
		},
		{
			name:      "qualified procedure",
			statement: "CREATE OR REPLACE PROCEDURE app.rp AUTHID DEFINER IS\nBEGIN\n  NULL;\nEND;",
			want:      oraclecompile.Unit{Kind: "PROCEDURE", Schema: "APP", Name: "RP"},
		},
		{
			name:      "quoted names keep their case",
			statement: `CREATE FUNCTION "App"."Total" RETURN NUMBER IS BEGIN RETURN 1; END;`,
			want:      oraclecompile.Unit{Kind: "FUNCTION", Schema: "App", Name: "Total"},
		},
		{
			name:      "doubled quote inside a quoted name",
			statement: `CREATE PROCEDURE "a""b" IS BEGIN NULL; END;`,
			want:      oraclecompile.Unit{Kind: "PROCEDURE", Name: `a"b`},
		},
		{
			name:      "package specification",
			statement: "create or replace editionable package pkg as procedure p; end;",
			want:      oraclecompile.Unit{Kind: "PACKAGE", Name: "PKG"},
		},
		{
			name:      "package body",
			statement: "CREATE OR REPLACE PACKAGE BODY pkg AS PROCEDURE p IS BEGIN NULL; END; END;",
			want:      oraclecompile.Unit{Kind: "PACKAGE BODY", Name: "PKG"},
		},
		{
			name:      "type body",
			statement: "CREATE OR REPLACE NONEDITIONABLE TYPE BODY point AS MEMBER FUNCTION x RETURN NUMBER IS BEGIN RETURN 1; END; END;",
			want:      oraclecompile.Unit{Kind: "TYPE BODY", Name: "POINT"},
		},
		{
			name:      "a type named body",
			statement: "CREATE TYPE body AS OBJECT (n NUMBER);",
			want:      oraclecompile.Unit{Kind: "TYPE", Name: "BODY"},
		},
		{
			name:      "type behind an existence guard",
			statement: "CREATE TYPE IF NOT EXISTS point AS OBJECT (x NUMBER);",
			want:      oraclecompile.Unit{Kind: "TYPE", Name: "POINT"},
		},
		{
			name:      "trigger",
			statement: "CREATE OR REPLACE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW BEGIN NULL; END;",
			want:      oraclecompile.Unit{Kind: "TRIGGER", Name: "TRG"},
		},
		{
			name:      "forced view",
			statement: "CREATE OR REPLACE FORCE EDITIONING VIEW v AS SELECT * FROM missing",
			want:      oraclecompile.Unit{Kind: "VIEW", Name: "V"},
		},
		{
			name:      "comments before and inside the header",
			statement: "-- the routine\n/* header */ CREATE /* x */ OR REPLACE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;",
			want:      oraclecompile.Unit{Kind: "FUNCTION", Name: "F"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := oraclecompile.Created(tc.statement)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, tc.want)
		})
	}
}

func TestCreated_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "table", statement: "CREATE TABLE t (id NUMBER)"},
		{name: "synonym", statement: "CREATE OR REPLACE SYNONYM s FOR t"},
		{name: "index", statement: "CREATE INDEX i ON t (id)"},
		{name: "drop of a function", statement: "DROP FUNCTION f"},
		{name: "anonymous block", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;'; END;"},
		{name: "create in a comment", statement: "-- CREATE FUNCTION f\nSELECT 1 FROM dual"},
		{name: "header without a name", statement: "CREATE OR REPLACE FUNCTION"},
		{name: "empty", statement: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := oraclecompile.Created(tc.statement)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, oraclecompile.Unit{})
		})
	}
}

func TestErrorsQuery_LooksAnUnqualifiedUnitUpInTheCurrentSchema(t *testing.T) {
	c := qt.New(t)
	query, args := oraclecompile.ErrorsQuery(oraclecompile.Unit{Kind: "PACKAGE BODY", Name: "PKG"})
	c.Assert(query, qt.Equals, `SELECT line, position, text
FROM all_errors
WHERE name = :1 AND type = :2 AND owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND attribute = 'ERROR'
ORDER BY sequence
FETCH FIRST 5 ROWS ONLY`)
	c.Assert(args, qt.DeepEquals, []any{"PKG", "PACKAGE BODY"})
}

func TestErrorsQuery_BindsTheOwnerAStatementNames(t *testing.T) {
	c := qt.New(t)
	query, args := oraclecompile.ErrorsQuery(oraclecompile.Unit{Kind: "FUNCTION", Schema: "APP", Name: "F"})
	c.Assert(query, qt.Equals, `SELECT line, position, text
FROM all_errors
WHERE name = :1 AND type = :2 AND owner = :3 AND attribute = 'ERROR'
ORDER BY sequence
FETCH FIRST 5 ROWS ONLY`)
	c.Assert(args, qt.DeepEquals, []any{"F", "FUNCTION", "APP"})
}

func TestUnitError_NamesTheUnitAndEachError(t *testing.T) {
	c := qt.New(t)
	err := &oraclecompile.UnitError{
		Unit: oraclecompile.Unit{Kind: "FUNCTION", Schema: "APP", Name: "SYN_F"},
		Errors: []oraclecompile.CompileError{
			{Line: 1, Position: 21, Text: "PLS-00201: identifier 'ODCINUMBERLIST' must be declared\n"},
			{Line: 0, Position: 0, Text: "PL/SQL: Compilation unit analysis terminated"},
		},
	}
	c.Assert(err.Error(), qt.Equals, "FUNCTION APP.SYN_F was created with compilation errors and is INVALID\n"+
		"  line 1, column 21: PLS-00201: identifier 'ODCINUMBERLIST' must be declared\n"+
		"  line 0, column 0: PL/SQL: Compilation unit analysis terminated")
}

func TestCompileStatement_CompilesEachUnitKindWithItsStoredSettings(t *testing.T) {
	tests := []struct {
		unit oraclecompile.Unit
		want string
	}{
		{unit: oraclecompile.Unit{Kind: "FUNCTION", Schema: "APP", Name: "A_CALLER"},
			want: `ALTER FUNCTION "APP"."A_CALLER" COMPILE REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "PROCEDURE", Schema: "App", Name: `a"b`},
			want: `ALTER PROCEDURE "App"."a""b" COMPILE REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "PACKAGE", Schema: "APP", Name: "PKG"},
			want: `ALTER PACKAGE "APP"."PKG" COMPILE REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "PACKAGE BODY", Schema: "APP", Name: "PKG"},
			want: `ALTER PACKAGE "APP"."PKG" COMPILE BODY REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "TYPE BODY", Schema: "APP", Name: "POINT"},
			want: `ALTER TYPE "APP"."POINT" COMPILE BODY REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "TRIGGER", Schema: "APP", Name: "T_BI"},
			want: `ALTER TRIGGER "APP"."T_BI" COMPILE REUSE SETTINGS`},
		{unit: oraclecompile.Unit{Kind: "VIEW", Schema: "APP", Name: "V"},
			want: `ALTER VIEW "APP"."V" COMPILE`},
		{unit: oraclecompile.Unit{Kind: "FUNCTION", Name: "F"},
			want: `ALTER FUNCTION "F" COMPILE REUSE SETTINGS`},
	}
	for _, tc := range tests {
		t.Run(tc.unit.String(), func(t *testing.T) {
			c := qt.New(t)

			c.Assert(oraclecompile.CompileStatement(tc.unit), qt.Equals, tc.want)
		})
	}
}

func TestStatusQuery_ReadsTheUnitByOwnerNameAndKind(t *testing.T) {
	c := qt.New(t)

	query, args := oraclecompile.StatusQuery(oraclecompile.Unit{Kind: "PACKAGE BODY", Schema: "APP", Name: "PKG"})

	c.Assert(query, qt.Equals, "SELECT status FROM all_objects WHERE owner = :1 AND object_name = :2 AND object_type = :3")
	c.Assert(args, qt.DeepEquals, []any{"APP", "PKG", "PACKAGE BODY"})
}
