package sqlutil_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_KeepsAnOraclePLSQLRoutineWhole pins the boundary a
// PL/SQL body needs, and the declaration section is the case that decides it.
//
// The header of `FUNCTION f RETURN NUMBER IS x NUMBER := 0; BEGIN ... END;`
// ends at IS, and what follows the semicolon after the declaration is still the
// same statement. Waiting for BEGIN split that routine into four fragments,
// each of which the server refuses on its own.
//
// The trigger row is here because it is the shape that already worked: a
// trigger header carries no IS, its body is opened by BEGIN, and it must keep
// splitting the way it did before Oracle routines were rendered at all.
func TestSplitStatementsWithComments_KeepsAnOraclePLSQLRoutineWhole(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a function whose body starts at BEGIN",
			sql:  "CREATE OR REPLACE FUNCTION f(p IN NUMBER) RETURN NUMBER IS\nBEGIN\n  RETURN p * 2;\nEND;",
			want: []string{"CREATE OR REPLACE FUNCTION f(p IN NUMBER) RETURN NUMBER IS\nBEGIN\n  RETURN p * 2;\nEND;"},
		},
		{
			name: "a function with a declaration section",
			sql:  "CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  x NUMBER := 0;\nBEGIN\n  RETURN x;\nEND;",
			want: []string{"CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  x NUMBER := 0;\nBEGIN\n  RETURN x;\nEND;"},
		},
		{
			name: "a procedure",
			sql:  "CREATE OR REPLACE PROCEDURE p(a IN NUMBER) IS\nBEGIN\n  NULL;\nEND;",
			want: []string{"CREATE OR REPLACE PROCEDURE p(a IN NUMBER) IS\nBEGIN\n  NULL;\nEND;"},
		},
		{
			name: "a body carrying END IF, which does not close the routine",
			sql: "CREATE OR REPLACE FUNCTION f(p IN NUMBER) RETURN NUMBER IS\nBEGIN\n" +
				"  IF p > 0 THEN\n    RETURN 1;\n  END IF;\n  RETURN 0;\nEND;",
			want: []string{"CREATE OR REPLACE FUNCTION f(p IN NUMBER) RETURN NUMBER IS\nBEGIN\n" +
				"  IF p > 0 THEN\n    RETURN 1;\n  END IF;\n  RETURN 0;\nEND;"},
		},
		{
			name: "a nested block, whose END does not close the routine either",
			sql: "CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\nBEGIN\n  BEGIN\n    NULL;\n  END;\n" +
				"  RETURN 1;\nEND;",
			want: []string{"CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\nBEGIN\n  BEGIN\n    NULL;\n  END;\n" +
				"  RETURN 1;\nEND;"},
		},
		{
			name: "the statement after a routine is its own",
			sql: "CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  x NUMBER := 0;\nBEGIN\n  RETURN x;\nEND;\n" +
				"DROP FUNCTION g;",
			want: []string{
				"CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  x NUMBER := 0;\nBEGIN\n  RETURN x;\nEND;",
				"DROP FUNCTION g",
			},
		},
		{
			// A trigger keeps its terminator for the same reason a function
			// does, and it reaches the body through BEGIN rather than through
			// IS. Measured on 23.26.2.0.0: a trigger created without the
			// semicolon after END is INVALID, the driver reports nothing, and
			// USER_TRIGGERS reports it ENABLED -- so nothing downstream sees
			// that it will never fire.
			name: "a trigger, whose body is opened by BEGIN",
			sql: "CREATE TRIGGER t BEFORE INSERT ON items FOR EACH ROW\nBEGIN\n" +
				"  :NEW.n := 1;\nEND;",
			want: []string{"CREATE TRIGGER t BEFORE INSERT ON items FOR EACH ROW\nBEGIN\n  :NEW.n := 1;\nEND;"},
		},
		{
			// A trigger header carries a standalone AS of its own, in
			// REFERENCING, and it opens nothing. A CALL body has no BEGIN and
			// no END, so a rule that treated that AS as the body opener would
			// keep every semicolon after it and swallow the rest of the file.
			name: "a trigger whose REFERENCING clause carries AS, with a CALL body",
			sql: "CREATE TRIGGER t AFTER INSERT ON items REFERENCING NEW AS n FOR EACH ROW " +
				"CALL log_it();\nDROP TABLE audit;",
			want: []string{
				"CREATE TRIGGER t AFTER INSERT ON items REFERENCING NEW AS n FOR EACH ROW CALL log_it()",
				"DROP TABLE audit",
			},
		},
		{
			name: "an ordinary statement pair still splits",
			sql:  "CREATE TABLE t (id NUMBER);\nCREATE INDEX i ON t (id);",
			want: []string{"CREATE TABLE t (id NUMBER)", "CREATE INDEX i ON t (id)"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_TheOracleRoutineOpenerIsOracleOnly is the control the
// test above needs.
//
// IS and AS open a body in PL/SQL and not in the other dialects this splitter
// serves. A rule applied everywhere would swallow the statements after any
// `CREATE FUNCTION ... AS` on a target where that is not a body opener, and the
// evidence would be a migration that stopped applying half its file.
func TestSplitStatementsWithComments_TheOracleRoutineOpenerIsOracleOnly(t *testing.T) {
	// `AS` here opens nothing in PostgreSQL: the body is quoted, and the
	// statements after it are separate.
	const sql = "CREATE FUNCTION f() RETURNS integer AS $$ SELECT 1 $$ LANGUAGE sql;\nDROP TABLE t;"

	c := qt.New(t)
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(sql, platform.Postgres), qt.HasLen, 2)
}

// TestSplitStatementsWithComments_KeepsAnOraclePLSQLUnitWhole pins the units whose body
// holds blocks of its own. A package body declares subprograms, each opening
// and closing a block, and ends at the END of the package; split at the END of
// its first subprogram, the server receives a package body cut in half and
// statements it refuses. A package specification and a package body without an
// initialization section have no BEGIN at all.
func TestSplitStatementsWithComments_KeepsAnOraclePLSQLUnitWhole(t *testing.T) {
	const spec = "CREATE OR REPLACE PACKAGE pkg AS\n  PROCEDURE run;\n  FUNCTION f RETURN NUMBER;\nEND pkg;"
	const body = "CREATE OR REPLACE PACKAGE BODY pkg AS\n  PROCEDURE run IS\n  BEGIN\n    NULL;\n  END run;\n" +
		"  FUNCTION f RETURN NUMBER IS\n    x NUMBER := 0;\n  BEGIN\n    IF x > 0 THEN\n      RETURN 1;\n    END IF;\n" +
		"    RETURN x;\n  END f;\nEND pkg;"
	const initialized = "CREATE PACKAGE BODY pkg IS\n  n NUMBER;\n  PROCEDURE run IS\n  BEGIN\n    NULL;\n  END;\n" +
		"BEGIN\n  n := 1;\nEND;"
	const typeBody = "CREATE OR REPLACE TYPE BODY point AS\n" +
		"  CONSTRUCTOR FUNCTION point(x NUMBER) RETURN SELF AS RESULT IS\n  BEGIN\n    SELF.x := x;\n    RETURN;\n  END;\n" +
		"  MEMBER FUNCTION norm RETURN NUMBER IS\n  BEGIN\n    RETURN CASE WHEN x < 0 THEN -x ELSE x END;\n  END;\nEND;"
	const nested = "CREATE PROCEDURE p IS\n  PROCEDURE inner IS\n  BEGIN\n    NULL;\n  END inner;\nBEGIN\n  inner;\nEND p;"
	const declared = "CREATE TRIGGER t BEFORE INSERT ON items FOR EACH ROW\nDECLARE\n  v NUMBER := 1;\n" +
		"BEGIN\n  :NEW.n := v;\nEND;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a package specification", sql: spec + "\nDROP TABLE t;", want: []string{spec, "DROP TABLE t"}},
		{name: "a package body", sql: body + "\nDROP TABLE t;", want: []string{body, "DROP TABLE t"}},
		{name: "a package body with an initialization section", sql: initialized + "\nDROP TABLE t;",
			want: []string{initialized, "DROP TABLE t"}},
		{name: "a type body with a constructor", sql: typeBody + "\nDROP TABLE t;", want: []string{typeBody, "DROP TABLE t"}},
		{name: "a procedure declaring a procedure", sql: nested + "\nDROP TABLE t;", want: []string{nested, "DROP TABLE t"}},
		{name: "a trigger with a declaration section", sql: declared + "\nDROP TABLE t;", want: []string{declared, "DROP TABLE t"}},
		{
			name: "a type specification, whose AS opens no body",
			sql:  "CREATE TYPE point AS OBJECT (x NUMBER, y NUMBER);\nDROP TABLE t;",
			want: []string{"CREATE TYPE point AS OBJECT (x NUMBER, y NUMBER)", "DROP TABLE t"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_OracleTerminatorLine reads a line holding only `/`
// as SQL*Plus and SQLcl do: it ends the statement before it and is sent
// nowhere. Sent as a statement of its own, it answers ORA-00900 after the
// block before it has been created, and the migration stops halfway.
func TestSplitStatementsWithComments_OracleTerminatorLine(t *testing.T) {
	const procedure = "CREATE OR REPLACE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;"
	const pkg = "CREATE OR REPLACE PACKAGE BODY pkg AS\n  PROCEDURE run IS\n  BEGIN\n    NULL;\n  END run;\nEND pkg;"
	const trigger = "CREATE OR REPLACE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW\nBEGIN\n  :new.v := 1;\nEND;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "after a procedure, a package body and a trigger",
			sql:  procedure + "\n/\n\n" + pkg + "\n/\n" + trigger + "\n  /  \nDROP TABLE t;\n",
			want: []string{procedure, pkg, trigger, "DROP TABLE t"},
		},
		{
			name: "after a statement no semicolon ended",
			sql:  "CREATE TYPE point AS OBJECT (x NUMBER)\n/\nDROP TABLE t;",
			want: []string{"CREATE TYPE point AS OBJECT (x NUMBER)", "DROP TABLE t"},
		},
		{
			name: "inside a block it would otherwise keep open",
			sql:  "CREATE PROCEDURE p AS\nBEGIN\n  NULL;\n/\nDROP TABLE t;",
			want: []string{"CREATE PROCEDURE p AS\nBEGIN\n  NULL;", "DROP TABLE t"},
		},
		{
			name: "at the end of the file without a line break",
			sql:  procedure + "\n/",
			want: []string{procedure},
		},
		{
			name: "a division is not a terminator line",
			sql:  "SELECT 4 / 2 FROM dual;\nSELECT 4\n/ 2 FROM dual;",
			want: []string{"SELECT 4 / 2 FROM dual", "SELECT 4\n/ 2 FROM dual"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_TerminatorLineIsOracleOnly is the control: a dialect
// whose descriptor declares no terminator line keeps a `/` line in the
// statement, where its server reads it as a division.
func TestSplitStatementsWithComments_TerminatorLineIsOracleOnly(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect("SELECT 4\n/\n2;", platform.Postgres), qt.DeepEquals,
		[]string{"SELECT 4\n/\n2"})
}

// TestSplitSourceStatements_OracleTerminatorLine cuts the source text where
// the executable split cuts it, so a statement's position names the same
// statement in both lists. A statement the terminator line ended has no
// semicolon of its own.
func TestSplitSourceStatements_OracleTerminatorLine(t *testing.T) {
	c := qt.New(t)
	const procedure = "CREATE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;"

	got := sqlutil.SplitSourceStatements(procedure+"\n/\nCREATE TYPE point AS OBJECT (x NUMBER)\n/\nDROP TABLE t;\n", platform.Oracle)

	c.Assert(got, qt.DeepEquals, []sqlutil.SourceStatement{
		{Text: procedure, Terminated: true},
		{Text: "CREATE TYPE point AS OBJECT (x NUMBER)\n"},
		{Text: "DROP TABLE t;", Terminated: true},
	})
}

// TestSplitStatementsWithComments_EndsEveryOraclePLSQLShape cuts the shapes whose IS or
// AS, BEFORE or END is not what it first looks like, each followed by a
// statement that must stay its own. Kept in the unit, that statement is
// compiled as part of it: the server reports the unit created, leaves it
// INVALID, and the statement never runs.
//
// A call spec's IS or AS starts LANGUAGE JAVA, LANGUAGE C, EXTERNAL or an MLE
// module and opens no block, and the call spec keeps its semicolon, without
// which Oracle creates it INVALID. The AS of CAST and the IS of IS NULL in a
// parameter's default open nothing, nor does the AS of RETURN SELF AS RESULT.
// A forward declaration, a RESULT_CACHE or PIPELINED function, a PRAGMA and a
// conditional compilation directive leave the blocks as they were. A compound
// trigger's timing points open blocks of their own, closed by END and the
// timing point.
func TestSplitStatementsWithComments_EndsEveryOraclePLSQLShape(t *testing.T) {
	const callSpecBody = "CREATE OR REPLACE PACKAGE BODY pj AS FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int'; " +
		"PROCEDURE b IS BEGIN NULL; END; END pj;"
	const javaFunction = "CREATE OR REPLACE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int';"
	const externalProcedure = "CREATE PROCEDURE ep(n BINARY_INTEGER) AS EXTERNAL LIBRARY cs_lib NAME \"ep\";"
	const cFunction = "CREATE FUNCTION cf RETURN BINARY_INTEGER IS LANGUAGE C NAME \"cf\" LIBRARY cs_lib;"
	const mleFunction = "CREATE FUNCTION mf(n NUMBER) RETURN NUMBER AS MLE MODULE m SIGNATURE 'f(number)';"
	const defaults = "CREATE PACKAGE ps AS\n  FUNCTION cd(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER;\n" +
		"  PROCEDURE pn(b BOOLEAN DEFAULT (SYSDATE IS NULL));\nEND ps;"
	const declarations = "CREATE OR REPLACE PACKAGE BODY pd AS\n" +
		"  PROCEDURE later;\n" +
		"  FUNCTION cached(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER RESULT_CACHE;\n" +
		"  FUNCTION nums RETURN num_tab PIPELINED IS\n  BEGIN\n    PIPE ROW (1);\n    RETURN;\n  END;\n" +
		"  FUNCTION cached(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER RESULT_CACHE IS\n    PRAGMA AUTONOMOUS_TRANSACTION;\n" +
		"  BEGIN\n    RETURN p;\n  END;\n" +
		"  FUNCTION viajava RETURN NUMBER AS LANGUAGE JAVA NAME 'X.h() return int';\n" +
		"  PROCEDURE later IS\n  BEGIN\n    $IF DBMS_DB_VERSION.VER_LE_19 $THEN NULL; $ELSE NULL; $END\n  END later;\n" +
		"END pd;"
	const constructorBody = "CREATE TYPE BODY pt AS\n  CONSTRUCTOR FUNCTION pt(n NUMBER) RETURN SELF AS RESULT AS LANGUAGE JAVA NAME 'X.pt(int)';\n" +
		"  MEMBER FUNCTION twice RETURN NUMBER IS\n  BEGIN\n    RETURN n * 2;\n  END;\nEND;"
	const compound = "CREATE OR REPLACE TRIGGER trg FOR INSERT ON t COMPOUND TRIGGER\n  n NUMBER := 0;\n" +
		"  BEFORE STATEMENT IS\n  BEGIN\n    n := 0;\n  END BEFORE STATEMENT;\n" +
		"  AFTER EACH ROW IS\n  BEGIN\n    n := n + 1;\n  END AFTER EACH ROW;\nEND trg;"
	const nonEditionable = "CREATE OR REPLACE NONEDITIONABLE PROCEDURE np AS\nBEGIN\n  NULL;\nEND;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a call spec in a package body", sql: callSpecBody + "\nCREATE TABLE after_callspec (id NUMBER);",
			want: []string{callSpecBody, "CREATE TABLE after_callspec (id NUMBER)"}},
		{name: "a Java call spec", sql: javaFunction + "\nCREATE TABLE t (id NUMBER);",
			want: []string{javaFunction, "CREATE TABLE t (id NUMBER)"}},
		{name: "an external call spec", sql: externalProcedure + "\nCREATE TABLE t (id NUMBER);",
			want: []string{externalProcedure, "CREATE TABLE t (id NUMBER)"}},
		{name: "a C call spec opened by IS", sql: cFunction + "\nCREATE TABLE t (id NUMBER);",
			want: []string{cFunction, "CREATE TABLE t (id NUMBER)"}},
		{name: "an MLE module call spec", sql: mleFunction + "\nCREATE TABLE t (id NUMBER);",
			want: []string{mleFunction, "CREATE TABLE t (id NUMBER)"}},
		{name: "a CAST and an IS NULL in a package specification's defaults", sql: defaults + "\nCREATE TABLE t (id NUMBER);",
			want: []string{defaults, "CREATE TABLE t (id NUMBER)"}},
		{name: "forward declarations, a PRAGMA, a directive and a call spec in a package body",
			sql: declarations + "\nCREATE TABLE t (id NUMBER);", want: []string{declarations, "CREATE TABLE t (id NUMBER)"}},
		{name: "a constructor call spec in a type body", sql: constructorBody + "\nCREATE TABLE t (id NUMBER);",
			want: []string{constructorBody, "CREATE TABLE t (id NUMBER)"}},
		{name: "a compound trigger", sql: compound + "\nCREATE TABLE t (id NUMBER);", want: []string{compound, "CREATE TABLE t (id NUMBER)"}},
		{name: "a NONEDITIONABLE procedure", sql: nonEditionable + "\nCREATE TABLE t (id NUMBER);",
			want: []string{nonEditionable, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_ReadsOracleGetDDLOutput cuts what
// DBMS_METADATA.GET_DDL returned on 23.26.3 for a package, an object type, a
// compound trigger and a procedure, with its default transform: each unit is
// written CREATE OR REPLACE EDITIONABLE and qualified, with no `/` line, and
// the trigger is followed by the ALTER TRIGGER that enables it. Read past
// EDITIONABLE, each unit ends at the END of its outermost block.
func TestSplitStatementsWithComments_ReadsOracleGetDDLOutput(t *testing.T) {
	const spec = "CREATE OR REPLACE EDITIONABLE PACKAGE \"PTAH\".\"PK3\" AS\n  FUNCTION f(p NUMBER) RETURN NUMBER;\n" +
		"  PROCEDURE q;\nEND pk3;"
	const body = "CREATE OR REPLACE EDITIONABLE PACKAGE BODY \"PTAH\".\"PK3\" IS\n  c CONSTANT NUMBER := 1;\n" +
		"  FUNCTION f(p NUMBER) RETURN NUMBER IS\n  BEGIN\n    RETURN p + c;\n  END f;\n" +
		"  PROCEDURE q IS\n  BEGIN\n    NULL;\n  END q;\nEND pk3;"
	const objectType = "CREATE OR REPLACE EDITIONABLE TYPE \"PTAH\".\"GD_OBJ\" AS OBJECT (a NUMBER, MEMBER FUNCTION twice RETURN NUMBER)"
	const typeBody = "CREATE OR REPLACE EDITIONABLE TYPE BODY \"PTAH\".\"GD_OBJ\" AS\n  MEMBER FUNCTION twice RETURN NUMBER IS\n" +
		"  BEGIN\n    RETURN a * 2;\n  END;\nEND;"
	const trigger = "CREATE OR REPLACE EDITIONABLE TRIGGER \"PTAH\".\"GD_TRG\" FOR INSERT ON gd_t COMPOUND TRIGGER\n" +
		"  n NUMBER := 0;\n  BEFORE STATEMENT IS\n  BEGIN\n    n := 0;\n  END BEFORE STATEMENT;\n" +
		"  AFTER EACH ROW IS\n  BEGIN\n    n := n + 1;\n  END AFTER EACH ROW;\nEND gd_trg;"
	const procedure = "CREATE OR REPLACE EDITIONABLE PROCEDURE \"PTAH\".\"GD_P\" AS BEGIN NULL; END;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a package", sql: "\n  " + spec + "\n" + body + "\n", want: []string{spec, body}},
		{name: "an object type", sql: "\n  " + objectType + ";\n" + typeBody + "\n", want: []string{objectType, typeBody}},
		{name: "a compound trigger", sql: "\n  " + trigger + "\nALTER TRIGGER \"PTAH\".\"GD_TRG\" ENABLE\n",
			want: []string{trigger, "ALTER TRIGGER \"PTAH\".\"GD_TRG\" ENABLE"}},
		{name: "a procedure", sql: "\n  " + procedure + "\nDROP TABLE t;", want: []string{procedure, "DROP TABLE t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestVerifyUnitsTerminated_HappyPath accepts a script whose every PL/SQL unit
// ends, at its END or at a terminator line, and any script on a dialect whose
// descriptor declares no PL/SQL bodies, where an unended BEGIN is the
// server's to refuse.
func TestVerifyUnitsTerminated_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
	}{
		{name: "a package body", dialect: platform.Oracle,
			sql: "CREATE PACKAGE BODY pk AS\n  PROCEDURE p IS\n  BEGIN\n    NULL;\n  END;\nEND pk;\nCREATE TABLE t (id NUMBER);"},
		{name: "a call spec", dialect: platform.Oracle, sql: "CREATE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int';"},
		{name: "a unit a terminator line ends", dialect: platform.Oracle, sql: "CREATE PROCEDURE p AS\nBEGIN\n  NULL;\n/\n"},
		{name: "a statement without its semicolon", dialect: platform.Oracle, sql: "CREATE TABLE t (id NUMBER)"},
		{name: "an empty script", dialect: platform.Oracle, sql: ""},
		{name: "an unended MySQL routine", dialect: platform.MySQL, sql: "CREATE PROCEDURE p() BEGIN SELECT 1;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.VerifyUnitsTerminated(test.sql, test.dialect), qt.IsNil)
		})
	}
}

// TestVerifyUnitsTerminated_FailurePath refuses a script that ends inside a
// PL/SQL unit. Sent as it is, the unit holds every statement after it, or
// lacks the semicolon its syntax requires, and Oracle compiles it with errors
// and reports it created.
func TestVerifyUnitsTerminated_FailurePath(t *testing.T) {
	tests := []struct {
		name, sql, wantErr string
	}{
		{
			name: "a package body without its last END",
			sql: "CREATE TABLE before_unclosed (id NUMBER);\nCREATE OR REPLACE PACKAGE BODY pk AS\n  PROCEDURE p IS\n  BEGIN\n" +
				"    NULL;\n  END;\nCREATE TABLE after_unclosed (id NUMBER);\n",
			wantErr: `the script ends inside a PL/SQL unit: CREATE OR REPLACE PACKAGE BODY pk AS; ` +
				`complete the unit and end it with a semicolon, or with a line holding only /`,
		},
		{
			name: "a function whose IS ends the script",
			sql:  "CREATE FUNCTION f RETURN NUMBER IS",
			wantErr: `the script ends inside a PL/SQL unit: CREATE FUNCTION f RETURN NUMBER IS; ` +
				`complete the unit and end it with a semicolon, or with a line holding only /`,
		},
		{
			name: "a call spec without its semicolon",
			sql:  "CREATE TABLE t (id NUMBER);\nCREATE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int'\n",
			wantErr: `the script ends inside a PL/SQL unit: CREATE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int'; ` +
				`complete the unit and end it with a semicolon, or with a line holding only /`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := sqlutil.VerifyUnitsTerminated(test.sql, platform.Oracle)

			c.Assert(err, qt.ErrorIs, sqlutil.ErrUnterminatedUnit)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.wantErr))
		})
	}
}

// TestSplitStatementsWithComments_ReadsAQuotedOracleUnitName cuts units whose name is
// quoted, as GET_DDL writes every name. A quoted name is not a word to the
// body tracker, so the word after the object kind may be the IS or the AS
// that opens the body, and a declaration section follows it.
func TestSplitStatementsWithComments_ReadsAQuotedOracleUnitName(t *testing.T) {
	const procedure = "CREATE OR REPLACE PROCEDURE \"S\".\"P\" AS\n  x NUMBER := 1;\nBEGIN\n  NULL;\nEND;"
	const spec = "CREATE PACKAGE \"S\".\"PK\" IS\n  PROCEDURE p;\nEND;"
	c := qt.New(t)
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(procedure+"\n"+spec+"\nDROP TABLE t;", platform.Oracle), qt.DeepEquals,
		[]string{procedure, spec, "DROP TABLE t"})
}
