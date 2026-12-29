package deporder_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/deporder"
)

// A table with the same bare name cannot make a routine call ambiguous: the
// call and relation namespaces remain separate even without a known session
// schema. Losing this edge creates the calling table before its function.
func TestCreationDependenciesIn_ResolvesTheCalledObjectKind(t *testing.T) {
	c := qt.New(t)
	objects := []deporder.ViewLike{
		{Name: "reports.total"},
		{Name: "helpers.total", Routine: true, Body: "RETURN 1"},
		{Name: "orders", Body: "total()"},
	}

	dependencies := deporder.CreationDependenciesIn(objects, "mysql", identifier.Semantics{})

	c.Assert(dependencies, qt.DeepEquals, [][]int{nil, nil, {1}})
}

// TestCreationDependenciesIn_ReadsABareNameAsACallInPLSQL orders a routine
// that returns another without parentheses. PL/SQL writes a call with no
// arguments that way, so on Oracle the caller depends on b_callee and is
// created after it; created first, Oracle stores it INVALID. A bare name in a
// MySQL body is a column or a variable, not a call.
func TestCreationDependenciesIn_ReadsABareNameAsACallInPLSQL(t *testing.T) {
	for _, row := range []struct {
		dialect string
		before  []int
	}{
		{dialect: "oracle", before: []int{1}},
		{dialect: "mysql"},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)
			objects := []deporder.ViewLike{
				{Name: "a_caller", Routine: true, Body: "BEGIN RETURN b_callee; END;"},
				{Name: "b_callee", Routine: true, Body: "BEGIN RETURN 41; END;"},
			}

			dependencies := deporder.CreationDependenciesIn(objects, row.dialect, identifier.Semantics{})

			c.Assert(dependencies, qt.DeepEquals, [][]int{row.before, nil})
		})
	}
}

func TestCreationDependenciesIn_SeparatesRelationsFromRoutineOperands(t *testing.T) {
	for _, row := range []struct {
		name, dialect, body string
		before              []int
	}{
		{name: "dynamic SQL binds a parameter", dialect: "oracle",
			body: "BEGIN EXECUTE IMMEDIATE 'SELECT :1 FROM dual' INTO n USING target_rows; END;"},
		{name: "a table variable is local", dialect: "sqlserver",
			body: "BEGIN DECLARE @target_rows TABLE (n int); RETURN (SELECT COUNT(*) FROM @target_rows); END;"},
		{name: "a temporary table is local", dialect: "sqlserver",
			body: "SELECT n FROM #target_rows;"},
		{name: "a collection bind is local", dialect: "oracle",
			body: "SELECT n FROM TABLE(:target_rows);"},
		{name: "a row type reads its table", dialect: "oracle",
			body: "DECLARE v target_rows % /* type qualifier */ ROWTYPE; BEGIN NULL; END;", before: []int{0}},
		{name: "a column type reads its table", dialect: "oracle",
			body: "DECLARE v target_rows.n%TYPE; BEGIN NULL; END;", before: []int{0}},
		{name: "an unqualified type anchor names a variable", dialect: "oracle",
			body: "DECLARE v target_rows%TYPE; BEGIN NULL; END;"},
		{name: "MERGE USING names a source table", dialect: "oracle",
			body: "MERGE INTO target_rows t USING source_rows s ON (t.n = s.n) WHEN MATCHED THEN UPDATE SET t.n = s.n;", before: []int{0, 1}},
		{name: "DELETE USING names a target table", dialect: "mysql",
			body: "DELETE FROM t USING target_rows AS t;", before: []int{0}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			objects := []deporder.ViewLike{{Name: "target_rows"}, {Name: "source_rows"}, {Name: "f", Routine: true, Body: row.body}}

			dependencies := deporder.CreationDependenciesIn(objects, row.dialect, identifier.Semantics{})

			c.Assert(dependencies[2], qt.DeepEquals, row.before)
		})
	}
}

func TestCreationDependenciesIn_QuotedRelationKeepsItsPrefix(t *testing.T) {
	c := qt.New(t)
	objects := []deporder.ViewLike{
		{Name: "@target_rows"},
		{Name: "f", Routine: true, Body: "SELECT n FROM [@target_rows]"},
	}

	dependencies := deporder.CreationDependenciesIn(objects, "sqlserver", identifier.Semantics{})

	c.Assert(dependencies[1], qt.DeepEquals, []int{0})
}

// TestCreationDependenciesIn_ReadsADollarSignAsANameCharacter reads the
// relations a body names after a dollar sign, in dialects whose descriptor
// states DollarNames: Oracle's inquiry directive $$PLSQL_UNIT and a MySQL
// name such as $x$ are words there, and open no dollar-quoted string. Read as
// one, the relation after it is hidden and the routine is created before its
// table.
func TestCreationDependenciesIn_ReadsADollarSignAsANameCharacter(t *testing.T) {
	for _, row := range []struct {
		name, dialect, body string
	}{
		{name: "an Oracle inquiry directive", dialect: "oracle",
			body: "BEGIN DBMS_OUTPUT.PUT_LINE($$PLSQL_UNIT); INSERT INTO target_rows VALUES (1); END;"},
		{name: "two Oracle inquiry directives around a relation", dialect: "oracle",
			body: "BEGIN DBMS_OUTPUT.PUT_LINE($$PLSQL_UNIT); DELETE FROM target_rows; DBMS_OUTPUT.PUT_LINE($$PLSQL_LINE); END;"},
		{name: "a MySQL name written with dollar signs", dialect: "mysql",
			body: "SELECT $x$ FROM target_rows WHERE $x$ = 1"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			objects := []deporder.ViewLike{{Name: "target_rows"}, {Name: "f", Routine: true, Body: row.body}}

			dependencies := deporder.CreationDependenciesIn(objects, row.dialect, identifier.Semantics{})

			c.Assert(dependencies[1], qt.DeepEquals, []int{0})
		})
	}
}

// TestCreationDependenciesIn_ReadsAnOracleAlternativeQuotedLiteral reads a
// q'[...]' literal as one string, as the Oracle lexer does. Read as an
// ordinary string, the apostrophe inside it opens a second one that hides the
// relation after it, and the routine is created before its table.
func TestCreationDependenciesIn_ReadsAnOracleAlternativeQuotedLiteral(t *testing.T) {
	for _, row := range []struct {
		name, body string
	}{
		{name: "brackets around an apostrophe",
			body: "BEGIN DBMS_OUTPUT.PUT_LINE(q'[it's]'); INSERT INTO target_rows VALUES (1); END;"},
		{name: "a national literal with a custom delimiter",
			body: "BEGIN DBMS_OUTPUT.PUT_LINE(NQ'!it's!'); DELETE FROM target_rows; END;"},
		{name: "a literal that names the relation before the real use",
			body: "BEGIN DBMS_OUTPUT.PUT_LINE(Q'{target_rows'}'); UPDATE target_rows SET id = 1; END;"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			objects := []deporder.ViewLike{{Name: "target_rows"}, {Name: "f", Routine: true, Body: row.body}}

			dependencies := deporder.CreationDependenciesIn(objects, "oracle", identifier.Semantics{})

			c.Assert(dependencies[1], qt.DeepEquals, []int{0})
		})
	}
}

// TestCreationDependenciesIn_KeepsAnOracleAlternativeQuotedLiteralAsText reads
// a relation named only inside a q'[...]' literal as text, not a dependency.
func TestCreationDependenciesIn_KeepsAnOracleAlternativeQuotedLiteralAsText(t *testing.T) {
	c := qt.New(t)
	objects := []deporder.ViewLike{
		{Name: "target_rows"},
		{Name: "f", Routine: true, Body: "BEGIN DBMS_OUTPUT.PUT_LINE(q'<it's FROM target_rows>'); END;"},
	}

	dependencies := deporder.CreationDependenciesIn(objects, "oracle", identifier.Semantics{})

	c.Assert(dependencies[1], qt.IsNil)
}

// TestCreationDependenciesIn_ReadsAQAsANameOutsideOracle keeps q'x' two
// tokens where the descriptor states no alternative quoting: on PostgreSQL
// q is a name and 'x' a string, so the relation after it is a dependency.
func TestCreationDependenciesIn_ReadsAQAsANameOutsideOracle(t *testing.T) {
	c := qt.New(t)
	objects := []deporder.ViewLike{
		{Name: "target_rows"},
		{Name: "f", Routine: true, Body: "SELECT q'[' FROM t; SELECT 1 FROM target_rows; SELECT ']'"},
	}

	dependencies := deporder.CreationDependenciesIn(objects, "postgres", identifier.Semantics{})

	c.Assert(dependencies[1], qt.DeepEquals, []int{0})
}

// TestCreationDependenciesIn_HidesADollarQuotedBodyOnPostgreSQL keeps the
// PostgreSQL reading: a relation named inside a $$ string is text, not a
// dependency.
func TestCreationDependenciesIn_HidesADollarQuotedBodyOnPostgreSQL(t *testing.T) {
	c := qt.New(t)
	objects := []deporder.ViewLike{{Name: "target_rows"}, {Name: "f", Routine: true, Body: "SELECT $$ FROM target_rows $$"}}

	dependencies := deporder.CreationDependenciesIn(objects, "postgres", identifier.Semantics{})

	c.Assert(dependencies[1], qt.IsNil)
}

func BenchmarkCreationDependenciesIn_WideGraph(b *testing.B) {
	views := make([]deporder.ViewLike, 250)
	for i := range views {
		views[i] = deporder.ViewLike{Name: fmt.Sprintf("v%d", i), Body: fmt.Sprintf("SELECT x.id,x.a,x.b,x.c,x.d FROM v%d x WHERE x.c > 0 AND x.a IS NOT NULL AND x.b <> 'none' ORDER BY x.id", i-1)}
	}
	b.ReportAllocs()
	for b.Loop() {
		deporder.CreationDependenciesIn(views, "postgres", identifier.Semantics{})
	}
}
