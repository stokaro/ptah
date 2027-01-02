package mssql

// White-box testing required: these tests render AST nodes through the
// package's own Renderer, whose constructor and visitors are unexported. The
// statements under test are the T-SQL spellings measured against a live server,
// and reaching them from outside the package would mean going through
// engine/builtin's dialect registry, which answers a different question -- that
// the registry routes to this renderer, not what this renderer emits.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
)

// TestRenderer_CreateSequenceUsesTSQLClauseOrder pins the statement shape whose
// every clause was measured against SQL Server 2025 (RTM-CU8), 17.0.4075.5.
//
// The order is PostgreSQL's, and that is a measurement rather than a guess: the
// engine accepts `AS ... INCREMENT BY ... MINVALUE ... MAXVALUE ... START WITH
// ... CACHE ... CYCLE`, so the shared ordering needs no T-SQL variant.
func TestRenderer_CreateSequenceUsesTSQLClauseOrder(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("order_number_seq").
		SetSchema("app").
		SetAs("bigint").
		SetStart(1000).
		SetIncrement(5).
		SetMinValue(1).
		SetMaxValue(9999).
		SetCache(20).
		SetCycle(true)

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE SEQUENCE [app].[order_number_seq] AS bigint "+
		"INCREMENT BY 5 MINVALUE 1 MAXVALUE 9999 START WITH 1000 CACHE 20 CYCLE;\n")
}

// TestRenderer_CreateSequenceGuardsWithAnExistenceTest pins the answer to the
// clause T-SQL does not have.
//
// `CREATE SEQUENCE IF NOT EXISTS` is `Incorrect syntax near the keyword 'IF'`,
// so the guard becomes the sys.sequences existence test this renderer already
// uses for CREATE SCHEMA. Rendering the bare CREATE instead would turn a
// re-runnable statement into one that fails the second time. A sequence
// written without a schema is created in the default schema of the login
// that runs the statement, so the guard reads that schema when it runs.
func TestRenderer_CreateSequenceGuardsWithAnExistenceTest(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("order_number_seq").SetAs("bigint").SetIfNotExists()

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, ""+
		"IF NOT EXISTS (SELECT 1 FROM sys.sequences sq JOIN sys.schemas sc "+
		"ON sc.schema_id = sq.schema_id WHERE sq.schema_id = COALESCE(SCHEMA_ID(), 1) AND sq.name = N'order_number_seq')\n"+
		"    EXEC(N'CREATE SEQUENCE [order_number_seq] AS bigint');\n")
	c.Assert(sql, qt.Not(qt.Contains), "CREATE SEQUENCE IF NOT EXISTS")
}

// TestRenderer_CreateSequenceGuardLooksInTheSchemaItCreatesIn pins that the
// guard and the statement name one schema. [ b] and b are two schemas on SQL
// Server, and a guard that looked in b found the sequence of the same name
// there and skipped the one in [ b].
func TestRenderer_CreateSequenceGuardLooksInTheSchemaItCreatesIn(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("s").SetSchema(" b").SetIfNotExists()

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, ""+
		"IF NOT EXISTS (SELECT 1 FROM sys.sequences sq JOIN sys.schemas sc "+
		"ON sc.schema_id = sq.schema_id WHERE sc.name = N' b' AND sq.name = N's')\n"+
		"    EXEC(N'CREATE SEQUENCE [ b].[s]');\n")
}

// TestRenderer_CreateSequenceGuardReadsTheSchemaItsNameCarries pins that a
// sequence whose name carries its schema is looked for there, under its last
// part: a guard that looked for app.s in dbo never found the sequence, and a
// second run of the file failed on the CREATE SEQUENCE it should have
// skipped. A dot inside one bracketed part is part of the name, and the guard
// reads the login's schema for it.
func TestRenderer_CreateSequenceGuardReadsTheSchemaItsNameCarries(t *testing.T) {
	tests := []struct {
		name, sequence, want string
	}{
		{name: "a plain name", sequence: "app.s", want: "sc.name = N'app' AND sq.name = N's'"},
		{name: "a bracketed name", sequence: "[app].[s]", want: "sc.name = N'app' AND sq.name = N's'"},
		{name: "a dot inside the name", sequence: "[a.s]", want: "sq.schema_id = COALESCE(SCHEMA_ID(), 1) AND sq.name = N'a.s'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := New().Render(ast.NewCreateSequence(test.sequence).SetIfNotExists())
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "WHERE "+test.want+")\n")
		})
	}
}

// TestRenderer_SequenceCacheOfZeroBecomesNoCache pins the second clause the
// engine refuses: `CACHE 0` is `The cache size for sequence object must be
// greater than 0`, and NO CACHE is what a cache of zero means.
func TestRenderer_SequenceCacheOfZeroBecomesNoCache(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("s").SetCache(0)

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE SEQUENCE [s] NO CACHE;\n")
}

// TestRenderer_SequenceCacheOfOneIsStillACacheSize is the control. A renderer
// that answered NO CACHE for every declared cache would satisfy the row above
// and would never emit a cache size at all.
func TestRenderer_SequenceCacheOfOneIsStillACacheSize(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("s").SetCache(1)

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE SEQUENCE [s] CACHE 1;\n")
}

// TestRenderer_CreateSequenceReportsOwnedBy pins that the clause T-SQL has no
// form for is named rather than dropped.
//
// The association is genuinely not made. Saying so is the difference between a
// limitation an author can see and one they discover from a column that never
// advances.
func TestRenderer_CreateSequenceReportsOwnedBy(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateSequence("s").SetOwnedBy("orders.id")

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `OWNED BY "orders.id"`)
	c.Assert(sql, qt.Contains, "the association is not made")
	c.Assert(sql, qt.Contains, "CREATE SEQUENCE [s];")
}

// A sequence that says it has no owner, or whose change takes the owner away,
// loses nothing here: no sequence of SQL Server has one.
func TestRenderer_SequenceWithoutAnOwnerReportsNothing(t *testing.T) {
	c := qt.New(t)

	created, err := New().Render(ast.NewCreateSequence("s").SetOwnedBy("NONE"))
	c.Assert(err, qt.IsNil)
	altered, err := New().Render(ast.NewAlterSequence("s").SetOwnedBy("NONE"))
	c.Assert(err, qt.IsNil)

	c.Assert(created, qt.Equals, "CREATE SEQUENCE [s];\n")
	c.Assert(altered, qt.Equals, "")
}

// TestRenderer_AlterSequenceSpellsRestartWith pins the third refusal:
// `ALTER SEQUENCE ... START WITH` is `Argument 'START WITH' cannot be used in
// an ALTER SEQUENCE statement`. T-SQL spells it RESTART WITH, which also resets
// the current value.
func TestRenderer_AlterSequenceSpellsRestartWith(t *testing.T) {
	c := qt.New(t)
	node := ast.NewAlterSequence("s").SetStart(5).SetIncrement(2)

	sql, err := New().Render(node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "ALTER SEQUENCE [s] RESTART WITH 5 INCREMENT BY 2;\n")
	// "RESTART WITH" contains "START WITH", so the negative has to name the
	// clause position rather than the keyword.
	c.Assert(sql, qt.Not(qt.Contains), "[s] START WITH")
}

// TestRenderer_AlterSequenceKeepsAReachedStart pins the restart a plan writes.
// RESTART WITH makes the new start the next value, so the server is asked
// where the counter is when the statement runs, in either direction, and a
// counter that has reached the start keeps its place while the other options
// change.
func TestRenderer_AlterSequenceKeepsAReachedStart(t *testing.T) {
	const reached = "-- SQLSERVER: RESTART WITH moves the counter of sequence [app].[s] so that it issues 5 next, " +
		"unless the counter has reached 5.\n" +
		"IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE object_id = OBJECT_ID(N'[app].[s]')\n" +
		"    AND ((increment > 0 AND current_value >= 5) OR (increment < 0 AND current_value <= 5)))\n"
	tests := []struct {
		name string
		node *ast.AlterSequenceNode
		want string
	}{
		{name: "the start alone", node: ast.NewAlterSequence("s"), want: "    ALTER SEQUENCE [app].[s] RESTART WITH 5;\n"},
		{name: "another option", node: ast.NewAlterSequence("s").SetIncrement(2), want: "    ALTER SEQUENCE [app].[s] RESTART WITH 5 INCREMENT BY 2\n" +
			"ELSE\n    ALTER SEQUENCE [app].[s] INCREMENT BY 2;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := New().Render(test.node.SetSchema("app").SetStart(5).SetKeepReachedStart(true))

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, reached+test.want)
		})
	}
}

// TestRenderer_AlterSequenceReportsATypeChangeItCannotMake pins the fourth:
// `ALTER SEQUENCE ... AS <type>` is `Argument 'AS' cannot be used in an ALTER
// SEQUENCE statement`.
//
// A plan that silently omitted the option an author changed would report
// success and leave the sequence as it was.
func TestRenderer_AlterSequenceReportsATypeChangeItCannotMake(t *testing.T) {
	c := qt.New(t)
	node := ast.NewAlterSequence("s").SetAs("int").SetIncrement(2)

	sql, err := New().Render(node)

	c.Assert(err, qt.ErrorMatches, `.*SQL Server sequence "s" cannot change its type in place.*`)
	c.Assert(sql, qt.Equals, "")
}

// TestRenderer_AlterSequenceWithNoOptionsRendersNothing pins that an ALTER with
// nothing to change is no statement rather than a syntax error.
func TestRenderer_AlterSequenceWithNoOptionsRendersNothing(t *testing.T) {
	c := qt.New(t)

	sql, err := New().Render(ast.NewAlterSequence("s"))

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "")
}

// TestRenderer_DropSequenceKeepsIfExistsAndReportsCascade pins both halves of
// the drop: IF EXISTS is accepted, CASCADE is `Incorrect syntax near the
// keyword 'CASCADE'` and has nothing to render in its place.
func TestRenderer_DropSequenceKeepsIfExistsAndReportsCascade(t *testing.T) {
	c := qt.New(t)

	plain, err := New().Render(ast.NewDropSequence("s").SetIfExists())
	c.Assert(err, qt.IsNil)
	c.Assert(plain, qt.Equals, "DROP SEQUENCE IF EXISTS [s];\n")

	cascaded, err := New().Render(ast.NewDropSequence("s").SetIfExists().SetCascade())
	c.Assert(err, qt.IsNil)
	c.Assert(cascaded, qt.Contains, "T-SQL has no clause for")
	c.Assert(cascaded, qt.Contains, "DROP SEQUENCE IF EXISTS [s];")
	c.Assert(cascaded, qt.Not(qt.Contains), "CASCADE;")
}

// TestRenderer_SequenceStillRefusesWhenTheCapabilityIsOff is the gate's inverse
// control: the emission is reached because the preset claims the key, not
// because the visitor stopped asking.
//
// Without this, a renderer that ignored the capability entirely would look
// identical on every test above.
func TestRenderer_SequenceStillRefusesWhenTheCapabilityIsOff(t *testing.T) {
	c := qt.New(t)
	withoutSequences := capability.SQLServer2022().With(capability.Sequences, false)

	sql, err := NewWithCapabilities(withoutSequences).Render(ast.NewCreateSequence("s").SetAs("bigint"))

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "is not generated for this target; skipped.")
	c.Assert(sql, qt.Not(qt.Contains), "CREATE SEQUENCE [s]")
}
