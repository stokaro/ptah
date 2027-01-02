package synonym_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/engine"
	"ptah.run/feature/synonym"
)

// TestTargetParts_HappyPath reads a target from the right, as SQL Server
// writes base_object_name: the last part is the object, and an absent middle
// part is an empty pair of brackets, so `[remote]..[dbo].[orders]` names a
// linked server and no database. A parser that assigned parts from the left
// would take the server for a database.
func TestTargetParts_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		target   string
		want     [4]string
		declared string
	}{
		{name: "an unqualified object", target: "[orders]", want: [4]string{"", "", "", "orders"}, declared: "orders"},
		{name: "schema and object", target: "[dbo].[orders]", want: [4]string{"", "", "dbo", "orders"}, declared: "dbo.orders"},
		{name: "another database", target: "[sales].[dbo].[orders]", want: [4]string{"", "sales", "dbo", "orders"}, declared: "sales.dbo.orders"},
		{name: "a linked server", target: "[remote].[sales].[dbo].[orders]", want: [4]string{"remote", "sales", "dbo", "orders"},
			declared: "remote.sales.dbo.orders"},
		{name: "a linked server and no database", target: "[remote]..[dbo].[orders]", want: [4]string{"remote", "", "dbo", "orders"},
			declared: "remote..dbo.orders"},
		{name: "unquoted parts", target: "sales.dbo.orders", want: [4]string{"", "sales", "dbo", "orders"}, declared: "sales.dbo.orders"},
		{name: "a dot inside a quoted part", target: `[dbo].[order.lines]`, want: [4]string{"", "", "dbo", "order.lines"},
			declared: "dbo.[order.lines]"},
		{name: "a doubled closing bracket", target: `[dbo].[a]]b]`, want: [4]string{"", "", "dbo", "a]b"}, declared: "dbo.[a]]b]"},
		{name: "double quotes", target: `"dbo"."orders"`, want: [4]string{"", "", "dbo", "orders"}, declared: "dbo.orders"},
		{name: "a space in front of a name", target: "[app].[ orders]", want: [4]string{"", "", "app", " orders"}, declared: "app.[ orders]"},
		{name: "a space behind a name", target: "[app].[orders ]", want: [4]string{"", "", "app", "orders "}, declared: "app.[orders ]"},
		{name: "a space in front of a schema", target: "[ app].[orders]", want: [4]string{"", "", " app", "orders"}, declared: "[ app].orders"},
		{name: "a space inside a name", target: "[app].[my orders]", want: [4]string{"", "", "app", "my orders"}, declared: "app.my orders"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			parts := synonym.TargetParts(test.target)

			c.Assert(parts, qt.Equals, test.want)
			c.Assert(synonym.DeclaredTarget(parts), qt.Equals, test.declared)
			c.Assert(synonym.TargetParts(synonym.DeclaredTarget(parts)), qt.Equals, test.want,
				qt.Commentf("the declared spelling splits back into the same parts"))
		})
	}
}

// TestTargetPartsFor_Oracle reads the target of an Oracle synonym. A part in
// double quotes that no unquoted spelling reaches keeps them, since the bare
// part names another object. One an unquoted spelling reaches, and one that is
// quoted wherever it is written, loses them.
func TestTargetPartsFor_Oracle(t *testing.T) {
	tests := []struct {
		name     string
		target   string
		want     [4]string
		declared string
	}{
		{name: "bare parts", target: "app.orders", want: [4]string{"", "", "app", "orders"}, declared: "app.orders"},
		{name: "a quoted object", target: `app."mixedCase"`, want: [4]string{"", "", "app", `"mixedCase"`}, declared: `app."mixedCase"`},
		{name: "a quoted account", target: `"app".T`, want: [4]string{"", "", `"app"`, "T"}, declared: `"app".T`},
		{name: "quoted in upper case", target: `"APP"."ORDERS"`, want: [4]string{"", "", "APP", "ORDERS"}, declared: "APP.ORDERS"},
		{name: "a dot inside a quoted part", target: `"a.b"`, want: [4]string{"", "", "", "a.b"}, declared: `"a.b"`},
		{name: "a keyword", target: `"size"`, want: [4]string{"", "", "", "size"}, declared: "size"},
		{name: "a space in front of a name", target: `APP." ORDERS"`, want: [4]string{"", "", "APP", " ORDERS"}, declared: `APP." ORDERS"`},
		{name: "a space behind a name", target: `APP."ORDERS "`, want: [4]string{"", "", "APP", "ORDERS "}, declared: `APP."ORDERS "`},
		{name: "brackets, which Oracle does not write", target: "[app].[a.b]", want: [4]string{"", "", "app", "a.b"}, declared: `app."a.b"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			parts := synonym.TargetPartsFor(platform.Oracle, test.target)

			c.Assert(parts, qt.Equals, test.want)
			c.Assert(synonym.DeclaredTargetFor(platform.Oracle, parts), qt.Equals, test.declared)
			c.Assert(synonym.TargetPartsFor(platform.Oracle, test.declared), qt.Equals, test.want)
		})
	}
}

// TestTargetPartsFor_SQLServer reads and writes a SQL Server target as
// TargetParts and DeclaredTarget do: a quoted and a bare part are one name.
func TestTargetPartsFor_SQLServer(t *testing.T) {
	c := qt.New(t)
	parts := synonym.TargetPartsFor(platform.SQLServer, `"dbo".[order.Lines]`)
	c.Assert(parts, qt.Equals, [4]string{"", "", "dbo", "order.Lines"})
	c.Assert(synonym.DeclaredTargetFor(platform.SQLServer, parts), qt.Equals, "dbo.[order.Lines]")
}

// TestSameTarget compares targets without their quoting and part by part
// under the connection's identifier rules, with an absent schema read as the
// connection's default: a declared `dbo.orders` and a stored `[dbo].[orders]`
// are one target, letter case is one target under a collation that folds it
// and two under one that does not, an Oracle declaration `orders` and the
// stored `APP.ORDERS` are one target for a connection whose default schema is
// APP, and a target in another database is not the local one of the same name.
func TestSameTarget(t *testing.T) {
	oracle := identifier.ForDialect(platform.Oracle)
	oracle.DefaultSchema = "APP"
	tests := []struct {
		name      string
		semantics identifier.Semantics
		a, b      string
		want      bool
	}{
		{name: "the server's bracket quoting", semantics: identifier.ForDialect(platform.SQLServer), a: "dbo.orders", b: "[dbo].[orders]", want: true},
		{name: "letter case under a collation that folds it", semantics: folding(), a: "DBO.Orders", b: "[dbo].[orders]", want: true},
		{name: "letter case under a case-sensitive collation", semantics: caseSensitive(), a: "DBO.Orders", b: "[dbo].[orders]", want: false},
		{name: "a trailing space", semantics: caseSensitive(), a: "dbo.orders ", b: "[dbo].[orders]", want: true},
		{name: "an empty middle part", semantics: identifier.ForDialect(platform.SQLServer), a: "remote..dbo.orders", b: "[remote]..[dbo].[orders]", want: true},
		{name: "the default schema left out", semantics: oracle, a: "orders", b: "APP.ORDERS", want: true},
		{name: "an Oracle object in lower case beside its namesake", semantics: oracle, a: `"orders"`, b: "APP.ORDERS", want: false},
		{name: "an Oracle object in lower case", semantics: oracle, a: `"orders"`, b: `APP."orders"`, want: true},
		{name: "an Oracle object quoted in upper case", semantics: oracle, a: `"ORDERS"`, b: "orders", want: true},
		{name: "the read's spelling of a name with a leading space", semantics: identifier.ForDialect(platform.SQLServer), a: "[app].[ orders]", b: "app.[ orders]", want: true},
		{name: "a leading space on one side", semantics: identifier.ForDialect(platform.SQLServer), a: "app.[ orders]", b: "app.orders", want: false},
		{name: "a trailing space on one side on Oracle", semantics: oracle, a: `"ORDERS "`, b: "ORDERS", want: false},
		{name: "another schema left out", semantics: oracle, a: "orders", b: "SALES.ORDERS", want: false},
		{name: "another object", semantics: identifier.ForDialect(platform.SQLServer), a: "dbo.orders", b: "[dbo].[invoices]", want: false},
		{name: "another database", semantics: identifier.ForDialect(platform.SQLServer), a: "other.dbo.orders", b: "[dbo].[orders]", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(synonym.SameTarget(test.semantics, test.a, test.b), qt.Equals, test.want)
		})
	}
}

// TestCompareService_LeavesAnUnrepresentableSynonymAlone declines a synonym
// the read found and could not describe, such as one through an Oracle
// database link: a declaration of the same alias is not added, since the add
// would fail on the synonym the database holds.
func TestCompareService_LeavesAnUnrepresentableSynonymAlone(t *testing.T) {
	c := qt.New(t)
	remote := synonym.Synonym{Schema: "dbo", Name: "remote", Target: "sales.orders"}
	current := schemaext.ObjectState{Coverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete},
		[]schemaext.SubjectCoverage{{Kind: synonym.Kind, Subject: remote.Ref(),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "a database link"}}}))}
	desired := schemaext.ObjectState{Objects: objects(c, declared(remote)), Coverage: complete(schemaext.Desired)}

	result := compare(c, desired, current)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{Kind: synonym.Kind, Subject: remote.Ref(), Reason: "a database link"}})
	c.Assert(compare(c, schemaext.ObjectState{}, current).Undecided, qt.HasLen, 0)
}

func TestOracleRefusesRemoteTargets(t *testing.T) {
	for _, target := range []string{"orders@sales", "srv.db.orders", `"orders"@remote`, `"orders"@"remote"`} {
		t.Run(target, func(t *testing.T) {
			c := qt.New(t)
			s := synonym.Synonym{Name: "s_orders", Target: target}
			_, err := synonym.PlanService{}.PlanDeclarations(c.Context(), featureplan.DeclarationRequest{Target: platform.Oracle, Objects: []schemaext.Object{declared(s)}})
			c.Assert(err, qt.ErrorMatches, ".*s_orders.*")
			registry := must.Must(renderer.NewExtensions(synonym.Handlers()...))
			_, err = registry.Render(renderer.ExtensionContext{Target: platform.Oracle}, ast.StatementExtension, operation(synonym.Create, "", s))
			c.Assert(err, qt.ErrorMatches, ".*s_orders.*")
		})
	}
}

// TestValidate_FailurePath refuses a synonym no target can hold.
func TestValidate_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		synonym synonym.Synonym
		want    string
	}{
		{name: "no name", synonym: synonym.Synonym{Target: "dbo.orders"}, want: `.*a synonym needs a name`},
		{name: "no target", synonym: synonym.Synonym{Schema: "dbo", Name: "s"}, want: `.*synonym "dbo\.s" needs a target`},
		{name: "five parts", synonym: synonym.Synonym{Name: "s", Target: "a.b.c.d.e"}, want: `.*target "a\.b\.c\.d\.e" has more than four parts`},
		{name: "no object part", synonym: synonym.Synonym{Name: "s", Target: "dbo."}, want: `.*target "dbo\." names no object`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := synonym.Validate(test.synonym)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func render(c *qt.C, target string, caps capability.Capabilities, operation *synonym.Operation) []string {
	c.Helper()
	registry := must.Must(renderer.NewExtensions(synonym.Handlers()...))
	statements, err := registry.Render(renderer.ExtensionContext{Target: target, Capabilities: caps},
		ast.StatementExtension, operation)
	c.Assert(err, qt.IsNil)
	return statements
}

func operation(action synonym.Action, comment string, s synonym.Synonym) *synonym.Operation {
	return &synonym.Operation{Action: action, Synonym: synonym.DesiredSynonym{Synonym: s, Comment: comment}}
}

// TestOperation_WritesTheStatements pins the statements each action writes.
// Only SQL Server drops the synonym before creating it again. On both
// engines the declaration's comment stays above the create it documents. An
// Oracle compile is a block that compiles the synonym only where the catalog
// holds it INVALID, and the comment stays with the create.
func TestOperation_WritesTheStatements(t *testing.T) {
	orders := synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders"}
	tests := []struct {
		name      string
		target    string
		caps      capability.Capabilities
		operation *synonym.Operation
		want      []string
	}{
		{name: "create", target: platform.SQLServer, operation: operation(synonym.Create, "", orders),
			want: []string{"CREATE SYNONYM [app].[orders] FOR [sales].[orders];"}},
		{name: "create with a comment", target: platform.SQLServer, operation: operation(synonym.Create, "why", orders),
			want: []string{"-- why", "CREATE SYNONYM [app].[orders] FOR [sales].[orders];"}},
		{name: "drop", target: platform.SQLServer, operation: operation(synonym.Drop, "", orders),
			want: []string{"DROP SYNONYM IF EXISTS [app].[orders];"}},
		{name: "Oracle retarget", target: platform.Oracle, operation: operation(synonym.Retarget, "why", orders),
			want: []string{"-- why", "CREATE OR REPLACE SYNONYM app.orders FOR sales.orders;"}},
		{name: "retarget", target: platform.SQLServer, operation: operation(synonym.Retarget, "why", orders),
			want: []string{"DROP SYNONYM IF EXISTS [app].[orders];", "-- why", "CREATE SYNONYM [app].[orders] FOR [sales].[orders];"}},
		{name: "an alias in the default schema", target: platform.SQLServer,
			operation: operation(synonym.Create, "", synonym.Synonym{Name: "orders", Target: "dbo.orders"}),
			want:      []string{"CREATE SYNONYM [orders] FOR [dbo].[orders];"}},
		{name: "an Oracle drop with the guard", target: platform.Oracle, caps: capability.ForDialect(platform.Oracle),
			operation: operation(synonym.Drop, "", orders), want: []string{"DROP SYNONYM IF EXISTS app.orders;"}},
		{name: "an Oracle drop where the release has no guard", target: platform.Oracle,
			operation: operation(synonym.Drop, "", orders), want: []string{"DROP SYNONYM app.orders;"}},
		{name: "Oracle names no unquoted spelling reaches", target: platform.Oracle,
			operation: operation(synonym.Create, "", synonym.Synonym{Name: `"aL"`, Target: `app."mixedCase"`}),
			want:      []string{`CREATE SYNONYM "aL" FOR app."mixedCase";`}},
		{name: "a quoted at sign", target: platform.Oracle,
			operation: operation(synonym.Create, "", synonym.Synonym{Name: "orders", Target: `app."t@x"`}), want: []string{`CREATE SYNONYM orders FOR app."t@x";`}},
		{name: "an Oracle drop of such a name", target: platform.Oracle,
			operation: operation(synonym.Drop, "", synonym.Synonym{Name: `"aL"`, Target: "t"}), want: []string{`DROP SYNONYM "aL";`}},
		{name: "an Oracle compile of such a name", target: platform.Oracle,
			operation: operation(synonym.Compile, "", synonym.Synonym{Name: `"aL"`, Target: "t"}), want: []string{"BEGIN\n" +
				"  FOR invalid IN (SELECT NULL FROM all_objects WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') " +
				"AND object_name = 'aL' AND object_type = 'SYNONYM' AND status = 'INVALID') LOOP\n" +
				"    EXECUTE IMMEDIATE 'ALTER SYNONYM \"aL\" COMPILE';\n" +
				"  END LOOP;\n" +
				"END;"}},
		{name: "an Oracle compile", target: platform.Oracle, caps: capability.ForDialect(platform.Oracle),
			operation: operation(synonym.Compile, "why", orders), want: []string{"BEGIN\n" +
				"  FOR invalid IN (SELECT NULL FROM all_objects WHERE owner = 'APP' AND object_name = 'ORDERS' " +
				"AND object_type = 'SYNONYM' AND status = 'INVALID') LOOP\n" +
				"    EXECUTE IMMEDIATE 'ALTER SYNONYM app.orders COMPILE';\n" +
				"  END LOOP;\n" +
				"END;"}},
		{name: "an Oracle compile in the current schema of a name kept as written", target: platform.Oracle,
			operation: operation(synonym.Compile, "", synonym.Synonym{Name: "Big's", Target: "t"}), want: []string{"BEGIN\n" +
				"  FOR invalid IN (SELECT NULL FROM all_objects WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') " +
				"AND object_name = 'Big''s' AND object_type = 'SYNONYM' AND status = 'INVALID') LOOP\n" +
				"    EXECUTE IMMEDIATE 'ALTER SYNONYM \"Big''s\" COMPILE';\n" +
				"  END LOOP;\n" +
				"END;"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(render(c, test.target, test.caps, test.operation), qt.DeepEquals, test.want)
		})
	}
}

// TestOperation_RefusesAnotherTarget refuses an operation on a target that has
// no synonyms.
func TestOperation_RefusesAnotherTarget(t *testing.T) {
	c := qt.New(t)
	registry := must.Must(renderer.NewExtensions(synonym.Handlers()...))

	got, err := registry.Render(renderer.ExtensionContext{Target: platform.Postgres, Capabilities: capability.ForDialect(platform.Postgres)},
		ast.StatementExtension, operation(synonym.Create, "", synonym.Synonym{Name: "s", Target: "t"}))

	c.Assert(err, qt.ErrorMatches, `(?s).*postgres.*`)
	c.Assert(got, qt.IsNil)
}

// TestOperation_CompileIsOneStatementOfAnOracleMigrationFile splits a
// migration file holding the compile block between two statements as
// `migrations up` splits it: the semicolons inside the block, the one after
// END LOOP among them, do not end a statement.
func TestOperation_CompileIsOneStatementOfAnOracleMigrationFile(t *testing.T) {
	c := qt.New(t)
	block := render(c, platform.Oracle, capability.ForDialect(platform.Oracle),
		operation(synonym.Compile, "", synonym.Synonym{Name: "s", Target: "t"}))[0]

	statements := sqlutil.SplitStatementsWithCommentsForDialect("CREATE SYNONYM s FOR t;\n"+block+"\nCREATE TABLE t2 (id NUMBER);\n", platform.Oracle)

	c.Assert(statements, qt.DeepEquals, []string{"CREATE SYNONYM s FOR t", block, "CREATE TABLE t2 (id NUMBER)"})
}

// TestOperation_RefusesACompileOnSQLServer refuses the Oracle compile on SQL
// Server, which has no ALTER SYNONYM.
func TestOperation_RefusesACompileOnSQLServer(t *testing.T) {
	c := qt.New(t)
	registry := must.Must(renderer.NewExtensions(synonym.Handlers()...))

	got, err := registry.Render(renderer.ExtensionContext{Target: platform.SQLServer, Capabilities: capability.ForDialect(platform.SQLServer)},
		ast.StatementExtension, operation(synonym.Compile, "", synonym.Synonym{Name: "s", Target: "dbo.t"}))

	c.Assert(err, qt.ErrorMatches, `(?s).*compiling a synonym is Oracle's ALTER SYNONYM \.\.\. COMPILE, and sqlserver has no such statement.*`)
	c.Assert(got, qt.IsNil)
}

func objects(c *qt.C, values ...schemaext.Object) schemaext.Objects {
	c.Helper()
	return must.Must(schemaext.NewObjects(values...))
}

func complete(representation schemaext.Representation) schemaext.Coverage {
	return must.Must(synonym.Coverage(representation, schemaext.Knowledge{State: schemaext.Complete}, nil))
}

func declared(s synonym.Synonym) schemaext.Object {
	return synonym.DeclaredObject(synonym.DesiredSynonym{Synonym: s})
}

func observed(s synonym.Synonym) schemaext.Object {
	return synonym.ObservedObject(synonym.ObservedSynonym{Synonym: s})
}

// folding are SQL Server's identifier rules under its default collation,
// which folds case. A connected server's collation answers how names compare.
func folding() identifier.Semantics {
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.TableNames = identifier.ComparisonASCIIInsensitive
	return semantics
}

func compare(c *qt.C, desired, current schemaext.ObjectState) schemaext.ObjectComparisonResult {
	c.Helper()
	result, err := synonym.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: folding(), Kinds: []schemaext.Kind{synonym.Kind},
		Desired: desired, Current: current,
	})
	c.Assert(err, qt.IsNil)
	return result
}

// changeTargets is each change of a comparison as its two targets, empty
// where the side is absent.
func changeTargets(result schemaext.ObjectComparisonResult) [][2]string {
	var targets [][2]string
	for _, record := range result.Changes {
		change := record.Value.(*synonym.Change)
		var pair [2]string
		if change.Before != nil {
			pair[0] = change.Before.Target
		}
		if change.After != nil {
			pair[1] = change.After.Target
		}
		targets = append(targets, pair)
	}
	return targets
}

// TestCompareService_Changes covers each comparison outcome. A synonym is
// matched by alias under the server's identifier rules, which fold case here
// and fill in the default schema; a target differing only in the server's
// quoting is no change; a changed target is one retarget; and a synonym the
// database holds and the declaration leaves out is dropped only where the
// source can declare one.
func TestCompareService_Changes(t *testing.T) {
	stored := synonym.Synonym{Schema: "app", Name: "orders", Target: "[sales].[orders]"}
	tests := []struct {
		name     string
		desired  schemaext.ObjectState
		current  schemaext.ObjectState
		changes  [][2]string
		declared int
	}{
		{name: "added",
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Coverage: complete(schemaext.Observed)}, changes: [][2]string{{"", "sales.orders"}}, declared: 1},
		{name: "the same target in the server's quoting and another case",
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "APP", Name: "Orders", Target: "Sales.Orders"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)}, declared: 1},
		{name: "an alias in the default schema, written with and without it",
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "dbo", Name: "orders", Target: "sales.orders"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(synonym.Synonym{Name: "orders", Target: "[sales].[orders]"})),
				Coverage: complete(schemaext.Observed)}, declared: 1},
		{name: "retargeted",
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders_v2"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)},
			changes: [][2]string{{"[sales].[orders]", "sales.orders_v2"}}, declared: 1},
		{name: "dropped where the source declares synonyms", desired: schemaext.ObjectState{Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)},
			changes: [][2]string{{"[sales].[orders]", ""}}},
		{name: "adopted where the source cannot declare one",
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)}, declared: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, test.desired, test.current)
			c.Assert(changeTargets(result), qt.DeepEquals, test.changes)
			c.Assert(result.Desired.Objects.Len(), qt.Equals, test.declared)
		})
	}
}

// synonymRuntime selects the synonym owner on SQL Server and nothing else, so
// the engine checks each count the owner states against its changes.
func synonymRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	return must.Must(engine.New(engine.Provider{ID: synonym.Owner, Targets: []engine.Target{{Name: platform.SQLServer}},
		Codecs: synonym.Codecs(),
		Comparisons: []engine.ObjectComparison{{Target: platform.SQLServer, Kinds: []schemaext.Kind{synonym.Kind},
			ChangeKinds: []schemaext.Kind{synonym.ChangeKind}, Service: synonym.CompareService{}}},
	}))
}

// TestCompareService_CountsWhatItCompares pins the counts the inventory
// reports for synonyms: a synonym both sides hold is matched whether or not
// its target differs, a retarget included, a creation is added and a drop
// removed, and a synonym the comparison adopts or leaves alone because the
// read could not describe it is counted on neither side, so a database that
// agrees counts what the declaration does.
func TestCompareService_CountsWhatItCompares(t *testing.T) {
	stored := synonym.Synonym{Schema: "app", Name: "orders", Target: "[sales].[orders]"}
	remote := synonym.Synonym{Schema: "dbo", Name: "remote", Target: "sales.orders"}
	tests := []struct {
		name             string
		desired, current schemaext.ObjectState
		want             schemaext.ObjectCount
		changes          int
	}{
		{name: "the same target in the server's quoting and another case", want: schemaext.ObjectCount{Kind: synonym.ChangeKind, Matched: 1},
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "APP", Name: "Orders", Target: "Sales.Orders"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)}},
		{name: "a retarget", want: schemaext.ObjectCount{Kind: synonym.ChangeKind, Matched: 1}, changes: 1,
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders_v2"})),
				Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)}},
		{name: "a creation, a drop and a match", want: schemaext.ObjectCount{Kind: synonym.ChangeKind, Matched: 1, Added: 1, Removed: 1}, changes: 2,
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(stored),
				declared(synonym.Synonym{Schema: "app", Name: "invoices", Target: "sales.invoices"})), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored),
				observed(synonym.Synonym{Schema: "app", Name: "legacy", Target: "[sales].[legacy]"})), Coverage: complete(schemaext.Observed)}},
		{name: "a synonym adopted where the source cannot declare one", want: schemaext.ObjectCount{Kind: synonym.ChangeKind},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(stored)), Coverage: complete(schemaext.Observed)}},
		{name: "a declaration of a synonym the read could not describe", want: schemaext.ObjectCount{Kind: synonym.ChangeKind},
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(remote)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Coverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete},
				[]schemaext.SubjectCoverage{{Kind: synonym.Kind, Subject: remote.Ref(),
					Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "a database link"}}}))}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := synonymRuntime(c).CompareObjects(t.Context(), schemaext.ObjectComparisonRequest{
				Target: platform.SQLServer, Identifiers: folding(), Desired: test.desired, Current: test.current})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, test.changes)
			c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{test.want})
		})
	}
}

// TestPlanService_PlansEachChangeInTheDependentWindow plans each SQL Server
// change as one step in the dependent window: after the objects a target may
// name are created and before any of them is dropped. Neither engine resolves
// the target when the alias is created, so the step reads nothing else.
func TestPlanService_PlansEachChangeInTheDependentWindow(t *testing.T) {
	before := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders"}}
	after := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders_v2"}}
	tests := []struct {
		name   string
		change *synonym.Change
		action synonym.Action
		effect plangraph.Action
	}{
		{name: "create", change: &synonym.Change{After: after}, action: synonym.Create, effect: plangraph.Create},
		{name: "drop", change: &synonym.Change{Before: before}, action: synonym.Drop, effect: plangraph.Drop},
		{name: "retarget", change: &synonym.Change{Before: before, After: after}, action: synonym.Retarget, effect: plangraph.Alter},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := synonym.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{
				Target: platform.SQLServer, Identifiers: identifier.ForDialect(platform.SQLServer),
				Changes: []schemaext.ChangeRecord{{Subject: before.Ref(), Value: test.change}},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 1)
			c.Assert(result.Contributions[0].Steps, qt.HasLen, 1)
			step := result.Contributions[0].Steps[0]
			c.Assert(step.Payload.Phase, qt.Equals, featureplan.PhaseDependent)
			c.Assert(step.Payload.Payload.(*synonym.Operation).Action, qt.Equals, test.action)
			c.Assert(step.Effects, qt.DeepEquals, []plangraph.Effect{{Subject: before.Ref(), Action: test.effect}})
		})
	}
}

// TestPlanService_PlansEachOracleChangeInTheTypeWindow plans each Oracle change
// in the type window, created before the routines and tables and dropped after
// them: a routine whose signature names a synonym that does not exist yet
// compiles INVALID, and the read lists none of its arguments.
func TestPlanService_PlansEachOracleChangeInTheTypeWindow(t *testing.T) {
	before := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "APP", Name: "NUMS", Target: "SYS.ODCINUMBERLIST"}}
	after := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "APP", Name: "NUMS", Target: "SYS.ODCIVARCHAR2LIST"}}
	tests := []struct {
		name   string
		change *synonym.Change
	}{
		{name: "create", change: &synonym.Change{After: after}},
		{name: "drop", change: &synonym.Change{Before: before}},
		{name: "retarget", change: &synonym.Change{Before: before, After: after}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := synonym.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{
				Target: platform.Oracle, Identifiers: identifier.ForDialect(platform.Oracle),
				Changes: []schemaext.ChangeRecord{{Subject: before.Ref(), Value: test.change}},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 1)
			c.Assert(result.Contributions[0].Steps[0].Payload.Phase, qt.Equals, featureplan.PhaseType)
			c.Assert(result.Changes[0].Strategy, qt.Equals,
				"create or retarget the synonym before the routines and tables that may name it, compile it once they exist, and drop it after them")
		})
	}
}

// TestPlanService_CompilesAnOracleSynonymOnceItsTargetsExist plans, for an
// Oracle synonym a change creates or retargets, a compile in the dependent
// window after the step that creates it: the type window runs before the
// tables, and Oracle leaves a synonym INVALID when the table it names is
// created after it (stokaro/ptah#6911).
func TestPlanService_CompilesAnOracleSynonymOnceItsTargetsExist(t *testing.T) {
	before := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "APP", Name: "S", Target: "APP.T1"}}
	after := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "APP", Name: "S", Target: "APP.T2"}}
	tests := []struct {
		name   string
		change *synonym.Change
	}{
		{name: "create", change: &synonym.Change{After: after}},
		{name: "retarget", change: &synonym.Change{Before: before, After: after}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := synonym.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{
				Target: platform.Oracle, Identifiers: identifier.ForDialect(platform.Oracle),
				Changes: []schemaext.ChangeRecord{{Subject: before.Ref(), Value: test.change}},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 1)
			steps := result.Contributions[0].Steps
			c.Assert(steps, qt.HasLen, 2)
			c.Assert(steps[1].Payload.Phase, qt.Equals, featureplan.PhaseDependent)
			c.Assert(steps[1].Payload.Payload, qt.DeepEquals, &synonym.Operation{Action: synonym.Compile, Synonym: *after})
			c.Assert(steps[1].Effects, qt.DeepEquals, []plangraph.Effect{{Subject: after.RefWith(identifier.ForDialect(platform.Oracle)), Action: plangraph.Alter}})
			c.Assert(result.Contributions[0].Dependencies, qt.DeepEquals, []plangraph.Dependency{{Before: steps[0].ID, After: steps[1].ID}})
			c.Assert(result.Changes[0].Steps, qt.DeepEquals, []plangraph.StepID{steps[0].ID, steps[1].ID})
		})
	}
}

// TestPlanService_DropsAnOracleSynonymWithNoCompile plans a drop alone: there
// is no synonym left to compile.
func TestPlanService_DropsAnOracleSynonymWithNoCompile(t *testing.T) {
	c := qt.New(t)
	before := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "APP", Name: "S", Target: "APP.T1"}}

	result, err := synonym.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{
		Target: platform.Oracle, Identifiers: identifier.ForDialect(platform.Oracle),
		Changes: []schemaext.ChangeRecord{{Subject: before.Ref(), Value: &synonym.Change{Before: before}}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Contributions, qt.HasLen, 1)
	c.Assert(result.Contributions[0].Steps, qt.HasLen, 1)
	c.Assert(result.Contributions[0].Dependencies, qt.HasLen, 0)
}

// TestReverseService_PointsARetargetBack reverses a retarget to the target the
// database had before the change, which is what a rollback must recreate.
func TestReverseService_PointsARetargetBack(t *testing.T) {
	c := qt.New(t)
	before := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "orders", Target: "dbo.orders_v1"}}
	after := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: "orders", Target: "dbo.orders_v2"}}

	reversals, err := synonym.ReverseService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: platform.SQLServer,
		Changes: []schemaext.ChangeRecord{{Subject: before.Ref(), Value: &synonym.Change{Before: before, After: after}}}})

	c.Assert(err, qt.IsNil)
	c.Assert(reversals, qt.HasLen, 1)
	reversed := reversals[0].Change.Value.(*synonym.Change)
	c.Assert(reversed.After.Target, qt.Equals, "dbo.orders_v1")
	c.Assert(reversed.Before.Target, qt.Equals, "dbo.orders_v2")
}

// TestDeclaredObject_IsBoundToTheTargetsThatHaveSynonyms binds a declaration
// to SQL Server and Oracle, so a schema for another target leaves it out
// rather than refusing it.
func TestDeclaredObject_IsBoundToTheTargetsThatHaveSynonyms(t *testing.T) {
	c := qt.New(t)
	object := declared(synonym.Synonym{Name: "s", Target: "t"})
	c.Assert(object.Targets, qt.DeepEquals, []string{platform.SQLServer, platform.Oracle})
}

// TestValidateChange_AcceptsADefaultedSchema accepts a change whose read side
// left out the connection's default schema the declaration wrote, which a
// comparison pairs under the server's rules, and refuses two different
// schemas.
func TestValidateChange_AcceptsADefaultedSchema(t *testing.T) {
	c := qt.New(t)
	read := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "orders", Target: "dbo.orders_v1"}}
	inSales := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "sales", Name: "orders", Target: "dbo.orders_v1"}}
	declared := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "dbo", Name: "orders", Target: "dbo.orders_v2"}}

	c.Assert(synonym.ValidateChange(&synonym.Change{Before: read, After: declared}), qt.IsNil)
	c.Assert(synonym.ValidateChange(&synonym.Change{Before: inSales, After: declared}), qt.ErrorMatches, `.*operands name different synonyms`)
}

// TestSynonym_RefKeepsEveryByte pins that the identity a source and a read
// record a synonym under is its names as written. Under a case-sensitive
// collation [B] and [b] are two schemas, so a read of a synonym in each holds
// two objects; folded, the two keyed alike and the read refused the database
// as a duplicate feature identity (stokaro/ptah#6633). Whether two spellings
// are one synonym is [synonym.Synonym.RefWith]'s question.
func TestSynonym_RefKeepsEveryByte(t *testing.T) {
	c := qt.New(t)
	plain := synonym.Synonym{Schema: "b", Name: "s", Target: "dbo.orders"}.Ref()

	c.Assert(synonym.Synonym{Schema: "B", Name: "s", Target: "dbo.orders"}.Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(synonym.Synonym{Schema: " b", Name: "s", Target: "dbo.orders"}.Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(synonym.Synonym{Schema: "b ", Name: "s", Target: "dbo.orders"}.Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(plain.Schema.Source, qt.Equals, "b")
}

// TestDesiredSynonym_WithSchemaRenamed_HappyPath moves the alias and a target
// of the same database in the renamed schema. A target of another schema,
// another database or another server is another object, and one without a
// schema names none.
func TestDesiredSynonym_WithSchemaRenamed_HappyPath(t *testing.T) {
	tests := []struct{ name, schema, target, wantSchema, wantTarget string }{
		{name: "the alias and its target", schema: "b", target: "b.t", wantSchema: "a", wantTarget: "a.t"},
		{name: "a target of another schema", schema: "b", target: "dbo.t", wantSchema: "a", wantTarget: "dbo.t"},
		{name: "a target without a schema", schema: "b", target: "t", wantSchema: "a", wantTarget: "t"},
		{name: "a target of another database", schema: "b", target: "sales.b.t", wantSchema: "a", wantTarget: "sales.b.t"},
		{name: "a target of another server", schema: "b", target: "remote..b.t", wantSchema: "a", wantTarget: "remote..b.t"},
		{name: "an alias of another schema", schema: "c", target: "b.t", wantSchema: "c", wantTarget: "a.t"},
		{name: "a target with a quoted schema", schema: "b", target: "[b].[t]", wantSchema: "a", wantTarget: "a.[t]"},
		{name: "a target that only its quotes name on Oracle", schema: "b", target: `b."mixedCase"`, wantSchema: "a", wantTarget: `a."mixedCase"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: test.schema, Name: "s", Target: test.target}}
			want := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: test.wantSchema, Name: "s", Target: test.wantTarget}}

			ref, renamed := declared.WithSchemaRenamed(declared.Ref(), "b", "a")

			c.Assert(ref, qt.DeepEquals, want.Ref())
			c.Assert(renamed, qt.DeepEquals, schemaext.Value(want))
			c.Assert(declared.Schema, qt.Equals, test.schema)
			c.Assert(declared.Target, qt.Equals, test.target)
		})
	}
}
