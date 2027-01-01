package mssqlproperty_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/engine"
)

func property(schema, table, column, name, value string) mssqlproperty.Property {
	return mssqlproperty.Property{Schema: schema, Table: table, Column: column, Name: name, Value: value}
}

func render(c *qt.C, action mssqlproperty.Action, declared mssqlproperty.DesiredProperty) []string {
	registry := must.Must(renderer.NewExtensions(mssqlproperty.Handlers()...))
	statements, err := registry.Render(renderer.ExtensionContext{Target: platform.SQLServer, Capabilities: capability.SQLServer2022()},
		ast.StatementExtension, &mssqlproperty.Operation{Action: action, Property: declared})
	c.Assert(err, qt.IsNil)
	return statements
}

// TestOperation_WritesTheAddressLevelByLevel pins the procedure each action
// runs and the address it writes: no level for the database's own property,
// one more level for each of schema, table and column, every argument a
// string literal with its quotes doubled, and no value for a drop, which
// sp_dropextendedproperty refuses (`has too many arguments specified`).
func TestOperation_WritesTheAddressLevelByLevel(t *testing.T) {
	tests := []struct {
		name     string
		action   mssqlproperty.Action
		property mssqlproperty.Property
		want     string
	}{
		{name: "database scope passes no level", action: mssqlproperty.Add, property: property("", "", "", "ptah_db", "on"),
			want: "EXEC sp_addextendedproperty @name = N'ptah_db', @value = N'on';"},
		{name: "schema scope passes level 0 alone", action: mssqlproperty.Add, property: property("app", "", "", "ptah_flag", "on"),
			want: "EXEC sp_addextendedproperty @name = N'ptah_flag', @value = N'on', @level0type = N'SCHEMA', @level0name = N'app';"},
		{name: "column scope adds levels 1 and 2", action: mssqlproperty.Add, property: property("app", "docs", "title", "ptah_flag", "on"),
			want: "EXEC sp_addextendedproperty @name = N'ptah_flag', @value = N'on', @level0type = N'SCHEMA', @level0name = N'app', " +
				"@level1type = N'TABLE', @level1name = N'docs', @level2type = N'COLUMN', @level2name = N'title';"},
		{name: "an update names the update procedure", action: mssqlproperty.Update, property: property("app", "docs", "", "ptah_flag", "off"),
			want: "EXEC sp_updateextendedproperty @name = N'ptah_flag', @value = N'off', @level0type = N'SCHEMA', @level0name = N'app', " +
				"@level1type = N'TABLE', @level1name = N'docs';"},
		{name: "a drop passes no value", action: mssqlproperty.Drop, property: property("app", "docs", "", "ptah_flag", "ignored"),
			want: "EXEC sp_dropextendedproperty @name = N'ptah_flag', @level0type = N'SCHEMA', @level0name = N'app', " +
				"@level1type = N'TABLE', @level1name = N'docs';"},
		{name: "quotes are doubled in every literal", action: mssqlproperty.Add, property: property("o'brien", "d'oh", "c'est", "it's", "va'lue"),
			want: "EXEC sp_addextendedproperty @name = N'it''s', @value = N'va''lue', @level0type = N'SCHEMA', @level0name = N'o''brien', " +
				"@level1type = N'TABLE', @level1name = N'd''oh', @level2type = N'COLUMN', @level2name = N'c''est';"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(render(c, test.action, mssqlproperty.DesiredProperty{Property: test.property}), qt.DeepEquals, []string{test.want})
		})
	}
}

// TestOperation_WritesTheCommentAboveTheStatement keeps a declaration's
// documentation in the script.
func TestOperation_WritesTheCommentAboveTheStatement(t *testing.T) {
	c := qt.New(t)
	got := render(c, mssqlproperty.Add, mssqlproperty.DesiredProperty{Property: property("", "", "", "ptah_db", "on"), Comment: "why"})
	c.Assert(got, qt.DeepEquals, []string{"-- why", "EXEC sp_addextendedproperty @name = N'ptah_db', @value = N'on';"})
}

// TestOperation_FailurePath refuses an address no statement can compose and
// another target.
func TestOperation_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		target string
		op     *mssqlproperty.Operation
		want   string
	}{
		{name: "a table without its schema", target: platform.SQLServer,
			op:   &mssqlproperty.Operation{Action: mssqlproperty.Add, Property: mssqlproperty.DesiredProperty{Property: property("", "docs", "", "p", "v")}},
			want: `(?s).*names table "docs" and no schema.*`},
		{name: "a column without its table", target: platform.SQLServer,
			op:   &mssqlproperty.Operation{Action: mssqlproperty.Add, Property: mssqlproperty.DesiredProperty{Property: property("app", "", "title", "p", "v")}},
			want: `(?s).*names column "title" and no table.*`},
		{name: "an unknown action", target: platform.SQLServer,
			op:   &mssqlproperty.Operation{Action: "rename", Property: mssqlproperty.DesiredProperty{Property: property("app", "", "", "p", "v")}},
			want: `(?s).*has action "rename".*`},
		{name: "another target", target: platform.Postgres,
			op:   &mssqlproperty.Operation{Action: mssqlproperty.Add, Property: mssqlproperty.DesiredProperty{Property: property("app", "", "", "p", "v")}},
			want: `(?s).*postgres.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := must.Must(renderer.NewExtensions(mssqlproperty.Handlers()...))
			got, err := registry.Render(renderer.ExtensionContext{Target: test.target, Capabilities: capability.ForDialect(test.target)}, ast.StatementExtension, test.op)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}

func objects(c *qt.C, values ...schemaext.Object) schemaext.Objects {
	c.Helper()
	return must.Must(schemaext.NewObjects(values...))
}

func complete(representation schemaext.Representation, subjects ...schemaext.SubjectCoverage) schemaext.Coverage {
	return must.Must(mssqlproperty.Coverage(representation, schemaext.Knowledge{State: schemaext.Complete}, subjects))
}

// folding are SQL Server's identifier rules under its default collation,
// which folds case. A connected server's collation answers how names compare.
func folding() identifier.Semantics {
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.TableNames = identifier.ComparisonASCIIInsensitive
	semantics.ColumnNames = identifier.ComparisonASCIIInsensitive
	return semantics
}

func compare(c *qt.C, desired, current schemaext.ObjectState) schemaext.ObjectComparisonResult {
	c.Helper()
	result, err := mssqlproperty.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: folding(), Kinds: []schemaext.Kind{mssqlproperty.Kind},
		Desired: desired, Current: current,
	})
	c.Assert(err, qt.IsNil)
	return result
}

func declared(p mssqlproperty.Property) schemaext.Object {
	return mssqlproperty.DeclaredObject(mssqlproperty.DesiredProperty{Property: p})
}

func observed(p mssqlproperty.Property) schemaext.Object {
	return mssqlproperty.ObservedObject(mssqlproperty.ObservedProperty{Property: p, ValueType: "nvarchar"})
}

// TestCompareService_Changes covers each comparison outcome. A property is
// one property however a side spells its address under a collation that folds
// case, as SQL Server's default does; a changed value is a change in place;
// and a property
// the database holds and the declaration leaves out is dropped only where the
// source can declare one.
func TestCompareService_Changes(t *testing.T) {
	flag := property("app", "docs", "title", "ptah_flag", "on")
	shouted := property("APP", "Docs", "TITLE", "PTAH_FLAG", "on")
	changed := property("app", "docs", "title", "ptah_flag", "off")
	tests := []struct {
		name            string
		desired         schemaext.ObjectState
		current         schemaext.ObjectState
		changes         int
		before, after   *mssqlproperty.Property
		desiredProperty int
	}{
		{name: "added", desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(flag)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Coverage: complete(schemaext.Observed)}, changes: 1, after: &flag, desiredProperty: 1},
		{name: "spelled in another case", desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(shouted)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}, desiredProperty: 1},
		{name: "value changed", desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(changed)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)},
			changes: 1, before: &flag, after: &changed, desiredProperty: 1},
		{name: "dropped where the source declares properties", desired: schemaext.ObjectState{Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}, changes: 1, before: &flag},
		{name: "adopted where the source cannot declare one",
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}, desiredProperty: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, test.desired, test.current)
			c.Assert(result.Changes, qt.HasLen, test.changes)
			c.Assert(result.Desired.Objects.Len(), qt.Equals, test.desiredProperty)
			for _, record := range result.Changes {
				change := record.Value.(*mssqlproperty.Change)
				c.Assert(change.Before != nil, qt.Equals, test.before != nil)
				c.Assert(change.After != nil, qt.Equals, test.after != nil)
			}
		})
	}
}

// TestValidateChange_HappyPath accepts a change whose two sides the comparison
// paired. Which spellings are one name is the collation's answer: one that
// ignores accents has `Café` and `Cafe` as one table.
func TestValidateChange_HappyPath(t *testing.T) {
	tests := []struct{ name, held, declared string }{
		{name: "one spelling", held: "docs", declared: "docs"},
		{name: "another letter case", held: "Docs", declared: "docs"},
		{name: "an accent", held: "Café", declared: "Cafe"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := mssqlproperty.ValidateChange(&mssqlproperty.Change{
				Before: &mssqlproperty.ObservedProperty{Property: property("app", test.held, "", "owner", "a")},
				After:  &mssqlproperty.DesiredProperty{Property: property("app", test.declared, "", "owner", "b")},
			})

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestValidateChange_FailurePath refuses a change whose sides are on objects of
// different kinds, which no collation makes one property.
func TestValidateChange_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		declared mssqlproperty.Property
	}{
		{name: "a table and its column", declared: property("app", "docs", "title", "owner", "b")},
		{name: "a table and its schema", declared: property("app", "", "", "owner", "b")},
		{name: "a table and the database", declared: property("", "", "", "owner", "b")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := mssqlproperty.ValidateChange(&mssqlproperty.Change{
				Before: &mssqlproperty.ObservedProperty{Property: property("app", "docs", "", "owner", "a")},
				After:  &mssqlproperty.DesiredProperty{Property: test.declared},
			})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, `.*operands name properties of different kinds of object`)
		})
	}
}

// TestCompareService_LeavesAnUnwritableValueAlone declines a property the read
// found under a value type Ptah cannot write back, in both directions: no add
// for a declaration of it, and no drop where the declaration leaves it out.
func TestCompareService_LeavesAnUnwritableValueAlone(t *testing.T) {
	flag := property("app", "docs", "", "ptah_flag", "on")
	current := schemaext.ObjectState{Coverage: complete(schemaext.Observed,
		schemaext.SubjectCoverage{Kind: mssqlproperty.Kind, Subject: flag.Ref(), Knowledge: mssqlproperty.UnrepresentableValue("int")})}
	c := qt.New(t)
	result := compare(c, schemaext.ObjectState{Objects: objects(c, declared(flag)), Coverage: complete(schemaext.Desired)}, current)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{Kind: mssqlproperty.Kind, Subject: flag.Ref(), Reason: mssqlproperty.UnrepresentableValue("int").Reason}})
	silent := compare(c, schemaext.ObjectState{Coverage: complete(schemaext.Desired)}, current)
	c.Assert(silent.Changes, qt.HasLen, 0)
	c.Assert(silent.Undecided, qt.HasLen, 0)
}

// propertyRuntime selects the extended property owner on SQL Server and
// nothing else, so the engine checks each count the owner states against its
// changes.
func propertyRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	return must.Must(engine.New(engine.Provider{ID: mssqlproperty.Owner, Targets: []engine.Target{{Name: platform.SQLServer}},
		Codecs: mssqlproperty.Codecs(),
		Comparisons: []engine.ObjectComparison{{Target: platform.SQLServer, Kinds: []schemaext.Kind{mssqlproperty.Kind},
			ChangeKinds: []schemaext.Kind{mssqlproperty.ChangeKind}, Service: mssqlproperty.CompareService{}}},
	}))
}

// TestCompareService_CountsWhatItCompares pins the counts the inventory
// reports for extended properties: a property both sides hold is matched
// whether or not its value differs, an addition is added and a drop removed,
// and a property the comparison adopts or leaves alone because its value
// cannot be written back is counted on neither side, so a database that
// agrees counts what the declaration does.
func TestCompareService_CountsWhatItCompares(t *testing.T) {
	flag := property("app", "docs", "title", "ptah_flag", "on")
	shouted := property("APP", "Docs", "TITLE", "PTAH_FLAG", "on")
	changed := property("app", "docs", "title", "ptah_flag", "off")
	added := property("app", "docs", "", "ptah_owner", "billing")
	dropped := property("app", "docs", "body", "ptah_flag", "on")
	unwritable := schemaext.SubjectCoverage{Kind: mssqlproperty.Kind, Subject: flag.Ref(), Knowledge: mssqlproperty.UnrepresentableValue("int")}
	tests := []struct {
		name             string
		desired, current schemaext.ObjectState
		want             schemaext.ObjectCount
		changes          int
	}{
		{name: "a property spelled in another case", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind, Matched: 1},
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(shouted)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}},
		{name: "a changed value", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind, Matched: 1}, changes: 1,
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(changed)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}},
		{name: "an addition, a drop and a match", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind, Matched: 1, Added: 1, Removed: 1}, changes: 2,
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(flag), declared(added)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag), observed(dropped)), Coverage: complete(schemaext.Observed)}},
		{name: "a property adopted where the source cannot declare one", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind},
			current: schemaext.ObjectState{Objects: objects(qt.New(t), observed(flag)), Coverage: complete(schemaext.Observed)}},
		{name: "a declaration of a value that cannot be written back", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind},
			desired: schemaext.ObjectState{Objects: objects(qt.New(t), declared(flag)), Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Coverage: complete(schemaext.Observed, unwritable)}},
		{name: "a value that cannot be written back and no declaration", want: schemaext.ObjectCount{Kind: mssqlproperty.ChangeKind},
			desired: schemaext.ObjectState{Coverage: complete(schemaext.Desired)},
			current: schemaext.ObjectState{Coverage: complete(schemaext.Observed, unwritable)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := propertyRuntime(c).CompareObjects(t.Context(), schemaext.ObjectComparisonRequest{
				Target: platform.SQLServer, Identifiers: folding(), Desired: test.desired, Current: test.current})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, test.changes)
			c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{test.want})
		})
	}
}

// TestPlanService_OrdersAroundTheOwner plans each change as one statement in
// the dependent window that reads the table or column the property is on,
// which orders it after the owner's creation and before its drop.
func TestPlanService_OrdersAroundTheOwner(t *testing.T) {
	c := qt.New(t)
	semantics := identifier.ForDialect(platform.SQLServer)
	flag := mssqlproperty.DesiredProperty{Property: property("app", "docs", "title", "ptah_flag", "on")}
	result, err := mssqlproperty.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{
		Target: platform.SQLServer, Identifiers: semantics,
		Changes: []schemaext.ChangeRecord{{Subject: flag.Ref(), Value: &mssqlproperty.Change{After: &flag}}},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Contributions, qt.HasLen, 1)
	step := result.Contributions[0].Steps[0]
	c.Assert(step.Payload.Phase, qt.Equals, featureplan.PhaseDependent)
	c.Assert(step.Effects, qt.DeepEquals, []plangraph.Effect{
		{Subject: flag.RefWith(semantics), Action: plangraph.Create},
		{Subject: objectidentity.NewBuilder(semantics).ColumnParts("app", "docs", "title"), Action: plangraph.Read},
	})
}

func TestRefAddressKeepsTableAndColumnBoundaries(t *testing.T) {
	for _, row := range []struct{ table, column string }{
		{"Table With Spaces", "Column With Spaces"},
		{`A"B`, `C"D`},
		{"Table With Spaces", ""},
	} {
		t.Run(row.table+row.column, func(t *testing.T) {
			c := qt.New(t)
			original := property("App", row.table, row.column, "Note", "value")
			ref := original.Ref()
			c.Assert(ref.Signature.Values()[0].Source, qt.Equals, row.table)
			c.Assert(ref.Signature.Values()[1].Source, qt.Equals, row.column)
			address, ok := mssqlproperty.RefAddress(ref)
			c.Assert(ok, qt.IsTrue)
			c.Assert(address.Table, qt.Equals, row.table)
			c.Assert(address.Column, qt.Equals, row.column)
			c.Assert(address.Schema, qt.Equals, "App")
		})
	}
	c := qt.New(t)
	left, right := property("App", "a b", "c", "Note", ""), property("App", "a", "b c", "Note", "")
	c.Assert(left.Ref().Equal(right.Ref()), qt.IsFalse)
}

// TestProperty_RefKeepsEveryByte pins that the identity a source and a read
// record a property under is its address as written. Under a case-sensitive
// collation [B] and [b] are two schemas, so a read of a property on [B].[t]
// and one on [b].[t] holds two objects; folded, the two keyed alike and the
// read refused the database as a duplicate feature identity
// (stokaro/ptah#6633). Whether two spellings are one property is
// [mssqlproperty.Property.RefWith]'s question.
func TestProperty_RefKeepsEveryByte(t *testing.T) {
	c := qt.New(t)
	plain := property("b", "t", "", "MS_Description", "x").Ref()

	c.Assert(property("B", "t", "", "MS_Description", "x").Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(property(" b", "t", "", "MS_Description", "x").Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(property("b", "t ", "", "MS_Description", "x").Ref().Key(), qt.Not(qt.Equals), plain.Key())
	c.Assert(plain.Schema.Source, qt.Equals, "b")
}

// TestDesiredProperty_WithSchemaRenamed_HappyPath moves a property of the
// renamed schema at every level, and leaves one of another schema and one of
// the database.
func TestDesiredProperty_WithSchemaRenamed_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		declared, want mssqlproperty.Property
	}{
		{name: "on the schema", declared: property("b", "", "", "team", "x"), want: property("a", "", "", "team", "x")},
		{name: "on a table", declared: property("b", "t", "", "team", "x"), want: property("a", "t", "", "team", "x")},
		{name: "on a column", declared: property("b", "t", "id", "team", "x"), want: property("a", "t", "id", "team", "x")},
		{name: "in another schema", declared: property("c", "b", "b", "b", "b"), want: property("c", "b", "b", "b", "b")},
		{name: "on the database", declared: property("", "", "", "team", "x"), want: property("", "", "", "team", "x")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &mssqlproperty.DesiredProperty{Property: test.declared}

			ref, renamed := declared.WithSchemaRenamed(declared.Ref(), "b", "a")

			c.Assert(ref, qt.DeepEquals, test.want.Ref())
			c.Assert(renamed, qt.DeepEquals, schemaext.Value(&mssqlproperty.DesiredProperty{Property: test.want}))
			c.Assert(declared.Property, qt.DeepEquals, test.declared)
		})
	}
}
