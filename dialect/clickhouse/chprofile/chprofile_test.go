package chprofile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
)

func declared(definition chprofile.Definition) *chprofile.Desired {
	return &chprofile.Desired{Definition: definition}
}

func held(definition chprofile.Definition) *chprofile.Observed {
	return &chprofile.Observed{Definition: definition}
}

func settings(settings ...chprofile.Setting) chprofile.Definition {
	return chprofile.Definition{Settings: settings}
}

func compare(c *qt.C, desired map[string]*chprofile.Desired, current map[string]*chprofile.Observed, unread ...schemaext.SubjectCoverage) schemaext.ObjectComparisonResult {
	c.Helper()
	var declaredObjects, heldObjects []schemaext.Object
	for name, value := range desired {
		declaredObjects = append(declaredObjects, must.Must(chprofile.DesiredObject(name, value)))
	}
	for name, value := range current {
		heldObjects = append(heldObjects, must.Must(chprofile.ObservedObject(name, value)))
	}
	result, err := chprofile.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.ClickHouse, Identifiers: identifier.ForDialect(platform.ClickHouse), Kinds: []schemaext.Kind{chprofile.Kind},
		Desired: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(declaredObjects...))},
		Current: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(heldObjects...)),
			Coverage: must.Must(chprofile.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, unread))},
	})
	c.Assert(err, qt.IsNil)
	return result
}

// statements plans changes and renders each step in plan order.
func statements(c *qt.C, changes []schemaext.ChangeRecord) []string {
	c.Helper()
	planned, err := chprofile.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{Target: platform.ClickHouse, Changes: changes})
	c.Assert(err, qt.IsNil)
	registry := must.Must(renderer.NewExtensions(chprofile.Handlers()...))
	var rendered []string
	for _, contribution := range planned.Contributions {
		for _, step := range contribution.Steps {
			written, err := registry.Render(renderer.ExtensionContext{Target: platform.ClickHouse}, ast.StatementExtension, step.Payload.Payload)
			c.Assert(err, qt.IsNil)
			rendered = append(rendered, written...)
		}
	}
	return rendered
}

// The server stores a value in a form of its own, and one it makes of the
// declared literal is the same value.
func TestCompareObjects_SameProfile(t *testing.T) {
	tests := []struct {
		name           string
		declared, held chprofile.Setting
	}{
		{name: "a size", declared: chprofile.Setting{Name: "m", Value: "'10G'", Max: "'1Ki'"}, held: chprofile.Setting{Name: "m", Value: "10000000000", Max: "1024"}},
		{name: "a number in quotes", declared: chprofile.Setting{Name: "m", Value: "'5'"}, held: chprofile.Setting{Name: "m", Value: "5"}},
		{name: "a fraction", declared: chprofile.Setting{Name: "m", Value: "7.0"}, held: chprofile.Setting{Name: "m", Value: "7"}},
		{name: "a hexadecimal number", declared: chprofile.Setting{Name: "m", Value: "0x10"}, held: chprofile.Setting{Name: "m", Value: "16"}},
		{name: "a flag", declared: chprofile.Setting{Name: "m", Value: "1"}, held: chprofile.Setting{Name: "m", Value: "true"}},
		{name: "a value the server chooses", declared: chprofile.Setting{Name: "m", Value: "'auto'"}, held: chprofile.Setting{Name: "m", Value: "18"}},
		{name: "the default writability", declared: chprofile.Setting{Name: "m", Value: "1", Writability: chprofile.Writable}, held: chprofile.Setting{Name: "m", Value: "1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, map[string]*chprofile.Desired{"p": declared(settings(test.declared))}, map[string]*chprofile.Observed{"p": held(settings(test.held))})
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{{Kind: chprofile.ChangeKind, Matched: 1}})
		})
	}
}

// A change writes the clauses that differ and no other, and a clause the
// declaration leaves out is emptied with NONE.
func TestCompareObjects_ChangedProfile(t *testing.T) {
	base := chprofile.Definition{Inherit: []string{"a", "b"}, To: chschema.RoleSelection{Names: []string{"r"}},
		Settings: []chprofile.Setting{{Name: "max_threads", Value: "4", Min: "1"}, {Name: "readonly", Writability: chprofile.Const}}}
	change := func(edit func(*chprofile.Definition)) chprofile.Definition {
		changed := *held(base).Copy()
		edit(&changed.Definition)
		return changed.Definition
	}
	tests := []struct {
		name string
		want chprofile.Definition
		sql  string
	}{
		{name: "a bound", want: change(func(d *chprofile.Definition) { d.Settings[0].Min = "2" }), sql: "ALTER SETTINGS PROFILE p SETTINGS INHERIT a, INHERIT b, max_threads = 4 MIN 2, readonly CONST;"},
		{name: "a setting taken out", want: change(func(d *chprofile.Definition) { d.Settings = d.Settings[1:] }), sql: "ALTER SETTINGS PROFILE p SETTINGS INHERIT a, INHERIT b, readonly CONST;"},
		{name: "the order of the inherited profiles", want: change(func(d *chprofile.Definition) { d.Inherit = []string{"b", "a"} }), sql: "ALTER SETTINGS PROFILE p SETTINGS INHERIT b, INHERIT a, max_threads = 4 MIN 1, readonly CONST;"},
		{name: "no setting", want: chprofile.Definition{To: base.To}, sql: "ALTER SETTINGS PROFILE p SETTINGS NONE;"},
		{name: "whom it applies to", want: change(func(d *chprofile.Definition) { d.To = chschema.RoleSelection{All: true, Except: []string{"x y"}} }), sql: "ALTER SETTINGS PROFILE p TO ALL EXCEPT `x y`;"},
		{name: "nobody", want: change(func(d *chprofile.Definition) { d.To = chschema.RoleSelection{} }), sql: "ALTER SETTINGS PROFILE p TO NONE;"},
		{name: "both clauses", want: chprofile.Definition{Settings: []chprofile.Setting{{Name: "a.b", Value: "'x'"}}}, sql: "ALTER SETTINGS PROFILE p SETTINGS a.b = 'x' TO NONE;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, map[string]*chprofile.Desired{"p": declared(test.want)}, map[string]*chprofile.Observed{"p": held(base)})
			c.Assert(statements(c, result.Changes), qt.DeepEquals, []string{test.sql})
		})
	}
}

// ClickHouse 24.10 applies an inherited profile that stands after a setting
// over the setting, so the profile is written again in the declared order.
func TestCompareObjects_RewritesAnInheritedProfileThatWins(t *testing.T) {
	c := qt.New(t)
	definition := chprofile.Definition{Inherit: []string{"a"}, Settings: []chprofile.Setting{{Name: "max_threads", Value: "1"}}}
	current := held(definition)
	current.InheritLast = true

	result := compare(c, map[string]*chprofile.Desired{"p": declared(definition)}, map[string]*chprofile.Observed{"p": current})

	c.Assert(statements(c, result.Changes), qt.DeepEquals, []string{"ALTER SETTINGS PROFILE p SETTINGS INHERIT a, max_threads = 1;"})
}

// A profile the declaration does not name is kept and reported, and one a
// configuration file defines is undecided where it is declared.
func TestCompareObjects_LeavesOtherProfilesAlone(t *testing.T) {
	c := qt.New(t)
	result := compare(c,
		map[string]*chprofile.Desired{"readonly": declared(settings(chprofile.Setting{Name: "readonly", Value: "1"}))},
		map[string]*chprofile.Observed{"other": held(settings(chprofile.Setting{Name: "max_threads", Value: "1"}))},
		schemaext.SubjectCoverage{Kind: chprofile.Kind, Subject: chprofile.Ref("readonly"), Knowledge: chprofile.Configured("users_xml")},
		schemaext.SubjectCoverage{Kind: chprofile.Kind, Subject: chprofile.Ref("default"), Knowledge: chprofile.Configured("users_xml")},
	)

	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Unmanaged, qt.HasLen, 1)
	c.Assert(result.Unmanaged[0].Note(), qt.Equals, "ClickHouse settings profile other: the schema does not declare it, so nothing is planned for it; "+
		"DROP SETTINGS PROFILE in a migration removes it")
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{Kind: chprofile.Kind, Subject: chprofile.Ref("readonly"),
		Reason: "a configuration file of the server defines this settings profile (users_xml), and no statement can change it"}})
}

func TestReverseChanges(t *testing.T) {
	before := settings(chprofile.Setting{Name: "max_threads", Value: "1"})
	after := settings(chprofile.Setting{Name: "max_threads", Value: "2"})
	tests := []struct {
		name   string
		change chprofile.Change
		want   string
	}{
		{name: "a creation", change: chprofile.Change{After: declared(after)}, want: "DROP SETTINGS PROFILE p;"},
		{name: "a change", change: chprofile.Change{Before: held(before), After: declared(after)}, want: "ALTER SETTINGS PROFILE p SETTINGS max_threads = 1;"},
		{name: "a drop", change: chprofile.Change{Before: held(before)}, want: "CREATE SETTINGS PROFILE p SETTINGS max_threads = 1;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reversals, err := chprofile.ReverseService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: platform.ClickHouse,
				Changes: []schemaext.ChangeRecord{{Subject: chprofile.Ref("p"), Value: &test.change}}})
			c.Assert(err, qt.IsNil)
			c.Assert(statements(c, []schemaext.ChangeRecord{reversals[0].Change}), qt.DeepEquals, []string{test.want})
		})
	}
}

func TestDesiredObject_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		value *chprofile.Desired
		want  string
	}{
		{name: "nothing", want: ".*nil settings profile declaration"},
		{name: "a setting that stands twice", value: declared(settings(chprofile.Setting{Name: "a", Value: "1"}, chprofile.Setting{Name: "a", Value: "2"})), want: ".*states the setting a twice"},
		{name: "a setting that states nothing", value: declared(settings(chprofile.Setting{Name: "a"})), want: ".*states neither a value nor a constraint"},
		{name: "a value that is no literal", value: declared(settings(chprofile.Setting{Name: "a", Value: "1, b = 2"})), want: `.*the value of the setting a is a number, a string, true or false, not "1, b = 2"`},
		{name: "an unknown writability", value: declared(settings(chprofile.Setting{Name: "a", Writability: "LOCKED"})), want: `.*not "LOCKED"`},
		{name: "itself as a parent", value: declared(chprofile.Definition{Inherit: []string{"p"}}), want: `.*settings profile "p" inherits itself`},
		{name: "a parent twice", value: declared(chprofile.Definition{Inherit: []string{"a", "a"}}), want: `.*inherits "a" twice`},
		{name: "names beside ALL", value: declared(chprofile.Definition{To: chschema.RoleSelection{All: true, Names: []string{"r"}}}), want: ".*to all, or to all except the ones it names"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := chprofile.DesiredObject("p", test.value)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// Equal profiles encode to the same bytes, whatever order their sets have, and
// read back as they were written.
func TestCodecs_RoundTrip(t *testing.T) {
	c := qt.New(t)
	codec := chprofile.Codecs()[0]
	first := declared(chprofile.Definition{To: chschema.RoleSelection{Names: []string{"b", "a"}}, Settings: []chprofile.Setting{{Name: "b", Value: "1"}, {Name: "a", Max: "2"}}})
	second := declared(chprofile.Definition{To: chschema.RoleSelection{Names: []string{"a", "b"}}, Settings: []chprofile.Setting{{Name: "a", Max: "2"}, {Name: "b", Value: "1"}}})

	encoded := must.Must(codec.Encode(first))

	c.Assert(string(encoded), qt.Equals, `{"settings":[{"name":"a","max":"2"},{"name":"b","value":"1"}],"to":{"names":["a","b"]}}`)
	c.Assert(must.Must(codec.Encode(second)), qt.DeepEquals, encoded)
	c.Assert(first.Equal(second), qt.IsTrue)
	c.Assert(must.Must(codec.Decode(encoded)).(*chprofile.Desired).Equal(first), qt.IsTrue)
}
