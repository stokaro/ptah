package oratypeprovider_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
	"ptah.run/feature/oratype"
)

// TestPlanTypes_OrdersBothWindows pins the order a change set runs in: the
// domains it creates, the object types it creates and then the ones it
// replaces, each kind by name, before the tables; and the drops after them,
// domains first. Input order is the reverse of each, so the order is the
// plan's own.
func TestPlanTypes_OrdersBothWindows(t *testing.T) {
	c := qt.New(t)
	number := []oratype.Attribute{{Name: "n", Type: "NUMBER"}}
	request := planning(
		change(oratype.ObjectTypeKind, "gone_t", &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: number}}),
		change(oratype.DomainKind, "gone_d", &oratype.DomainChange{Before: &oratype.ObservedDomain{BaseType: "NUMBER"}}),
		change(oratype.ObjectTypeKind, "kept_t", &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: number},
			After: &oratype.DesiredObjectType{Attributes: []oratype.Attribute{{Name: "n", Type: "NUMBER(5)"}}}, Differs: []string{oratype.DiffAttributes}}),
		change(oratype.ObjectTypeKind, "b_t", &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: number}}),
		change(oratype.ObjectTypeKind, "a_t", &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: number}}),
		change(oratype.DomainKind, "b_d", &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER"}}),
		change(oratype.DomainKind, "a_d", &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER", Comment: "first"}}),
	)

	result, err := newRuntime(c).PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	creation, removal := windowsOf(stepsOf(c, result.Contributions))
	c.Assert(creation, qt.DeepEquals, []planned{
		{Subject: "domain a_d", Payload: &oratype.CreateDomain{Target: domainTarget("a_d"), BaseType: "NUMBER", Comment: "first"},
			Phase: featureplan.PhaseType, Effect: plangraph.Create},
		{Subject: "domain b_d", Payload: &oratype.CreateDomain{Target: domainTarget("b_d"), BaseType: "NUMBER"},
			Phase: featureplan.PhaseType, Effect: plangraph.Create},
		{Subject: "composite type a_t", Payload: &oratype.ReplaceObjectType{Target: objectTypeTarget("a_t"), Attributes: number},
			Phase: featureplan.PhaseType, Effect: plangraph.Create},
		{Subject: "composite type b_t", Payload: &oratype.ReplaceObjectType{Target: objectTypeTarget("b_t"), Attributes: number},
			Phase: featureplan.PhaseType, Effect: plangraph.Create},
		{Subject: "composite type kept_t", Payload: &oratype.ReplaceObjectType{Target: objectTypeTarget("kept_t"),
			Attributes: []oratype.Attribute{{Name: "n", Type: "NUMBER(5)"}}, Replaces: true},
			Phase: featureplan.PhaseType, Effect: plangraph.Alter},
	})
	c.Assert(removal, qt.DeepEquals, []planned{
		{Subject: "domain gone_d", Payload: &oratype.Drop{Target: domainTarget("gone_d")}, Phase: featureplan.PhaseType, Effect: plangraph.Drop},
		{Subject: "composite type gone_t", Payload: &oratype.Drop{Target: objectTypeTarget("gone_t")}, Phase: featureplan.PhaseType, Effect: plangraph.Drop},
	})
}

// TestPlanTypes_OrdersNestedTypesByWhatTheyName plans two object types, one an
// attribute of the other, with names that sort each way. The inner type is
// created and replaced before the outer one, and dropped after it: Oracle
// answers ORA-02303 to a DROP TYPE and a CREATE OR REPLACE TYPE while another
// type depends on it.
func TestPlanTypes_OrdersNestedTypesByWhatTheyName(t *testing.T) {
	const outer = "m_outer"
	number := []oratype.Attribute{{Name: "n", Type: "NUMBER"}}
	wider := []oratype.Attribute{{Name: "n", Type: "NUMBER(5)"}}
	tests := []struct {
		name  string
		inner string
	}{
		{name: "the inner name sorts first", inner: "a_inner"},
		{name: "the inner name sorts last", inner: "z_inner"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nested := []oratype.Attribute{{Name: "i", Type: strings.ToUpper(test.inner)}}
			subjects := func(changes ...schemaext.ChangeRecord) []string {
				result, err := newRuntime(c).PlanFeatures(c.Context(), planning(changes...))
				c.Assert(err, qt.IsNil)
				var names []string
				for _, step := range stepsOf(c, result.Contributions) {
					names = append(names, step.Subject)
				}
				return names
			}
			innerFirst := []string{"composite type " + test.inner, "composite type " + outer}

			created := subjects(
				change(oratype.ObjectTypeKind, outer, &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: nested}}),
				change(oratype.ObjectTypeKind, test.inner, &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: number}}))
			replaced := subjects(
				change(oratype.ObjectTypeKind, outer, &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: nested}}),
				change(oratype.ObjectTypeKind, test.inner, &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: number},
					After: &oratype.DesiredObjectType{Attributes: wider}, Differs: []string{oratype.DiffAttributes}}))
			dropped := subjects(
				change(oratype.ObjectTypeKind, test.inner, &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: number}}),
				change(oratype.ObjectTypeKind, outer, &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: nested}}))

			c.Assert(created, qt.DeepEquals, innerFirst)
			c.Assert(replaced, qt.DeepEquals, innerFirst)
			c.Assert(dropped, qt.DeepEquals, []string{innerFirst[1], innerFirst[0]})
		})
	}
}

// windowsOf splits steps into the creation window's and the removal window's,
// each in order. A host puts the two windows apart, so their relative order in
// the owner's own schedule says nothing.
func windowsOf(steps []planned) (creation, removal []planned) {
	for _, step := range steps {
		if step.Effect == plangraph.Drop {
			removal = append(removal, step)
			continue
		}
		creation = append(creation, step)
	}
	return creation, removal
}

// TestPlanTypes_RefusesAChangedDomain pins that a surviving domain whose base
// type or NOT NULL changed is refused by name rather than planned as nothing:
// Oracle's ALTER DOMAIN changes neither. Of several, the refusal names the
// lexicographically first whatever the input order.
func TestPlanTypes_RefusesAChangedDomain(t *testing.T) {
	tests := []struct {
		name    string
		differs []string
		want    string
	}{
		{name: "a base type", differs: []string{oratype.DiffBaseType},
			want: `oracle: domain a_d: Oracle cannot change its base type in place, since ALTER DOMAIN changes only a domain's DISPLAY, ORDER and annotations; .*`},
		{name: "NOT NULL", differs: []string{oratype.DiffNotNull},
			want: `oracle: domain a_d: Oracle cannot change its NOT NULL in place, .*`},
		{name: "both", differs: []string{oratype.DiffBaseType, oratype.DiffNotNull},
			want: `oracle: domain a_d: Oracle cannot change its base type and its NOT NULL in place, .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			changed := func(name string) schemaext.ChangeRecord {
				return change(oratype.DomainKind, name, &oratype.DomainChange{Before: &oratype.ObservedDomain{BaseType: "NUMBER"},
					After: &oratype.DesiredDomain{BaseType: "NUMBER(5)", NotNull: true}, Differs: test.differs})
			}
			request := planning(changed("z_d"), changed("a_d"),
				change(oratype.DomainKind, "new_d", &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER"}}))

			result, err := newRuntime(c).PlanFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Contributions, qt.HasLen, 0)
			c.Assert(result.Diagnostics, qt.HasLen, 1)
			c.Assert(*result.Diagnostics[0].Change, qt.Equals, 1)
			c.Assert(result.Diagnostics[0].Problem.Code, qt.Equals, schemavalidation.UnsupportedFeature)
			c.Assert(result.Diagnostics[0].Problem.Kind, qt.Equals, string(oratype.DomainChangeKind))
			c.Assert(result.Diagnostics[0].Problem.Object, qt.Equals, "a_d")
			c.Assert(result.Diagnostics[0].Problem.Message, qt.Matches, test.want)
		})
	}
}

// TestPlanTypes_ReplacesAChangedObjectType is the control: a surviving object
// type whose attributes changed is planned as the one statement Oracle has for
// it.
func TestPlanTypes_ReplacesAChangedObjectType(t *testing.T) {
	c := qt.New(t)
	number := []oratype.Attribute{{Name: "n", Type: "NUMBER"}}
	request := planning(change(oratype.ObjectTypeKind, "t", &oratype.ObjectTypeChange{Before: &oratype.ObservedObjectType{Attributes: number},
		After: &oratype.DesiredObjectType{Attributes: []oratype.Attribute{{Name: "n", Type: "NUMBER(5)"}}}, Differs: []string{oratype.DiffAttributes}}))

	result, err := newRuntime(c).PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Changes, qt.HasLen, 1)
	c.Assert(result.Changes[0].Steps, qt.HasLen, 1)
	c.Assert(result.Changes[0].Strategy, qt.Matches, `replace the object type with CREATE OR REPLACE TYPE, .*`)
}

// TestPlanTypes_RefusesADomainOracle21CannotCreate pins the refusal of a
// creation the target has no statement for, naming the lexicographically
// first domain whatever the input order, and leaving an object type it can
// create unrefused.
func TestPlanTypes_RefusesADomainOracle21CannotCreate(t *testing.T) {
	c := qt.New(t)
	request := planning(
		change(oratype.ObjectTypeKind, "a_t", &oratype.ObjectTypeChange{After: &oratype.DesiredObjectType{Attributes: []oratype.Attribute{{Name: "n", Type: "NUMBER"}}}}),
		change(oratype.DomainKind, "z_d", &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER"}}),
		change(oratype.DomainKind, "m_d", &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER"}}),
	)
	request.Capabilities = capability.Oracle21()

	result, err := oratype.PlanService{}.PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Contributions, qt.HasLen, 0)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(*result.Diagnostics[0].Change, qt.Equals, 2)
	c.Assert(result.Diagnostics[0].Problem.Code, qt.Equals, schemavalidation.UnsupportedFeature)
	c.Assert(result.Diagnostics[0].Problem.Kind, qt.Equals, string(oratype.DomainChangeKind))
	c.Assert(result.Diagnostics[0].Problem.Message, qt.Matches, `oracle: CREATE DOMAIN m_d: this target does not create it, .*`)
}

// TestPlanTypes_RefusesADomainInASchemaOnce pins the spelling of a refused
// domain whose declaration names a schema: the message and the diagnostic's
// object both write schema.name, so the error names the domain once.
func TestPlanTypes_RefusesADomainInASchemaOnce(t *testing.T) {
	c := qt.New(t)
	request := planning(schemaext.ChangeRecord{Subject: oratype.Ref(oratype.DomainKind, "app", "m_d"),
		Value: &oratype.DomainChange{After: &oratype.DesiredDomain{BaseType: "NUMBER"}}})
	request.Capabilities = capability.Oracle21()

	result, err := oratype.PlanService{}.PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Problem.Object, qt.Equals, "app.m_d")
	c.Assert(result.Err(request), qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(result.Err(request).Error(), qt.Equals, "oracle: CREATE DOMAIN app.m_d: this target does not create it, and a column declared "+
		"with the type would be left naming something the server has no definition of; scope the declaration to the dialects that host it")
}

// TestPlanDeclarations_CreatesATypeAnotherNamesFirst pins a whole-schema
// render: domains, then object types, each by name, except that a type
// another one names is created first.
func TestPlanDeclarations_CreatesATypeAnotherNamesFirst(t *testing.T) {
	c := qt.New(t)
	request := featureplan.DeclarationRequest{Target: planning().Target, Identifiers: planning().Identifiers, Capabilities: capability.Oracle23(),
		Objects: []schemaext.Object{
			declared("a_t", &oratype.DesiredObjectType{Attributes: []oratype.Attribute{{Name: "inner", Type: "c_t"}}}),
			declared("b_d", &oratype.DesiredDomain{BaseType: "NUMBER"}),
			declared("c_t", &oratype.DesiredObjectType{Attributes: []oratype.Attribute{{Name: "n", Type: "NUMBER"}}}),
		}}

	result, err := newRuntime(c).PlanDeclarations(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	steps := stepsOf(c, result.Contributions)
	subjects := make([]string, 0, len(steps))
	for _, step := range steps {
		subjects = append(subjects, step.Subject)
	}
	c.Assert(subjects, qt.DeepEquals, []string{"domain b_d", "composite type c_t", "composite type a_t"})
}
