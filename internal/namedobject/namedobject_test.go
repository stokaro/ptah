package namedobject_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/feature/synonym"
)

// owners are the two owners that use the shared implementation, each with one
// object in both models and a change that adds it, drops it and changes its
// value.
var owners = []struct {
	name                   string
	kind                   schemaext.Kind
	subject                objectidentity.ID
	desired, observed      schemaext.Value
	added, dropped, change schemaext.ChangeValue
	reverse                schemaext.ReversalService
	convert                schemaext.ConversionService
	report                 schemaext.ReportingService
}{
	{
		name: "synonym", kind: synonym.Kind, subject: synonym.Synonym{Name: "s"}.Ref(),
		desired: wantedSynonym("dbo.t"), observed: heldSynonym("dbo.t"),
		added:   &synonym.Change{After: wantedSynonym("dbo.t")},
		dropped: &synonym.Change{Before: heldSynonym("dbo.t")},
		change:  &synonym.Change{Before: heldSynonym("dbo.old"), After: wantedSynonym("dbo.t")},
		reverse: synonym.ReverseService{}, convert: synonym.ConvertService{}, report: synonym.ReportService{},
	},
	{
		name: "extended property", kind: mssqlproperty.Kind, subject: mssqlproperty.Property{Name: "p"}.Ref(),
		desired: wantedProperty("text"), observed: heldProperty("text"),
		added:   &mssqlproperty.Change{After: wantedProperty("text")},
		dropped: &mssqlproperty.Change{Before: heldProperty("text")},
		change:  &mssqlproperty.Change{Before: heldProperty("old"), After: wantedProperty("text")},
		reverse: mssqlproperty.ReverseService{}, convert: mssqlproperty.ConvertService{}, report: mssqlproperty.ReportService{},
	},
}

func wantedSynonym(target string) *synonym.DesiredSynonym {
	return &synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: "s", Target: target}}
}

func heldSynonym(target string) *synonym.ObservedSynonym {
	return &synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "s", Target: target}}
}

func wantedProperty(value string) *mssqlproperty.DesiredProperty {
	return &mssqlproperty.DesiredProperty{Property: mssqlproperty.Property{Name: "p", Value: value}}
}

func heldProperty(value string) *mssqlproperty.ObservedProperty {
	return &mssqlproperty.ObservedProperty{Property: mssqlproperty.Property{Name: "p", Value: value}, ValueType: "nvarchar"}
}

// Only a drop takes the object away, so an additive apply keeps the rest.
func TestChange_OnlyADropRemovesState(t *testing.T) {
	for _, owner := range owners {
		t.Run(owner.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaext.RemovesState(owner.dropped), qt.IsTrue)
			c.Assert(schemaext.RemovesState(owner.added), qt.IsFalse)
			c.Assert(schemaext.RemovesState(owner.change), qt.IsFalse)
		})
	}
}

// The forward state says what the plan leaves: the declared object, and its
// absence once it is dropped.
func TestReverse_StatesWhatTheForwardPlanLeaves(t *testing.T) {
	for _, owner := range owners {
		t.Run(owner.name, func(t *testing.T) {
			c := qt.New(t)

			reversed, err := owner.reverse.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: "sqlserver",
				Changes: []schemaext.ChangeRecord{{Subject: owner.subject, Value: owner.added}, {Subject: owner.subject, Value: owner.dropped}}})

			c.Assert(err, qt.IsNil)
			c.Assert(reversed, qt.HasLen, 2)
			c.Assert(reversed[0].ForwardState, qt.DeepEquals,
				[]schemaext.ProjectedValue{{Placement: schemaext.ObjectPlacement, Kind: owner.kind, Value: owner.observed}})
			c.Assert(schemaext.RemovesState(reversed[0].Change.Value), qt.IsTrue)
			c.Assert(reversed[1].ForwardState, qt.DeepEquals,
				[]schemaext.ProjectedValue{{Placement: schemaext.ObjectPlacement, Kind: owner.kind}})
			c.Assert(schemaext.RemovesState(reversed[1].Change.Value), qt.IsFalse)
		})
	}
}

func TestConvert_ReachesTheOtherModelAndBack(t *testing.T) {
	for _, owner := range owners {
		t.Run(owner.name, func(t *testing.T) {
			c := qt.New(t)

			observed, err := owner.convert.ConvertFeatures(c.Context(), schemaext.ConversionRequest{Target: "sqlserver",
				From: schemaext.Desired, To: schemaext.Observed, Values: []schemaext.Value{owner.desired}})
			c.Assert(err, qt.IsNil)
			c.Assert(observed, qt.DeepEquals, []schemaext.Value{owner.observed})
			desired, err := owner.convert.ConvertFeatures(c.Context(), schemaext.ConversionRequest{Target: "sqlserver",
				From: schemaext.Observed, To: schemaext.Desired, Values: observed})
			c.Assert(err, qt.IsNil)
			c.Assert(desired, qt.DeepEquals, []schemaext.Value{owner.desired})
		})
	}
}

// A batch states one representation, and a value of the other is no part of
// it.
func TestServices_RefuseTheOtherRepresentation(t *testing.T) {
	for _, owner := range owners {
		t.Run(owner.name, func(t *testing.T) {
			c := qt.New(t)

			reported, err := owner.report.ReportValues(c.Context(), schemaext.ReportingRequest{
				Representation: schemaext.Desired, Values: []schemaext.Value{owner.desired, owner.observed}})
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, `.*expected a desired `+owner.name+`, got \*.*`)
			c.Assert(reported, qt.IsNil)
			converted, err := owner.convert.ConvertFeatures(c.Context(), schemaext.ConversionRequest{Target: "sqlserver",
				From: schemaext.Observed, To: schemaext.Desired, Values: []schemaext.Value{owner.desired}})
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, `.*expected an observed `+owner.name+`, got \*.*`)
			c.Assert(converted, qt.IsNil)
		})
	}
}
