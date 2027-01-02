package schemadiff_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/migration/schemadiff"
)

func TestIncompleteComparisonErrorRetainsIndependentEvidence(t *testing.T) {
	c := qt.New(t)
	limits := schemadiff.Diagnostics{
		Common: []coverage.Object{{Kind: coverage.Role, Name: "reader", Reason: coverage.NotInspected}},
		Features: []schemaext.UndecidedChange{{Kind: "test/stream", Reason: "unobserved namespace",
			Subject: objectidentity.NewBuilder(identifier.ForDialect("ydb")).TableParts("", "events"),
		}},
	}
	err := limits.Err()
	c.Assert(err, qt.ErrorIs, schemadiff.ErrIncompleteComparison)
	var incomplete *schemadiff.IncompleteComparisonError
	c.Assert(err, qt.ErrorAs, &incomplete)
	c.Assert(incomplete.Diagnostics, qt.DeepEquals, limits)
	limits.Common[0].Name = "mutated"
	limits.Features[0].Reason = "mutated"
	c.Assert(incomplete.Diagnostics.Common[0].Name, qt.Equals, "reader")
	c.Assert(incomplete.Diagnostics.Features[0].Reason, qt.Equals, "unobserved namespace")
	c.Assert(err.Error(), qt.Contains, "unobserved namespace")
	c.Assert(err.Error(), qt.Contains, `table "events"`)
	c.Assert((schemadiff.Diagnostics{}).Err(), qt.IsNil)
}

func TestDiagnosticJSONPreservesQualifiedAndLiteralIdentities(t *testing.T) {
	c := qt.New(t)
	builder := objectidentity.NewBuilder(identifier.ForDialect("ydb"))
	limits := schemadiff.Diagnostics{Features: []schemaext.UndecidedChange{
		{Kind: "test/stream", Subject: builder.TableParts("", "audit.events"), Reason: "not inspected"},
		{Kind: "test/stream", Subject: builder.TableParts("audit", "events"), Reason: "not represented"},
	}}
	document, err := json.Marshal(limits)
	c.Assert(err, qt.IsNil)
	var restored schemadiff.Diagnostics
	c.Assert(json.Unmarshal(document, &restored), qt.IsNil)
	c.Assert(restored, qt.DeepEquals, limits)
	c.Assert(restored.Features[0].Subject.Key(), qt.Not(qt.Equals), restored.Features[1].Subject.Key())
	c.Assert(restored.Empty(), qt.IsFalse)
	c.Assert(restored.Count(), qt.Equals, 2)
}

// A part neither side states is no limit: the comparison is complete with it, and
// every copy a surface reports from carries it. An encoded report does not.
func TestDiagnosticsKeepAnUnstatedPartBesideTheLimits(t *testing.T) {
	c := qt.New(t)
	part := schemaext.UnstatedPart{Label: "value", Name: "password", Reason: "nobody states it"}
	diagnostics := schemadiff.Diagnostics{Unstated: []schemaext.UnstatedPart{part}}

	c.Assert(diagnostics.Empty(), qt.IsTrue)
	c.Assert(diagnostics.Count(), qt.Equals, 0)
	c.Assert(diagnostics.Err(), qt.IsNil)
	c.Assert(diagnostics.Clone(), qt.DeepEquals, diagnostics)
	c.Assert(diagnostics.Partial(), qt.DeepEquals, diagnostics)
	c.Assert(diagnostics.Unknown().Unstated, qt.HasLen, 0)
	document, err := json.Marshal(diagnostics)
	c.Assert(err, qt.IsNil)
	c.Assert(string(document), qt.Equals, "{}")
}

// A limit on a part of an object is no unknown object: the two are told apart,
// and an error names both.
func TestDiagnosticsTellAPartFromAnUnknownObject(t *testing.T) {
	c := qt.New(t)
	hidden := schemaext.UndecidedChange{Kind: "test/collection", Reason: "its values are hidden", Partial: true}
	unread := schemaext.UndecidedChange{Kind: "test/collection", Reason: "it was not read"}
	limits := schemadiff.Diagnostics{Common: []coverage.Object{{Kind: coverage.Extension, Name: "citext"}}, Features: []schemaext.UndecidedChange{hidden, unread}}

	c.Assert(limits.Partial(), qt.DeepEquals, schemadiff.Diagnostics{Features: []schemaext.UndecidedChange{hidden}})
	c.Assert(limits.Unknown(), qt.DeepEquals, schemadiff.Diagnostics{Common: limits.Common, Features: []schemaext.UndecidedChange{unread}})
	c.Assert(limits.Partial().Unknown().Empty(), qt.IsTrue)
	c.Assert(limits.Err(), qt.ErrorMatches, `.*its values are hidden.*it was not read.*`)
}
