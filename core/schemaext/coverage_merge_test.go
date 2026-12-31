package schemaext_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
)

func TestCoverageMerge_UnknownSourcesAndSubjectLimitsSurvive(t *testing.T) {
	c := qt.New(t)
	registry, err := schemaext.NewRegistry(owned(widgetCodec(widgetKind, schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	known, err := schemaext.NewCoverage(schemaext.Desired, []schemaext.KindCoverage{{Model: registry.Definitions()[0], Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}, nil)
	c.Assert(err, qt.IsNil)
	ref := widgetRef("items", "updates")
	limited, err := schemaext.NewCoverage(schemaext.Desired, known.KindRecords(), []schemaext.SubjectCoverage{{Kind: widgetKind, Subject: ref, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unknown setting"}}})
	c.Assert(err, qt.IsNil)
	merged, err := known.Merge(limited)
	c.Assert(err, qt.IsNil)
	c.Assert(merged.Lookup(widgetKind, ref), qt.Equals, limited.Lookup(widgetKind, ref))
	c.Assert(merged.Lookup(widgetKind, widgetRef("items", "another")).State, qt.Equals, schemaext.Complete)
	for _, pair := range [][2]schemaext.Coverage{{known, {}}, {{}, known}} {
		merged, err := pair[0].Merge(pair[1])
		c.Assert(err, qt.IsNil)
		c.Assert(merged.Lookup(widgetKind, ref).State, qt.Equals, schemaext.Uninspected)
	}
}

func TestCoverageMerge_RejectsConflictingClaimsAndDefinitions(t *testing.T) {
	c := qt.New(t)
	registry, err := schemaext.NewRegistry(owned(widgetCodec(widgetKind, schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	kinds := []schemaext.KindCoverage{{Model: registry.Definitions()[0], Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}
	absent, err := schemaext.NewCoverage(schemaext.Desired, kinds, []schemaext.SubjectCoverage{{Kind: widgetKind, Subject: widgetRef("t", "v"), Knowledge: schemaext.Knowledge{State: schemaext.Absent}}})
	c.Assert(err, qt.IsNil)
	defaulted, err := schemaext.NewCoverage(schemaext.Desired, kinds, []schemaext.SubjectCoverage{{Kind: widgetKind, Subject: widgetRef("t", "v"), Knowledge: schemaext.Knowledge{State: schemaext.Defaulted}}})
	c.Assert(err, qt.IsNil)
	_, err = absent.Merge(defaulted)
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	kinds[0].Model.Definition = "different definition"
	different, err := schemaext.NewCoverage(schemaext.Desired, kinds, nil)
	c.Assert(err, qt.IsNil)
	_, err = absent.Merge(different)
	c.Assert(err, qt.ErrorIs, schemaext.ErrIncompatibleCodec)
}

// TestCoverageMerge_StatesEachReasonOnce merges a source that limits one
// subject with sources that name no kind. Each distinct reason is stated once,
// whatever the number and the order of the sources, and a source merged again
// leaves the claim equal.
func TestCoverageMerge_StatesEachReasonOnce(t *testing.T) {
	c := qt.New(t)
	registry, err := schemaext.NewRegistry(owned(widgetCodec(widgetKind, schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	kinds := []schemaext.KindCoverage{{Model: registry.Definitions()[0], Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}
	ref := widgetRef("items", "updates")
	limited, err := schemaext.NewCoverage(schemaext.Desired, kinds, []schemaext.SubjectCoverage{{Kind: widgetKind, Subject: ref,
		Knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the source leaves it unmanaged"}}})
	c.Assert(err, qt.IsNil)
	silent, err := schemaext.NewCoverage(schemaext.Desired, nil, nil)
	c.Assert(err, qt.IsNil)
	once, err := limited.Merge(silent)
	c.Assert(err, qt.IsNil)

	for _, test := range []struct {
		name    string
		sources []schemaext.Coverage
	}{
		{name: "the limit first", sources: []schemaext.Coverage{limited, silent, silent, silent, silent}},
		{name: "the limit last", sources: []schemaext.Coverage{silent, silent, silent, silent, limited}},
		{name: "the limit between", sources: []schemaext.Coverage{silent, limited, silent, silent}},
		{name: "the limit twice", sources: []schemaext.Coverage{limited, silent, limited, silent}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			merged := test.sources[0]
			for _, source := range test.sources[1:] {
				var err error
				merged, err = merged.Merge(source)
				c.Assert(err, qt.IsNil)
			}

			c.Assert(merged.Lookup(widgetKind, ref), qt.Equals, schemaext.Knowledge{State: schemaext.Uninspected,
				Reason: "the source leaves it unmanaged; this source did not describe the feature kind"})
			c.Assert(merged.Equal(once), qt.IsTrue)
		})
	}
}
