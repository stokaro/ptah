package featurehost_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/internal/planner/featurehost"
)

// ownedChange is a change whose owner may need to replace its subject.
type ownedChange struct{ replaces bool }

func (*ownedChange) Kind() schemaext.Kind { return "example.org/host-change" }
func (v *ownedChange) CloneChange() schemaext.ChangeValue {
	return &ownedChange{replaces: v.replaces}
}
func (v *ownedChange) ReplacesOwner() bool { return v.replaces }

// Plan records each change that replaces its subject with the steps its owner
// planned for it, and no other change, so that the schedule can order the
// replacement's halves.
func TestPlanRecordsTheChangesThatReplaceTheirSubject(t *testing.T) {
	c := qt.New(t)
	request, reply, names := fixture()
	step := reply.Contributions[0].Steps[0].ID
	kept := objectidentity.ID{Kind: objectidentity.KindExtension, Name: objectidentity.Part{Source: "kept", Normalized: "kept"}}
	replaced := objectidentity.ID{Kind: objectidentity.KindExtension, Name: objectidentity.Part{Source: "replaced", Normalized: "replaced"}}
	request.Changes = []schemaext.ChangeRecord{{Subject: kept, Value: &ownedChange{}}, {Subject: replaced, Value: &ownedChange{replaces: true}}}
	reply.Changes = []featureplan.ChangePlan{
		{Subject: kept, Kind: "example.org/host-change", Strategy: "alter", Steps: []plangraph.StepID{step}},
		{Subject: replaced, Kind: "example.org/host-change", Strategy: "replace", Steps: []plangraph.StepID{step}},
	}
	runtime := selectedRuntime{Runtime: must.Must(engine.New()), plan: func(context.Context, featureplan.Request) (featureplan.Result, error) {
		return reply, nil
	}}

	features, err := featurehost.Plan(t.Context(), runtime, request, names)

	c.Assert(err, qt.IsNil)
	c.Assert(features.Replacements, qt.DeepEquals, []featurehost.Replacement{{Subject: replaced, Steps: []plangraph.StepID{step}}})
}

// replacing marks every step of result as a step of a change that replaces
// the domain zip.
func replacing(result featurehost.Result) featurehost.Result {
	var steps []plangraph.StepID
	for _, step := range result.Contributions[0].Steps {
		steps = append(steps, step.ID)
	}
	result.Replacements = []featurehost.Replacement{{Subject: typeStep(plangraph.Drop, "zip").Effects[0].Subject, Steps: steps}}
	return result
}

// A replacement whose owner drops the object first runs in that order, and a
// creation of another object the owner plans for the change may run ahead of
// the drop. A creation followed by a drop that replace nothing is a valid
// plan, and the graph keeps the owner's order for it.
func TestGraph_Replacement_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		result featurehost.Result
		want   []string
	}{
		{name: "a replacement that drops first",
			result: replacing(typeResult(featureplan.PhaseDependent, typeStep(plangraph.Drop, "zip"), typeStep(plangraph.Create, "zip"))),
			want:   []string{"enums", "tables", "drop tables", "drops zip", "creates zip", "drop enums"}},
		{name: "a replacement that creates another object ahead of the drop",
			result: replacing(typeResult(featureplan.PhaseDependent, typeStep(plangraph.Create, "other"), typeStep(plangraph.Drop, "zip"), typeStep(plangraph.Create, "zip"))),
			want:   []string{"enums", "tables", "drop tables", "creates other", "drops zip", "creates zip", "drop enums"}},
		{name: "a creation and a drop that replace nothing",
			result: typeResult(featureplan.PhaseDependent, typeStep(plangraph.Create, "zip"), typeStep(plangraph.Drop, "zip")),
			want:   []string{"enums", "tables", "drop tables", "creates zip", "drops zip", "drop enums"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			graph := must.Must(featurehost.NewGraph("example.org/host", typeNodes(), nil, typeWindows()))

			nodes, err := graph.Schedule(t.Context(), test.result)

			c.Assert(err, qt.IsNil)
			c.Assert(comments(nodes), qt.DeepEquals, test.want)
		})
	}
}

// A replacement whose owner orders the creation ahead of the drop is refused
// by name: the new object would meet the one it replaces.
func TestGraph_Replacement_FailurePath(t *testing.T) {
	c := qt.New(t)
	graph := must.Must(featurehost.NewGraph("example.org/host", typeNodes(), nil, typeWindows()))

	nodes, err := graph.Schedule(t.Context(),
		replacing(typeResult(featureplan.PhaseDependent, typeStep(plangraph.Create, "zip"), typeStep(plangraph.Drop, "zip"))))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid schema diff: feature step example.org/owner/creates zip creates domain zip before step `+
		`example.org/owner/drops zip drops it; a replacement drops the object first`)
	c.Assert(nodes, qt.IsNil)
}
