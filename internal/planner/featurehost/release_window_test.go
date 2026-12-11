package featurehost_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/internal/planner/featurehost"
)

// releaseNodes is a host's sequence around a release window: the schemas, a
// column change that adds a constraint, and the table drops.
func releaseNodes() []ast.Node {
	return []ast.Node{ast.NewComment("schemas"), ast.NewComment("changes column"), ast.NewComment("drop tables")}
}

// releaseWindows places the release window after the schemas, ahead of the
// column change, where a common statement takes the name "taken".
func releaseWindows() featurehost.Windows {
	return featurehost.Windows{Creation: 2, Dependent: 2, Removal: 2, Release: &featurehost.ReleaseWindow{At: 1,
		Takes: func(subject objectidentity.ID) bool { return subject.Name.Normalized == "taken" }}}
}

// releaseResult is one owner's step named "step", of phase, with an effect
// of each action on the object named by the same index of names.
func releaseResult(phase featureplan.Phase, actions []plangraph.Action, names []string) featurehost.Result {
	step := plangraph.Step[[]ast.Node]{ID: plangraph.StepID{Owner: "example.org/owner", Name: "step"},
		Payload: []ast.Node{ast.NewComment("step")}}
	for i, action := range actions {
		subject := objectidentity.ID{Kind: objectidentity.KindExtension, Name: objectidentity.Part{Source: names[i], Normalized: names[i]}}
		step.Effects = append(step.Effects, plangraph.Effect{Subject: subject, Action: action})
	}
	return featurehost.Result{
		Contributions: []plangraph.Contribution[[]ast.Node]{{Owner: "example.org/owner", Steps: []plangraph.Step[[]ast.Node]{step}}},
		Phases:        map[plangraph.StepID]featureplan.Phase{step.ID: phase},
	}
}

// TestGraph_ReleaseWindow_HappyPath schedules a feature step against a host
// whose column change takes the name "taken". A dependent step that drops the
// object holding that name runs ahead of the column change, reading what it
// binds or not; every other step keeps its window, after the column change.
func TestGraph_ReleaseWindow_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		phase   featureplan.Phase
		actions []plangraph.Action
		names   []string
		want    []string
	}{
		{
			name: "a dependent drop of the holder", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Drop}, names: []string{"taken"},
			want: []string{"schemas", "step", "changes column", "drop tables"},
		},
		{
			name: "a dependent drop of the holder that reads what it binds", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Drop, plangraph.Read}, names: []string{"taken", "bound"},
			want: []string{"schemas", "step", "changes column", "drop tables"},
		},
		{
			name: "control: a dependent drop of an object whose name nothing takes", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Drop}, names: []string{"free"},
			want: []string{"schemas", "changes column", "step", "drop tables"},
		},
		{
			name: "control: a dependent step that drops the holder and creates another object", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Drop, plangraph.Create}, names: []string{"taken", "other"},
			want: []string{"schemas", "changes column", "step", "drop tables"},
		},
		{
			name: "control: a dependent step that changes the holder", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Alter}, names: []string{"taken"},
			want: []string{"schemas", "changes column", "step", "drop tables"},
		},
		{
			name: "control: a drop of the holder in the default phase", phase: featureplan.PhaseDefault,
			actions: []plangraph.Action{plangraph.Drop}, names: []string{"taken"},
			want: []string{"schemas", "changes column", "step", "drop tables"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			graph := must.Must(featurehost.NewGraph("example.org/host", releaseNodes(), nil, releaseWindows()))

			nodes, err := graph.Schedule(t.Context(), releaseResult(test.phase, test.actions, test.names))

			c.Assert(err, qt.IsNil)
			c.Assert(comments(nodes), qt.DeepEquals, test.want)
		})
	}
}

// TestGraph_WithoutReleaseWindow_HappyPath schedules the dependent drop of an
// object a common statement would take the name of on a host with no release
// window: it keeps the dependent window.
func TestGraph_WithoutReleaseWindow_HappyPath(t *testing.T) {
	c := qt.New(t)
	windows := releaseWindows()
	windows.Release = nil
	graph := must.Must(featurehost.NewGraph("example.org/host", releaseNodes(), nil, windows))

	nodes, err := graph.Schedule(t.Context(), releaseResult(featureplan.PhaseDependent, []plangraph.Action{plangraph.Drop}, []string{"taken"}))

	c.Assert(err, qt.IsNil)
	c.Assert(comments(nodes), qt.DeepEquals, []string{"schemas", "changes column", "step", "drop tables"})
}

// TestGraph_ReleaseWindow_FailurePath refuses a release window placed after
// the creations.
func TestGraph_ReleaseWindow_FailurePath(t *testing.T) {
	c := qt.New(t)
	windows := releaseWindows()
	windows.Release.At = 3

	graph, err := featurehost.NewGraph("example.org/host", releaseNodes(), nil, windows)

	c.Assert(err, qt.ErrorMatches, `.*feature windows \[3 3 2 2 2 2 2 2\] are out of order or outside a sequence of 3 nodes`)
	c.Assert(graph, qt.IsNil)
}
