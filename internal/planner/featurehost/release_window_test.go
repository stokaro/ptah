package featurehost_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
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

// reclaimNodes is a host's sequence around a reclaim window: a table
// creation, the table drops that remove the constraints they hold, and the
// type drops.
func reclaimNodes() []ast.Node {
	return []ast.Node{ast.NewComment("creates table"), ast.NewComment("drop tables"), ast.NewComment("drop types")}
}

// reclaimWindows places the reclaim window after the table drops, which
// remove a constraint that holds the name "freed".
func reclaimWindows() featurehost.Windows {
	return featurehost.Windows{Creation: 1, Dependent: 1, Removal: 1, Reclaim: &featurehost.ReclaimWindow{At: 2,
		Frees: func(subject objectidentity.ID) (bool, bool) {
			return subject.Name.Normalized == "freed", subject.Name.Normalized == "freed"
		}}}
}

// TestGraph_ReclaimWindow_HappyPath schedules a feature step against a host
// whose table drops remove a constraint that holds the name "freed". A
// dependent step that creates the object taking that name runs after the
// table drops, reading what it binds or not; every other step keeps its
// window, ahead of them.
func TestGraph_ReclaimWindow_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		phase   featureplan.Phase
		actions []plangraph.Action
		names   []string
		want    []string
	}{
		{
			name: "a dependent create of the object", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create}, names: []string{"freed"},
			want: []string{"creates table", "drop tables", "step", "drop types"},
		},
		{
			name: "a dependent create of the object that reads what it binds", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create, plangraph.Read}, names: []string{"freed", "bound"},
			want: []string{"creates table", "drop tables", "step", "drop types"},
		},
		{
			name: "control: a dependent create of an object whose name nothing frees", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create}, names: []string{"other"},
			want: []string{"creates table", "step", "drop tables", "drop types"},
		},
		{
			name: "control: a dependent step that creates the object and drops another", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create, plangraph.Drop}, names: []string{"freed", "other"},
			want: []string{"creates table", "step", "drop tables", "drop types"},
		},
		{
			name: "control: a dependent step that changes the object", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Alter}, names: []string{"freed"},
			want: []string{"creates table", "step", "drop tables", "drop types"},
		},
		{
			name: "control: a create of the object in the default phase", phase: featureplan.PhaseDefault,
			actions: []plangraph.Action{plangraph.Create}, names: []string{"freed"},
			want: []string{"creates table", "step", "drop tables", "drop types"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			graph := must.Must(featurehost.NewGraph("example.org/host", reclaimNodes(), nil, reclaimWindows()))

			nodes, err := graph.Schedule(t.Context(), releaseResult(test.phase, test.actions, test.names))

			c.Assert(err, qt.IsNil)
			c.Assert(comments(nodes), qt.DeepEquals, test.want)
		})
	}
}

// TestGraph_WithoutReclaimWindow_HappyPath schedules the dependent create of
// an object whose name a removed constraint would free on a host with no
// reclaim window: it keeps the dependent window.
func TestGraph_WithoutReclaimWindow_HappyPath(t *testing.T) {
	c := qt.New(t)
	windows := reclaimWindows()
	windows.Reclaim = nil
	graph := must.Must(featurehost.NewGraph("example.org/host", reclaimNodes(), nil, windows))

	nodes, err := graph.Schedule(t.Context(), releaseResult(featureplan.PhaseDependent, []plangraph.Action{plangraph.Create}, []string{"freed"}))

	c.Assert(err, qt.IsNil)
	c.Assert(comments(nodes), qt.DeepEquals, []string{"creates table", "step", "drop tables", "drop types"})
}

// TestGraph_ReclaimWindow_FailurePath refuses a reclaim window placed ahead
// of the removals.
func TestGraph_ReclaimWindow_FailurePath(t *testing.T) {
	c := qt.New(t)
	windows := reclaimWindows()
	windows.Reclaim.At = 0

	graph, err := featurehost.NewGraph("example.org/host", reclaimNodes(), nil, windows)

	c.Assert(err, qt.ErrorMatches, `.*feature windows \[1 1 1 1 1 1 0 0\] are out of order or outside a sequence of 3 nodes`)
	c.Assert(graph, qt.IsNil)
}

// readAheadGraph is a host's sequence around its creation window: a column
// change, a view that reads the object named "read", and the table drops. The
// creation window lies after the column change, and the dependent window
// after the view.
func readAheadGraph(c *qt.C) *featurehost.Graph {
	c.Helper()
	read := objectidentity.ID{Kind: objectidentity.KindExtension, Name: objectidentity.Part{Source: "read", Normalized: "read"}}
	metadata := []featureplan.CommonStep{{}, {Effects: []plangraph.Effect{{Subject: read, Action: plangraph.Read}}}, {}}
	nodes := []ast.Node{ast.NewComment("changes column"), ast.NewComment("creates view"), ast.NewComment("drop tables")}
	windows := featurehost.Windows{Creation: 1, Dependent: 2, Removal: 2}
	return must.Must(featurehost.NewGraph("example.org/host", nodes, metadata, windows))
}

// TestGraph_ReadAhead_HappyPath schedules a feature step against a host whose
// view reads the object named "read". A dependent step that creates that
// object, reading what it binds or not, runs ahead of the view and after the
// column change; every other step keeps the dependent window, after the view.
func TestGraph_ReadAhead_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		phase   featureplan.Phase
		actions []plangraph.Action
		names   []string
		want    []string
	}{
		{
			name: "a dependent create of the object the view reads", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create}, names: []string{"read"},
			want: []string{"changes column", "step", "creates view", "drop tables"},
		},
		{
			name: "a dependent create of the object the view reads that reads what it binds", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create, plangraph.Read}, names: []string{"read", "bound"},
			want: []string{"changes column", "step", "creates view", "drop tables"},
		},
		{
			name: "control: a dependent create of an object no common statement reads", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Create}, names: []string{"other"},
			want: []string{"changes column", "creates view", "step", "drop tables"},
		},
		{
			name: "control: a dependent drop of the object the view reads", phase: featureplan.PhaseDependent,
			actions: []plangraph.Action{plangraph.Drop}, names: []string{"read"},
			want: []string{"changes column", "creates view", "step", "drop tables"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := readAheadGraph(c).Schedule(t.Context(), releaseResult(test.phase, test.actions, test.names))

			c.Assert(err, qt.IsNil)
			c.Assert(comments(nodes), qt.DeepEquals, test.want)
		})
	}
}

// readAndReclaimGraph is [readAheadGraph] with a reclaim window after the
// table drops, which surely free the name "freed" and may free the names
// "maybe" and "unread", and with a view that reads "freed" and "maybe".
func readAndReclaimGraph(c *qt.C) *featurehost.Graph {
	c.Helper()
	extension := func(name string) objectidentity.ID {
		return objectidentity.ID{Kind: objectidentity.KindExtension, Name: objectidentity.Part{Source: name, Normalized: name}}
	}
	metadata := []featureplan.CommonStep{{}, {Effects: []plangraph.Effect{
		{Subject: extension("freed"), Action: plangraph.Read}, {Subject: extension("maybe"), Action: plangraph.Read},
	}}, {}}
	nodes := []ast.Node{ast.NewComment("changes column"), ast.NewComment("creates view"), ast.NewComment("drop tables")}
	windows := featurehost.Windows{Creation: 1, Dependent: 2, Removal: 2, Reclaim: &featurehost.ReclaimWindow{At: 3,
		Frees: func(subject objectidentity.ID) (bool, bool) {
			name := subject.Name.Normalized
			return name == "freed" || name == "maybe" || name == "unread", name == "freed"
		}}}
	return must.Must(featurehost.NewGraph("example.org/host", nodes, metadata, windows))
}

// TestGraph_ReadAheadOfANamePossiblyReclaimed_HappyPath schedules the create
// of an object whose name the table drops may free but need not. Read by the
// view, it stays ahead of its reader, since only the target knows whether the
// name is held; read by nothing, it waits for the drops.
func TestGraph_ReadAheadOfANamePossiblyReclaimed_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		want []string
	}{
		{name: "maybe", want: []string{"changes column", "step", "creates view", "drop tables"}},
		{name: "unread", want: []string{"changes column", "creates view", "drop tables", "step"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := readAndReclaimGraph(c).Schedule(t.Context(),
				releaseResult(featureplan.PhaseDependent, []plangraph.Action{plangraph.Create}, []string{test.name}))

			c.Assert(err, qt.IsNil)
			c.Assert(comments(nodes), qt.DeepEquals, test.want)
		})
	}
}

// TestGraph_ReadAheadOfANameSurelyReclaimed_FailurePath refuses the create of
// an object the view reads and whose name the table drops surely free: the
// read orders it ahead of the view, and the name is free only after the view.
func TestGraph_ReadAheadOfANameSurelyReclaimed_FailurePath(t *testing.T) {
	c := qt.New(t)

	nodes, err := readAndReclaimGraph(c).Schedule(t.Context(),
		releaseResult(featureplan.PhaseDependent, []plangraph.Action{plangraph.Create}, []string{"freed"}))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid schema diff: the plan creates extension freed, which a statement of the plan reads, but frees its name only after that statement runs, `+
		`so no order creates extension freed before its reader; make the change in two steps, two migrations or two applies, `+
		`the first removing what holds the name and the second creating extension freed`)
	c.Assert(nodes, qt.IsNil)
}
