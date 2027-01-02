package featurehost

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

// Windows records where a host's common sequence leaves room for feature
// operations, as indexes into its node list: the operation joins the window
// before the node at that index.
//
// Creation and Removal are the windows of [featureplan.PhaseDefault]: an
// object created after the tables and columns it may read and before the
// views that may read it, and dropped after those views and before the
// tables. The two are apart, so a default operation that replaces an object
// is one step.
//
// Dependent is the window of [featureplan.PhaseDependent]: an object that
// names objects of every family and that nothing common reads, such as a
// row-security policy. It lies after the host creates and changes those
// objects and before the host removes any of them, and creations and drops
// share it. Which of a replacement's halves runs first is the owner's
// decision: a policy replaced under its own name is dropped first, and
// whether one renamed keeps both for a moment or neither depends on what it
// admits, which only its owner knows.
//
// The indexes are nondecreasing in the order Creation, Dependent, Removal, so
// windows at one index nest in that order.
//
// Prerequisites holds the windows of [featureplan.PhasePrerequisite], and
// Types those of [featureplan.PhaseType]; each is nil for a host that has
// none. Release, when set, lies at or before every other window, and
// Reclaim at or after Removal and at or before the type and prerequisite
// removals.
//
// A step that asked for [featureplan.PhaseDependent], creates an object a
// common statement reads and changes or drops nothing runs ahead of that
// statement: on SQL Server a view that reads a synonym fails with error 208
// when the synonym does not exist yet. Its window spans every position from
// the creation window to the end of the dependent window, and the reads order
// it in that span; a host creates its views and routines after Creation.
type Windows struct {
	Creation, Dependent, Removal int
	Prerequisites                *PrerequisiteWindows
	Types                        *TypeWindows
	// Lifecycle is the window of [featureplan.PhaseLifecycle]. It lets
	// operations surround the common changes whose resources they share.
	// Effects, dependencies and rewrite boundaries constrain each step.
	// Nil refuses lifecycle operations.
	Lifecycle *Span
	// LifecycleCommon names common node indexes whose established dependencies
	// replace their incidental sequence position. Each needs a known footprint
	// inside Lifecycle. IDs, operands and rewrite receipts remain unchanged.
	LifecycleCommon []int
	// CommonDependencies orders common nodes by their original indexes.
	CommonDependencies []CommonDependency
	// Release is where a dependent drop goes ahead of a common statement that
	// takes the name the dropped object holds. Nil keeps every dependent drop
	// in the dependent window.
	Release *ReleaseWindow
	// Reclaim is where a dependent create goes after the common removal of a
	// constraint or another object that holds the name the created object
	// takes. Nil keeps every dependent create in the dependent window.
	Reclaim *ReclaimWindow
	// Objects are the places the host's own order gives a step of
	// [featureplan.PhaseDefault] that writes a named object, in place of Creation
	// and Removal. At one index they join in the order given.
	Objects []ObjectWindow
}

// ObjectWindow is the place of one object among the host's statements. A host
// gives one to an object its own statements depend on both ways, such as an
// aggregate the plan drops between a function that calls it and a function it
// calls.
type ObjectWindow struct {
	Subject objectidentity.ID
	// At is the index of the window.
	At int
}

// ReleaseWindow is the window, ahead of the common creations and changes, of
// a step that asked for [featureplan.PhaseDependent], drops an object and
// creates none, when a common statement takes the name the object holds: on
// a target that keeps constraints in one namespace with the other objects of
// a schema, a CHECK added under the name of a synonym the plan drops in the
// dependent window fails while the synonym is still there. Nothing common
// reads such an object, so its drop may run as early as any common step.
// Other dependent drops keep their window.
type ReleaseWindow struct {
	// At is the index of the window, at or before every other window.
	At int
	// Takes reports whether a common statement takes the name subject, the
	// object a feature step drops, holds.
	Takes func(subject objectidentity.ID) bool
}

// ReclaimWindow is the window, after the common removals, of a step that
// asked for [featureplan.PhaseDependent], creates an object and drops none,
// when a constraint, a table, a view, a routine or a sequence the plan removes
// holds the name the object takes. It is the mirror of [ReleaseWindow]: a
// rollback that drops a table whose CHECK took a synonym's name creates the
// synonym again, and in the dependent window, ahead of the removals, the CHECK
// still holds the name. Other dependent creates keep their window.
type ReclaimWindow struct {
	// At is the index of the window, after the removal of tables and
	// constraints, at or after [Windows.Removal] and at or before the type and
	// prerequisite removals.
	At int
	// Frees reports whether the plan removes a constraint or another object
	// that may hold the name subject, the object a feature step creates,
	// takes, and whether the target's identifier semantics say it surely
	// does. A create a common statement reads stays ahead of its reader where
	// the name is only possibly freed, and is refused where it surely is
	// ([Graph.Schedule]).
	Frees func(subject objectidentity.ID) (may, sure bool)
}

// CommonDependency orders common nodes without depending on assigned step IDs.
type CommonDependency struct{ Before, After int }

// PrerequisiteWindows are the two windows of [featureplan.PhasePrerequisite],
// for an object every other object may use, such as a PostgreSQL extension.
// Creation lies after the host creates schemas and before it creates or
// changes any other object, so it is at or before [Windows.Creation]; Removal
// lies after the host removes every other object, so it is at or after
// [Windows.Removal]. A creation or a change joins the first and a drop the
// second.
type PrerequisiteWindows struct {
	Creation, Removal int
}

// TypeWindows are the two windows of [featureplan.PhaseType], for a data type
// columns, routine signatures and other types may name, such as a PostgreSQL
// domain. Creation lies after the host creates the enums and the routines
// whose signatures name no type the plan creates, and before it creates those
// routines that do and the tables, so it is at or after
// [PrerequisiteWindows.Creation] and at or before [Windows.Creation]. Removal
// lies after the host removes tables, routines and roles and before it
// removes enums, so it is at or after [Windows.Removal] and at or before
// [PrerequisiteWindows.Removal].
//
// A step that drops a type no step of the phase creates again joins Removal.
// Every other step joins Creation: a creation, a change in place, and both
// halves of a type dropped and created again, which its owner orders. A
// rebuilt type is back before the tables, as it must be for a column to name
// it. Each span includes common type operations; owned operations may precede
// or follow them when their definitions require that order.
type TypeWindows struct {
	Creation, Removal Span
}

// Span encloses common operations between Start (inclusive) and End
// (exclusive). Feature steps may run anywhere inside it, subject to their
// dependencies on those operations. Equal bounds describe an insertion point.
type Span struct{ Start, End int }

// Graph is a host's common sequence as graph units, one per node, with an
// empty marker pair around each window. Build it with [NewGraph], hand
// [Graph.CommonSteps] to the owners in the planning request, and join their
// reply with [Graph.Schedule].
type Graph struct {
	contribution  plangraph.Contribution[[]ast.Node]
	steps         []featureplan.CommonStep
	windows       [windowCount][2]plangraph.StepID
	prerequisites bool
	types         bool
	lifecycle     bool
	objects       map[objectidentity.Key][2]plangraph.StepID
	takes         func(objectidentity.ID) bool
	frees         func(objectidentity.ID) (may, sure bool)
	read          map[objectidentity.Key]objectidentity.ID
	sequenceLast  plangraph.StepID
}

// The windows in the order their positions must keep.
const (
	releaseWindow = iota
	prerequisiteCreationWindow
	typeCreationWindow
	creationWindow
	dependentWindow
	removalWindow
	reclaimWindow
	typeRemovalWindow
	prerequisiteRemovalWindow
	lifecycleWindow
	windowCount
)

var windowNames = [windowCount]string{"name-releases", "prerequisite-creations", "type-creations", "feature-creations", "dependent-operations",
	"feature-removals", "name-reclaims", "type-removals", "prerequisite-removals", "lifecycle-operations"}

// NewGraph builds the graph of nodes under owner. Metadata describes each node,
// or is nil when the host knows none. IDs must be empty; the graph assigns them.
// Unknown footprints order nothing beyond position. Common operands and parent
// identities reach feature owners without exposing mutable graph state. Windows
// outside the sequence or out of order are refused.
func NewGraph(owner string, nodes []ast.Node, metadata []featureplan.CommonStep, windows Windows) (*Graph, error) {
	positions, err := windowPositions(windows, len(nodes))
	if err != nil {
		return nil, err
	}
	if metadata != nil && len(metadata) != len(nodes) {
		return nil, fmt.Errorf("%w: %d metadata records for %d common nodes", schemaext.ErrInvalidValue, len(metadata), len(nodes))
	}
	movable, err := lifecycleCommon(windows, metadata, len(nodes))
	if err != nil {
		return nil, err
	}
	graph := &Graph{contribution: plangraph.Contribution[[]ast.Node]{Owner: owner}, objects: make(map[objectidentity.Key][2]plangraph.StepID),
		prerequisites: windows.Prerequisites != nil,
		types:         windows.Types != nil, lifecycle: windows.Lifecycle != nil}
	if windows.Release != nil {
		graph.takes = windows.Release.Takes
	}
	if windows.Reclaim != nil {
		graph.frees = windows.Reclaim.Frees
	}
	graph.read = commonReads(metadata)
	for i := 0; i <= len(nodes); i++ {
		graph.markWindowsAt(positions, i)
		graph.markObjectsAt(windows.Objects, i)
		if i == len(nodes) {
			break
		}
		step := plangraph.Step[[]ast.Node]{ID: plangraph.StepID{Owner: owner, Name: fmt.Sprintf("common/%06d", i)}, Payload: []ast.Node{nodes[i]}}
		var description featureplan.CommonStep
		if metadata != nil {
			description = metadata[i].Clone()
			if description.ID != (plangraph.StepID{}) {
				return nil, fmt.Errorf("%w: common node metadata supplies a step ID", schemaext.ErrInvalidValue)
			}
			step.Effects, step.Transaction, step.Impact = description.Effects, description.Transaction, description.Impact
		}
		if movable[i] {
			graph.appendIndependent(step, description)
		} else {
			graph.append(step, description)
		}
	}
	for _, index := range windows.LifecycleCommon {
		id := plangraph.StepID{Owner: owner, Name: fmt.Sprintf("common/%06d", index)}
		graph.contribution.Dependencies = append(graph.contribution.Dependencies,
			plangraph.Dependency{Before: graph.windows[lifecycleWindow][0], After: id},
			plangraph.Dependency{Before: id, After: graph.windows[lifecycleWindow][1]})
	}
	for _, edge := range windows.CommonDependencies {
		if edge.Before < 0 || edge.After < 0 || edge.Before >= len(nodes) || edge.After >= len(nodes) || edge.Before == edge.After {
			return nil, fmt.Errorf("%w: invalid common dependency indexes", schemaext.ErrInvalidValue)
		}
		graph.contribution.Dependencies = append(graph.contribution.Dependencies, plangraph.Dependency{
			Before: plangraph.StepID{Owner: owner, Name: fmt.Sprintf("common/%06d", edge.Before)},
			After:  plangraph.StepID{Owner: owner, Name: fmt.Sprintf("common/%06d", edge.After)}})
	}
	return graph, nil
}

// commonReads answers each subject a common statement of metadata reads,
// with the object the first such statement creates or changes, the zero
// identity where it names none. A refusal names that object as the reader.
func commonReads(metadata []featureplan.CommonStep) map[objectidentity.Key]objectidentity.ID {
	read := make(map[objectidentity.Key]objectidentity.ID)
	for _, description := range metadata {
		var reader objectidentity.ID
		for _, effect := range description.Effects {
			if effect.Action == plangraph.Create || effect.Action == plangraph.Alter {
				reader = effect.Subject
				break
			}
		}
		for _, effect := range description.Effects {
			if _, seen := read[effect.Subject.Key()]; effect.Action == plangraph.Read && !seen {
				read[effect.Subject.Key()] = reader
			}
		}
	}
	return read
}

func (g *Graph) markWindowsAt(positions map[int]Span, index int) {
	// The lifecycle span encloses insertion windows at either boundary too.
	// Closing a point window before entering this span creates a false cycle
	// when a lifecycle operation must precede an operation at that point.
	if span, ok := positions[lifecycleWindow]; ok && span.Start == index {
		g.windows[lifecycleWindow][0] = g.marker("common/" + windowNames[lifecycleWindow])
	}
	for _, window := range slices.Sorted(maps.Keys(positions)) {
		if window == lifecycleWindow {
			continue
		}
		if positions[window].Start == index {
			g.windows[window][0] = g.marker("common/" + windowNames[window])
		}
		if positions[window].End == index {
			g.windows[window][1] = g.marker("common/after-" + windowNames[window])
		}
	}
	if span, ok := positions[lifecycleWindow]; ok && span.End == index {
		g.windows[lifecycleWindow][1] = g.marker("common/after-" + windowNames[lifecycleWindow])
	}
}

// markObjectsAt marks the places of objects at index, one after another.
func (g *Graph) markObjectsAt(objects []ObjectWindow, index int) {
	for i, object := range objects {
		if object.At == index {
			name := fmt.Sprintf("object/%06d", i)
			g.objects[object.Subject.Key()] = [2]plangraph.StepID{g.marker("common/" + name), g.marker("common/after-" + name)}
		}
	}
}

// windowPositions validates ordered insertion points and the separate lifecycle span.
func windowPositions(windows Windows, count int) (map[int]Span, error) {
	positions := map[int]Span{creationWindow: {windows.Creation, windows.Creation}, dependentWindow: {windows.Dependent, windows.Dependent}, removalWindow: {windows.Removal, windows.Removal}}
	if windows.Prerequisites != nil {
		positions[prerequisiteCreationWindow] = Span{windows.Prerequisites.Creation, windows.Prerequisites.Creation}
		positions[prerequisiteRemovalWindow] = Span{windows.Prerequisites.Removal, windows.Prerequisites.Removal}
	}
	if windows.Types != nil {
		positions[typeCreationWindow] = windows.Types.Creation
		positions[typeRemovalWindow] = windows.Types.Removal
	}
	if windows.Release != nil {
		positions[releaseWindow] = Span{windows.Release.At, windows.Release.At}
	}
	if windows.Reclaim != nil {
		positions[reclaimWindow] = Span{windows.Reclaim.At, windows.Reclaim.At}
	}
	ordered := make([]int, 0, len(positions))
	for _, window := range slices.Sorted(maps.Keys(positions)) {
		ordered = append(ordered, positions[window].Start, positions[window].End)
	}
	if !slices.IsSorted(ordered) || ordered[0] < 0 || ordered[len(ordered)-1] > count {
		return nil, fmt.Errorf("%w: feature windows %v are out of order or outside a sequence of %d nodes", schemaext.ErrInvalidValue, ordered, count)
	}
	for _, object := range windows.Objects {
		if object.At < 0 || object.At > count {
			return nil, fmt.Errorf("%w: the place %d of %s is outside a sequence of %d nodes", schemaext.ErrInvalidValue, object.At, object.Subject, count)
		}
	}
	if span := windows.Lifecycle; span != nil {
		if span.Start < 0 || span.Start > span.End || span.End > count {
			return nil, fmt.Errorf("%w: lifecycle span %v is outside a sequence of %d nodes", schemaext.ErrInvalidValue, *span, count)
		}
		positions[lifecycleWindow] = *span
	}
	return positions, nil
}

func (g *Graph) marker(name string) plangraph.StepID {
	id := plangraph.StepID{Owner: g.contribution.Owner, Name: name}
	g.append(plangraph.Step[[]ast.Node]{ID: id}, featureplan.CommonStep{})
	return id
}

func (g *Graph) append(step plangraph.Step[[]ast.Node], description featureplan.CommonStep) {
	if g.sequenceLast != (plangraph.StepID{}) {
		g.contribution.Dependencies = append(g.contribution.Dependencies, plangraph.Dependency{Before: g.sequenceLast, After: step.ID})
	}
	g.sequenceLast = step.ID
	g.appendIndependent(step, description)
}

func (g *Graph) appendIndependent(step plangraph.Step[[]ast.Node], description featureplan.CommonStep) {
	g.contribution.Steps = append(g.contribution.Steps, step)
	description.ID = step.ID
	g.steps = append(g.steps, description.Clone())
}

// CommonSteps returns the steps an owner orders itself against, markers
// included, as independent copies.
func (g *Graph) CommonSteps() []featureplan.CommonStep {
	steps := make([]featureplan.CommonStep, len(g.steps))
	for i, step := range g.steps {
		steps[i] = step.Clone()
	}
	return steps
}

// Schedule joins the owners' contributions to the common sequence and returns
// the nodes in plan order. A default-phase rewrite replacement inherits its
// sources' boundaries instead of joining a feature window. An explicit phase
// adds its window constraints to those boundaries. Other steps join one window:
// a step whose operation asked for [featureplan.PhaseDependent] joins the
// dependent window, or the release window when it only drops an object whose
// name a common statement takes ([ReleaseWindow]); one that asked for [featureplan.PhaseLifecycle] joins
// the lifecycle span; one that asked for [featureplan.PhasePrerequisite] joins the
// prerequisite removal window when it drops an object and the prerequisite
// creation window otherwise, and is refused by a graph without them; one that
// asked for [featureplan.PhaseType] joins the type removal window when it
// drops an object no step of that phase creates again and the type creation
// window otherwise, and is refused by a graph without them; and any other
// joins the place the host gives the object it writes ([ObjectWindow]), and
// without one the removal window when it drops an object and the creation window
// otherwise. A step that creates an object another step drops is refused unless
// both ask for the same dependent, type or lifecycle phase, or the drop
// asks for the lifecycle phase and the creation for the default one, because the
// windows would otherwise run the creation first. The effects of different
// contributions are then ordered by [plangraph.LifecycleDependencies], so an
// owner that creates an object precedes another owner that reads it. The
// complete graph is validated before any node is returned, so a conflict
// leaves no prefix, including a replacement its owner left unordered; it is
// refused with [ptaherr.ErrInvalidSchemaDiff]. g is not changed.
func (g *Graph) Schedule(ctx context.Context, features Result) ([]ast.Node, error) {
	steps, err := g.ScheduleSteps(ctx, features)
	if err != nil {
		return nil, err
	}
	var nodes []ast.Node
	for _, step := range steps {
		nodes = append(nodes, step.Payload...)
	}
	return nodes, nil
}

// ScheduleSteps is [Graph.Schedule] returning the scheduled steps, each with
// its nodes and its effects, for a host that reads the plan by what each step
// does: whether a feature owner drops an object before a common statement
// that needs it gone, for one. The window markers are steps with no nodes.
func (g *Graph) ScheduleSteps(ctx context.Context, features Result) ([]plangraph.Step[[]ast.Node], error) {
	if err := refuseSplitReplacements(features); err != nil {
		return nil, err
	}
	common := plangraph.Contribution[[]ast.Node]{Owner: g.contribution.Owner,
		Steps: slices.Clone(g.contribution.Steps), Dependencies: slices.Clone(g.contribution.Dependencies)}
	replacements := make(map[plangraph.StepID]bool, len(features.Rewrites))
	for _, rewrite := range features.Rewrites {
		replacements[rewrite.Replacement] = true
	}
	recreated := createdObjects(features)
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			// ScheduleRewritten validates the claim and transfers source edges.
			// Adding the default window here can contradict those same edges.
			if replacements[step.ID] && features.Phases[step.ID] == featureplan.PhaseDefault {
				continue
			}
			window, err := g.stepWindow(features.Phases[step.ID], step.Effects, recreated)
			if refusal := (*NameOrderError)(nil); errors.As(err, &refusal) {
				return nil, err
			}
			if err != nil {
				return nil, fmt.Errorf("feature step %s/%s: %w", step.ID.Owner, step.ID.Name, err)
			}
			common.Dependencies = append(common.Dependencies,
				plangraph.Dependency{Before: window[0], After: step.ID}, plangraph.Dependency{Before: step.ID, After: window[1]})
		}
	}
	// Lifecycle inference must see the boundaries a claimed source transfers
	// to its replacement. Otherwise an added physical-path effect can infer
	// the reverse of an explicit edge still naming the common source.
	common.Dependencies = append(common.Dependencies, rewriteBoundaries(common, features)...)
	lifecycle, err := plangraph.LifecycleDependencies(ctx, append([]plangraph.Contribution[[]ast.Node]{common}, features.Contributions...)...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ptaherr.ErrInvalidSchemaDiff, err)
	}
	common.Dependencies = append(common.Dependencies, lifecycle...)
	plan, err := plangraph.ScheduleRewritten(ctx, common, features.Rewrites, features.Contributions...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ptaherr.ErrInvalidSchemaDiff, err)
	}
	if err := refuseCreationBeforeDrop(features, plan.Steps); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return plan.Steps, nil
}

// scheduledHalf is the first step of a replacement that drops, or creates, its
// subject, and where the schedule placed it; at is -1 where no step does.
type scheduledHalf struct {
	step plangraph.StepID
	at   int
}

// refuseCreationBeforeDrop holds a replacement its owner split into a drop
// and a creation of its subject to the drop running first. The graph orders a
// creation ahead of a drop of one subject on purpose, because an object
// created and then removed is a valid plan, so only the change that replaces
// the object says which order it needs. Created first, the new object meets
// the one it replaces: the creation fails, or, on an engine whose creation
// does nothing for an object that exists, the apply reports success and the
// drop then removes the object. One step that does both, and steps that alter
// the object, are left to their owner.
func refuseCreationBeforeDrop(features Result, scheduled []plangraph.Step[[]ast.Node]) error {
	if len(features.Replacements) == 0 {
		return nil
	}
	positions := make(map[plangraph.StepID]int, len(scheduled))
	for i, step := range scheduled {
		positions[step.ID] = i
	}
	effects := make(map[plangraph.StepID][]plangraph.Effect)
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			effects[step.ID] = step.Effects
		}
	}
	for _, replacement := range features.Replacements {
		drop := firstHalf(replacement, plangraph.Drop, positions, effects)
		create := firstHalf(replacement, plangraph.Create, positions, effects)
		if drop.at >= 0 && create.at >= 0 && create.at < drop.at {
			return fmt.Errorf("%w: feature step %s/%s creates %s before step %s/%s drops it; a replacement drops the object first",
				ptaherr.ErrInvalidSchemaDiff, create.step.Owner, create.step.Name, replacement.Subject, drop.step.Owner, drop.step.Name)
		}
	}
	return nil
}

// firstHalf finds the earliest scheduled step of replacement whose effects
// take action on its subject.
func firstHalf(replacement Replacement, action plangraph.Action, positions map[plangraph.StepID]int, effects map[plangraph.StepID][]plangraph.Effect) scheduledHalf {
	half := scheduledHalf{at: -1}
	for _, id := range replacement.Steps {
		at, scheduled := positions[id]
		acts := slices.ContainsFunc(effects[id], func(effect plangraph.Effect) bool {
			return effect.Action == action && effect.Subject.Key() == replacement.Subject.Key()
		})
		if scheduled && acts && (half.at < 0 || at < half.at) {
			half = scheduledHalf{step: id, at: at}
		}
	}
	return half
}

// moves reports whether a step of phase with effects leaves the dependent
// window: a dependent step whose only writes are of action, and one of whose
// subjects names reports. A create a common statement reads joins the span
// ahead of its reader ([Windows]), a drop that joins the release window
// ([ReleaseWindow]) frees a name a common statement takes, and a create that
// joins the reclaim window ([ReclaimWindow]) takes a name a common removal
// frees. Each may read what its object binds.
func (g *Graph) moves(phase featureplan.Phase, effects []plangraph.Effect, action plangraph.Action, names func(objectidentity.ID) bool) bool {
	if names == nil || phase != featureplan.PhaseDependent {
		return false
	}
	named := false
	for _, effect := range effects {
		switch effect.Action {
		case action:
			named = named || names(effect.Subject)
		case plangraph.Read:
		default:
			return false
		}
	}
	return named
}

// stepWindow is the window a feature step of phase with effects joins.
// recreated holds the objects a step of the type phase creates.
func (g *Graph) stepWindow(phase featureplan.Phase, effects []plangraph.Effect, recreated map[objectidentity.Key]bool) ([2]plangraph.StepID, error) {
	drops, rebuilds := false, false
	for _, effect := range effects {
		if effect.Action == plangraph.Drop {
			drops = true
			rebuilds = rebuilds || recreated[effect.Subject.Key()]
		}
	}
	if phase == featureplan.PhaseDefault {
		for _, effect := range effects {
			if window, placed := g.objects[effect.Subject.Key()]; placed && effect.Action != plangraph.Read {
				return window, nil
			}
		}
	}
	window, err := g.window(phase, drops, rebuilds)
	read := g.moves(phase, effects, plangraph.Create, g.readByCommon)
	if read {
		window = g.readAheadSpan()
		if subject, held := g.readAndReclaimed(effects); held {
			return window, &NameOrderError{Created: subject, Reader: g.read[subject.Key()]}
		}
	}
	if g.moves(phase, effects, plangraph.Drop, g.takes) {
		window = g.windows[releaseWindow]
	}
	if !read && g.moves(phase, effects, plangraph.Create, g.mayFree) {
		window = g.windows[reclaimWindow]
	}
	return window, err
}

// mayFree reports whether a common removal may free the name subject takes
// ([ReclaimWindow]).
func (g *Graph) mayFree(subject objectidentity.ID) bool {
	if g.frees == nil {
		return false
	}
	may, _ := g.frees(subject)
	return may
}

// readAndReclaimed answers the object a step with effects creates that a
// common statement reads and whose name a common removal surely frees. The
// read orders the create ahead of the views, and the reclaim window after the
// removals that free the name, which run later, so no order satisfies both.
//
// A name a removal only may free keeps the create ahead of its reader. The
// branch is defensive: a comparison over a connection asks the server about
// every name it compares, so [ReclaimWindow.Frees] answers sure or not at all
// there, and only a host that knows no collation answers may alone. Where the
// server keeps the names apart, as Latin1_General_CS_AS does a table S and a
// synonym s (measured on SQL Server 2025), Frees answers neither, and the
// create stays ahead of its reader for that reason.
func (g *Graph) readAndReclaimed(effects []plangraph.Effect) (objectidentity.ID, bool) {
	if g.frees == nil {
		return objectidentity.ID{}, false
	}
	for _, effect := range effects {
		if effect.Action != plangraph.Create || !g.readByCommon(effect.Subject) {
			continue
		}
		if _, sure := g.frees(effect.Subject); sure {
			return effect.Subject, true
		}
	}
	return objectidentity.ID{}, false
}

// NameOrderError refuses a plan that creates an object a statement of the
// plan reads, under a name a removal of the plan frees only after that
// statement runs ([ReclaimWindow]). The read orders the create ahead of the
// reader and the name orders it after the removal, so no order satisfies
// both. It wraps [ptaherr.ErrInvalidSchemaDiff].
//
// The message speaks of the plan, as a forward plan meets it; a host that
// plans a rollback says so in its own words ([NameOrderError.Rollback]). It
// names no step: a step identifier says nothing a user can act on.
type NameOrderError struct {
	// Created is the object the plan creates.
	Created objectidentity.ID
	// Reader is the object the statement that reads Created creates or
	// changes, the zero identity where the statement names none.
	Reader objectidentity.ID
}

// Error names the object, its reader and the remedy. The remedy speaks of
// two steps, each a migration or an apply, since `schema apply` writes no
// migration.
func (e *NameOrderError) Error() string {
	return fmt.Sprintf("%v: the plan creates %s, which %s reads, but frees its name only %s, "+
		"so no order creates %s before its reader; make the change in two steps, two migrations or two applies, "+
		"the first removing what holds the name and the second creating %s",
		ptaherr.ErrInvalidSchemaDiff, subjectPhrase(e.Created), e.readerPhrase(), e.afterReader(), subjectPhrase(e.Created), subjectPhrase(e.Created))
}

// Rollback is the refusal as a host that plans the rollback of a change
// words it: the change removes Created, and its rollback has to create it
// again before the reader, while the object the change gives its name holds
// it until later. Splitting the change lets the rollback of each step run:
// the first takes the reader away, so its rollback creates the reader beside
// Created, and the second removes Created, whose rollback then has no reader
// to precede.
func (e *NameOrderError) Rollback() error {
	return fmt.Errorf("%w: the change removes %s, and its rollback cannot be planned: the rollback creates %s again, which %s reads, "+
		"but frees its name only %s, so no order creates %s before its reader; "+
		"make the change in two steps, two migrations or two applies, the first changing or removing %s and the second removing %s",
		ptaherr.ErrInvalidSchemaDiff, subjectPhrase(e.Created), subjectPhrase(e.Created), e.readerPhrase(), e.afterReader(),
		subjectPhrase(e.Created), e.readerPhrase(), subjectPhrase(e.Created))
}

// Unwrap returns [ptaherr.ErrInvalidSchemaDiff].
func (e *NameOrderError) Unwrap() error { return ptaherr.ErrInvalidSchemaDiff }

// readerPhrase names the reader, or a statement of the plan where none is
// known.
func (e *NameOrderError) readerPhrase() string {
	if e.Reader.Name.Empty() {
		return "a statement of the plan"
	}
	return subjectPhrase(e.Reader)
}

// afterReader says when the plan frees the name: after the reader is in
// place.
func (e *NameOrderError) afterReader() string {
	if e.Reader.Name.Empty() {
		return "after that statement runs"
	}
	return "after " + subjectPhrase(e.Reader) + " is in place"
}

// subjectPhrase names subject as a refusal does: the last segment of its kind
// and its schema-qualified name.
func subjectPhrase(subject objectidentity.ID) string {
	kind := string(subject.Kind)
	if slash := strings.LastIndex(kind, "/"); slash >= 0 {
		kind = kind[slash+1:]
	}
	return kind + " " + tableref.Canonical(subject.Schema.Source, subject.Name.Source)
}

// readByCommon reports whether a common statement reads subject.
func (g *Graph) readByCommon(subject objectidentity.ID) bool {
	_, read := g.read[subject.Key()]
	return read
}

// readAheadSpan is the span of a dependent step that creates an object a
// common statement reads ([Windows]): from the creation window to the end of
// the dependent window.
func (g *Graph) readAheadSpan() [2]plangraph.StepID {
	return [2]plangraph.StepID{g.windows[creationWindow][0], g.windows[dependentWindow][1]}
}

// window is the window a step of phase joins. drops says the step drops an
// object, and rebuilds that a step of the type phase creates one of the
// objects it drops again.
func (g *Graph) window(phase featureplan.Phase, drops, rebuilds bool) ([2]plangraph.StepID, error) {
	switch {
	case phase == featureplan.PhaseDependent:
		return g.windows[dependentWindow], nil
	case phase == featureplan.PhasePrerequisite && !g.prerequisites, phase == featureplan.PhaseType && !g.types, phase == featureplan.PhaseLifecycle && !g.lifecycle:
		return [2]plangraph.StepID{}, fmt.Errorf("%w: the %q phase has no window in this host", schemaext.ErrInvalidValue, phase)
	case phase == featureplan.PhaseLifecycle:
		return g.windows[lifecycleWindow], nil
	case phase == featureplan.PhasePrerequisite && drops:
		return g.windows[prerequisiteRemovalWindow], nil
	case phase == featureplan.PhasePrerequisite:
		return g.windows[prerequisiteCreationWindow], nil
	case phase == featureplan.PhaseType && drops && !rebuilds:
		return g.windows[typeRemovalWindow], nil
	case phase == featureplan.PhaseType:
		return g.windows[typeCreationWindow], nil
	case drops:
		return g.windows[removalWindow], nil
	default:
		return g.windows[creationWindow], nil
	}
}

// createdObjects returns every object created by a feature step. A type-phase
// drop of one of these objects is part of a replacement, so it shares the
// type creation window with the replacement's creation.
func createdObjects(features Result) map[objectidentity.Key]bool {
	created := make(map[objectidentity.Key]bool)
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			for _, effect := range step.Effects {
				if effect.Action == plangraph.Create {
					created[effect.Subject.Key()] = true
				}
			}
		}
	}
	return created
}

// refuseSplitReplacements requires a replacement to share one phase that
// permits its drop and creation to be ordered together. Default creation and
// removal windows put the creation first, which would meet the old object.
// Dependent, type and lifecycle phases each permit an owner to order both
// halves in one window. A drop in the lifecycle span and a creation in the default or
// the dependent window are permitted too, for a host whose span comes first: an owner that has
// to drop an object before the host's column changes and create it after them
// orders the two halves, and on a host whose span comes later that order has a
// cycle. The graph still checks their effects and dependencies.
func refuseSplitReplacements(features Result) error {
	type use struct {
		step  plangraph.StepID
		phase featureplan.Phase
	}
	dropped := make(map[objectidentity.Key]use)
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			for _, effect := range step.Effects {
				if effect.Action == plangraph.Drop {
					dropped[effect.Subject.Key()] = use{step: step.ID, phase: features.Phases[step.ID]}
				}
			}
		}
	}
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			for _, effect := range step.Effects {
				other, found := dropped[effect.Subject.Key()]
				if !found || effect.Action != plangraph.Create || other.step == step.ID {
					continue
				}
				if phase := features.Phases[step.ID]; phase == other.phase && (phase == featureplan.PhaseDependent || phase == featureplan.PhaseType || phase == featureplan.PhaseLifecycle) ||
					other.phase == featureplan.PhaseLifecycle && (phase == featureplan.PhaseDefault || phase == featureplan.PhaseDependent) {
					continue
				}
				return fmt.Errorf("%w: feature step %s/%s creates %s, which step %s/%s drops; a replacement is one step, "+
					"both halves ask for the dependent, type or lifecycle phase, or the drop asks for the lifecycle phase",
					ptaherr.ErrInvalidSchemaDiff, step.ID.Owner, step.ID.Name, effect.Subject, other.step.Owner, other.step.Name)
			}
		}
	}
	return nil
}
