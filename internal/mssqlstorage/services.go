package mssqlstorage

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

func checkTarget(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if platform.NormalizeDialect(target) != platform.SQLServer {
		return fmt.Errorf("%w: SQL Server storage %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
	}
	return nil
}

// side is the objects of one side of a comparison, keyed by kind and by
// [RefWith] under the target's identifier rules.
type side map[schemaext.Kind]map[objectidentity.Key]entry

// entry is one object of a side: its identity as recorded and its value.
type entry struct {
	ref   objectidentity.ID
	value schemaext.Value
}

// collect keys each object of a side. Two objects of one kind that the rules
// make one are refused with [schemaext.ErrDuplicate].
func collect(semantics identifier.Semantics, objects schemaext.Objects, representation schemaext.Representation) (side, error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	result := make(side, len(Kinds()))
	for _, object := range all {
		if err := ValidateRef(object.Ref); err != nil {
			return nil, err
		}
		if err := validateValue(object.Value); err != nil {
			return nil, err
		}
		if desired := isDesired(object.Value); desired != (representation == schemaext.Desired) {
			return nil, fmt.Errorf("%w: unexpected SQL Server storage value %T on the %s side", schemaext.ErrInvalidValue, object.Value, representation)
		}
		kind := object.Value.Kind()
		if result[kind] == nil {
			result[kind] = make(map[objectidentity.Key]entry)
		}
		// The object's identity is its reference, which the host keys the
		// request by; the value's own name is what a statement spells.
		key := RefWith(semantics, kind, object.Ref.Name.Source).Key()
		if previous, seen := result[kind][key]; seen {
			return nil, fmt.Errorf("%w: %s %q and %q are one object under the database collation",
				schemaext.ErrDuplicate, kindLabel(kind), previous.ref.Name.Source, object.Ref.Name.Source)
		}
		result[kind][key] = entry{ref: object.Ref, value: object.Value}
	}
	return result, nil
}

func isDesired(value schemaext.Value) bool {
	switch value.(type) {
	case *DesiredFilegroup, *DesiredFunction, *DesiredScheme:
		return true
	default:
		return false
	}
}

func kindLabel(kind schemaext.Kind) string {
	switch kind {
	case FilegroupKind:
		return "filegroup"
	case FunctionKind:
		return "partition function"
	default:
		return "partition scheme"
	}
}

// CompareService compares declared and read storage objects without database
// access. Its zero value is ready for concurrent use.
//
// A filegroup both sides hold differs when a file is on one side only, or
// when a declared file names a path and the server holds the file at another
// one; a declared file without a path matches the file wherever the server
// put it. A partition function differs in its input type, range or
// boundaries, compared by [SameBoundary]; a scheme in its function or its
// filegroup list.
//
// A schema manages a kind only when it declares at least one object of it,
// or asserts one object's absence. An object of a kind the schema declares
// nothing of, and one a source that cannot declare it leaves out, is adopted
// into the declaration, planned nothing for, and reported as unmanaged. A
// database keeps the filegroups and partitioning its administrators made
// until a schema starts to describe them; from then on the schema describes
// every one of that kind, and an undeclared one is removed.
//
// A declared scheme whose filegroup list is neither one entry nor one per
// partition of its function is refused: SQL Server answers it with error
// 7707 or 7708 only when the statement runs.
type CompareService struct{}

// CompareObjects returns a complete comparison, and counts the objects it
// compares. Invalid input and cancellation return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if len(request.Kinds) == 0 || slices.ContainsFunc(request.Kinds, func(kind schemaext.Kind) bool { return !slices.Contains(Kinds(), kind) }) ||
		len(request.Requests) != 0 {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: SQL Server storage comparison takes only its own kinds and no change request", schemaext.ErrInvalidValue)
	}
	desired, err := collect(request.Identifiers, request.Desired.Objects, schemaext.Desired)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	current, err := collect(request.Identifiers, request.Current.Objects, schemaext.Observed)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if err := checkSchemes(request.Identifiers, desired, current); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	for _, kind := range Kinds() {
		if !slices.Contains(request.Kinds, kind) {
			continue
		}
		for _, key := range orderedKeys(desired[kind], current[kind]) {
			if err := ctx.Err(); err != nil {
				return schemaext.ObjectComparisonResult{}, err
			}
			wanted, held := desired[kind][key], current[kind][key]
			switch {
			case held.value == nil:
				result.Changes = append(result.Changes, record(wanted.ref, change(nil, wanted.value)))
				result.Counts[0].Added++
			case wanted.value == nil && !managed(request.Desired.Coverage, kind, held.ref, len(desired[kind]) > 0):
				adopted, err := desiredOf(held.value)
				if err != nil {
					return schemaext.ObjectComparisonResult{}, err
				}
				if result.Desired.Objects, err = result.Desired.Objects.With(declared(kind, nameOf(adopted), adopted)); err != nil {
					return schemaext.ObjectComparisonResult{}, err
				}
				result.Unmanaged = append(result.Unmanaged, schemaext.UnmanagedObject{
					Subject: held.ref, Label: "SQL Server " + kindLabel(kind),
					Reason: "the schema declares no " + kindLabel(kind) + ", so it manages none and nothing is planned for this one",
				})
			case wanted.value == nil:
				result.Changes = append(result.Changes, record(held.ref, change(held.value, nil)))
				result.Counts[0].Removed++
			default:
				result.Counts[0].Matched++
				if differs(request.Identifiers, wanted.value, held.value) {
					result.Changes = append(result.Changes, record(wanted.ref, change(held.value, wanted.value)))
				}
			}
		}
	}
	return result, ctx.Err()
}

// orderedKeys is every key of either side, ordered by the name without case,
// then by the name as written, so the changes take one order on every run.
func orderedKeys(desired, current map[objectidentity.Key]entry) []objectidentity.Key {
	keys := make([]objectidentity.Key, 0, len(desired)+len(current))
	names := make(map[objectidentity.Key]string, len(desired)+len(current))
	for key, value := range current {
		keys, names[key] = append(keys, key), nameOf(value.value)
	}
	for key, value := range desired {
		if _, found := current[key]; !found {
			keys = append(keys, key)
		}
		names[key] = nameOf(value.value)
	}
	slices.SortFunc(keys, func(a, b objectidentity.Key) int {
		return cmp.Or(cmp.Compare(loose(names[a]), loose(names[b])), cmp.Compare(names[a], names[b]))
	})
	return keys
}

// managed reports whether the desired source manages an object of kind it
// does not declare, so its absence is meant: the source asserts the absence
// of that one object, or it describes the whole kind and declares at least
// one object of it.
func managed(coverage schemaext.Coverage, kind schemaext.Kind, ref objectidentity.ID, declares bool) bool {
	switch coverage.Lookup(kind, ref).State {
	case schemaext.Absent:
		return true
	case schemaext.Complete:
		return declares
	default:
		return false
	}
}

func record(subject objectidentity.ID, value *Change) schemaext.ChangeRecord {
	return schemaext.ChangeRecord{Subject: subject, Value: value}
}

// change pairs an observed and a declared value of one kind; either may be
// nil.
func change(before, after schemaext.Value) *Change {
	result := &Change{}
	switch typed := before.(type) {
	case *ObservedFilegroup:
		result.FilegroupBefore = cloned(typed)
	case *ObservedFunction:
		result.FunctionBefore = cloned(typed)
	case *ObservedScheme:
		result.SchemeBefore = cloned(typed)
	}
	switch typed := after.(type) {
	case *DesiredFilegroup:
		result.FilegroupAfter = cloned(typed)
	case *DesiredFunction:
		result.FunctionAfter = cloned(typed)
	case *DesiredScheme:
		result.SchemeAfter = cloned(typed)
	}
	return result
}

// desiredOf captures an observation as the declaration that keeps it.
func desiredOf(value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *ObservedFilegroup:
		return new(DesiredFilegroup(Filegroup(*typed).clone())), nil
	case *ObservedFunction:
		return new(DesiredFunction(PartitionFunction(*typed).clone())), nil
	case *ObservedScheme:
		return new(DesiredScheme(PartitionScheme(*typed).clone())), nil
	default:
		return nil, fmt.Errorf("%w: expected an observed SQL Server storage value, got %T", schemaext.ErrInvalidValue, value)
	}
}

// observedOf projects a declaration as the object a statement leaves.
func observedOf(value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *DesiredFilegroup:
		return new(ObservedFilegroup(Filegroup(*typed).clone())), nil
	case *DesiredFunction:
		return new(ObservedFunction(PartitionFunction(*typed).Canonical())), nil
	case *DesiredScheme:
		return new(ObservedScheme(PartitionScheme(*typed).Canonical())), nil
	default:
		return nil, fmt.Errorf("%w: expected a desired SQL Server storage value, got %T", schemaext.ErrInvalidValue, value)
	}
}

// differs reports whether a declared and an observed object of one kind
// differ, under the rules [CompareService] states.
func differs(semantics identifier.Semantics, wanted, held schemaext.Value) bool {
	switch declared := wanted.(type) {
	case *DesiredFilegroup:
		observed, _ := held.(*ObservedFilegroup)
		return len(fileChanges(semantics, Filegroup(*declared), Filegroup(*observed))) != 0
	case *DesiredFunction:
		observed, _ := held.(*ObservedFunction)
		return !sameFunction(PartitionFunction(*declared), PartitionFunction(*observed))
	case *DesiredScheme:
		observed, _ := held.(*ObservedScheme)
		return !sameScheme(semantics, PartitionScheme(*declared), PartitionScheme(*observed))
	default:
		return false
	}
}

func sameFunction(a, b PartitionFunction) bool {
	a, b = a.Canonical(), b.Canonical()
	if a.Input != b.Input || a.Range != b.Range || len(a.Values) != len(b.Values) {
		return false
	}
	// SQL Server sorts boundaries on creation. A multiset comparison
	// does not impose a client-side sort order on collated values.
	seen := make(map[string]int, len(a.Values))
	for _, value := range a.Values {
		seen[boundaryKey(a.Input, value)]++
	}
	for _, value := range b.Values {
		k := boundaryKey(a.Input, value)
		seen[k]--
		if seen[k] < 0 {
			return false
		}
	}
	return true
}

func sameScheme(semantics identifier.Semantics, a, b PartitionScheme) bool {
	a, b = a.Canonical(), b.Canonical()
	same := func(x, y string) bool { return key(semantics, x) == key(semantics, y) }
	return same(a.Function, b.Function) && slices.EqualFunc(a.Filegroups, b.Filegroups, same)
}

// fileChange is one difference between the files of a declared and an
// observed filegroup: a file to add, a file to remove, or a file the server
// holds at another path than the declaration names.
type fileChange struct {
	add, remove *File
	moved       string
}

// fileChanges lists the differences in declaration order, then in the order
// the server reports its files.
func fileChanges(semantics identifier.Semantics, declared, observed Filegroup) []fileChange {
	held := make(map[string]File, len(observed.Files))
	for _, file := range observed.Files {
		held[key(semantics, file.Name)] = file
	}
	wanted := make(map[string]bool, len(declared.Files))
	var changes []fileChange
	for _, file := range declared.Files {
		wanted[key(semantics, file.Name)] = true
		current, found := held[key(semantics, file.Name)]
		switch {
		case !found:
			changes = append(changes, fileChange{add: new(file)})
		// In a reverse plan current is the declaration. An unnamed
		// location on either side keeps the file where the server put it.
		case current.Path != "" && file.Path != "" && file.Path != current.Path:
			changes = append(changes, fileChange{moved: fmt.Sprintf("file %q of filegroup %q is at %q on the server and declared at %q",
				file.Name, declared.Name, current.Path, file.Path)})
		}
	}
	for _, file := range observed.Files {
		if !wanted[key(semantics, file.Name)] {
			changes = append(changes, fileChange{remove: new(file)})
		}
	}
	return changes
}

// checkSchemes refuses a declared scheme whose filegroup count does not fit
// its function, where the function is declared or held.
func checkSchemes(semantics identifier.Semantics, desired, current side) error {
	for _, scheme := range desired[SchemeKind] {
		declared, _ := scheme.value.(*DesiredScheme)
		if len(declared.Filegroups) == 1 {
			continue
		}
		functionKey := RefWith(semantics, FunctionKind, declared.Function).Key()
		var values int
		switch {
		case desired[FunctionKind][functionKey].value != nil:
			values = len(desired[FunctionKind][functionKey].value.(*DesiredFunction).Values)
		case current[FunctionKind][functionKey].value != nil:
			values = len(current[FunctionKind][functionKey].value.(*ObservedFunction).Values)
		default:
			return fmt.Errorf("%w: partition scheme %q names partition function %q, which is neither declared nor in the database",
				schemaext.ErrInvalidValue, declared.Name, declared.Function)
		}
		if len(declared.Filegroups) != values+1 {
			return fmt.Errorf("%w: partition scheme %q maps %d filegroups and partition function %q has %d partitions; "+
				"name one filegroup per partition, or one for all of them", schemaext.ErrInvalidValue,
				declared.Name, len(declared.Filegroups), declared.Function, values+1)
		}
	}
	return nil
}

// PlanService plans storage changes and the storage objects a whole-schema
// render declares. Its zero value is ready for concurrent use.
//
// Each step joins the prerequisite windows: a table or an index may be
// stored on a filegroup or a partition scheme, so a creation or a change runs
// before the host creates or changes any other object, and a drop, a removed
// file among them, after it removes every other object. A scheme orders
// itself after the filegroups and the function it reads through its effects.
// Every filegroup and file statement runs outside a transaction; see
// [Operation.Transaction].
//
// A change SQL Server makes only with SPLIT RANGE, MERGE RANGE or by
// recreating every table on the object -- new boundaries, range or input type
// of a function, another filegroup mapping of a scheme -- is refused by name,
// as is a file the server holds at another path than the declaration names.
type PlanService struct{}

// PlanFeatures returns complete receipts. Errors describe invalid requests,
// refused changes or cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) != 0 {
		return featureplan.Result{}, fmt.Errorf("%w: a SQL Server storage object has no table parent to assess", schemaext.ErrInvalidValue)
	}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	result := featureplan.Result{Complete: true}
	for index, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		value, ok := record.Value.(*Change)
		if !ok {
			return featureplan.Result{}, fmt.Errorf("%w: expected a SQL Server storage change, got %T", schemaext.ErrInvalidValue, record.Value)
		}
		if err := ValidateChange(value); err != nil {
			return featureplan.Result{}, err
		}
		operations, err := operationsOf(request.Identifiers, value)
		if err != nil {
			return featureplan.Result{}, err
		}
		receipt := featureplan.ChangePlan{Subject: record.Subject, Kind: ChangeKind, Strategy: strategy(value)}
		for position, operation := range operations {
			step := planStep(request.Identifiers, fmt.Sprintf("%06d/%03d", index, position), operation, featureplan.PhasePrerequisite)
			contribution.Steps = append(contribution.Steps, step)
			receipt.Steps = append(receipt.Steps, step.ID)
		}
		result.Changes = append(result.Changes, receipt)
	}
	if len(contribution.Steps) > 0 {
		contribution.Dependencies = append(contribution.Dependencies, order(contribution.Steps)...)
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// order is the dependencies between this owner's own steps, read off their
// effects: a step that creates or alters an object runs before a step that
// reads it, a step that reads an object runs before the step that drops it,
// and two steps that alter one filegroup keep the order of the changes. The
// graph orders one owner's steps only where the owner says so.
func order(steps []plangraph.Step[featureplan.Operation]) []plangraph.Dependency {
	var dependencies []plangraph.Dependency
	for i, first := range steps {
		for j, second := range steps {
			if i == j || !precedes(first, second, i < j) {
				continue
			}
			dependencies = append(dependencies, plangraph.Dependency{Before: first.ID, After: second.ID})
		}
	}
	return dependencies
}

// precedes reports whether step a must run before step b; earlier says
// whether a comes first among the changes.
func precedes(a, b plangraph.Step[featureplan.Operation], earlier bool) bool {
	for _, x := range a.Effects {
		for _, y := range b.Effects {
			if x.Subject.Key() != y.Subject.Key() {
				continue
			}
			switch {
			case (x.Action == plangraph.Create || x.Action == plangraph.Alter) && y.Action == plangraph.Read,
				x.Action == plangraph.Read && y.Action == plangraph.Drop,
				x.Action == plangraph.Alter && y.Action == plangraph.Alter && earlier:
				return true
			}
		}
	}
	return false
}

func strategy(value *Change) string {
	if value.ObjectKind() == FilegroupKind {
		return "run ALTER DATABASE outside a transaction; a scheme that uses the filegroup follows it"
	}
	return "create a partition function before the schemes that use it, and drop it after them"
}

// operationsOf is the operations one valid change takes, or the refusal of a
// change this owner does not plan.
func operationsOf(semantics identifier.Semantics, value *Change) ([]*Operation, error) {
	switch value.ObjectKind() {
	case FilegroupKind:
		switch {
		case value.FilegroupBefore == nil:
			return []*Operation{{Action: CreateFilegroup, Filegroup: new(Filegroup(*value.FilegroupAfter).clone())}}, nil
		case value.FilegroupAfter == nil:
			return []*Operation{{Action: DropFilegroup, Filegroup: new(Filegroup(*value.FilegroupBefore).clone())}}, nil
		}
		var operations []*Operation
		for _, difference := range fileChanges(semantics, Filegroup(*value.FilegroupAfter), Filegroup(*value.FilegroupBefore)) {
			switch {
			case difference.moved != "":
				return nil, fmt.Errorf("%w: %s; SQL Server moves a file only with the database offline, which Ptah does not plan",
					ptaherr.ErrUnsupportedFeature, difference.moved)
			case difference.add != nil:
				operations = append(operations, &Operation{Action: AddFile, Filegroup: &Filegroup{Name: value.FilegroupAfter.Name, Files: []File{*difference.add}}})
			default:
				operations = append(operations, &Operation{Action: RemoveFile, Filegroup: &Filegroup{Name: value.FilegroupBefore.Name, Files: []File{*difference.remove}}})
			}
		}
		return operations, nil
	case FunctionKind:
		switch {
		case value.FunctionBefore == nil:
			return []*Operation{{Action: CreateFunction, Function: new(PartitionFunction(*value.FunctionAfter).clone())}}, nil
		case value.FunctionAfter == nil:
			return []*Operation{{Action: DropFunction, Function: new(PartitionFunction(*value.FunctionBefore).clone())}}, nil
		}
		return nil, fmt.Errorf("%w: partition function %q changes its input type, range or boundaries; SQL Server changes boundaries "+
			"with ALTER PARTITION FUNCTION ... SPLIT RANGE or MERGE RANGE, which Ptah does not plan yet", ptaherr.ErrUnsupportedFeature, value.FunctionAfter.Name)
	default:
		switch {
		case value.SchemeBefore == nil:
			return []*Operation{{Action: CreateScheme, Scheme: new(PartitionScheme(*value.SchemeAfter).Canonical())}}, nil
		case value.SchemeAfter == nil:
			return []*Operation{{Action: DropScheme, Scheme: new(PartitionScheme(*value.SchemeBefore).clone())}}, nil
		}
		return nil, fmt.Errorf("%w: partition scheme %q changes its function or filegroups; SQL Server maps a scheme again only by "+
			"recreating it and every table and index on it, which Ptah does not plan", ptaherr.ErrUnsupportedFeature, value.SchemeAfter.Name)
	}
}

// PlanDeclarations creates each declared storage object for a whole-schema
// render, before every common step, in [Kinds] order: a filegroup, then a
// function, then the scheme that names both.
func (PlanService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	result := featureplan.DeclarationResult{Complete: true}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	objects := slices.Clone(request.Objects)
	slices.SortStableFunc(objects, func(a, b schemaext.Object) int {
		return cmp.Compare(slices.Index(Kinds(), a.Value.Kind()), slices.Index(Kinds(), b.Value.Kind()))
	})
	for index, object := range objects {
		if err := ctx.Err(); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		if err := validateValue(object.Value); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		if !isDesired(object.Value) {
			return featureplan.DeclarationResult{}, fmt.Errorf("%w: expected a desired SQL Server storage value, got %T", schemaext.ErrInvalidValue, object.Value)
		}
		operations, err := operationsOf(request.Identifiers, change(nil, object.Value))
		if err != nil {
			return featureplan.DeclarationResult{}, err
		}
		step := planStep(request.Identifiers, fmt.Sprintf("%06d/000", index), operations[0], featureplan.PhaseDefault)
		if len(request.CommonSteps) > 0 {
			common := request.CommonSteps[0]
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: step.ID, After: common.ID})
		}
		contribution.Steps = append(contribution.Steps, step)
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: object.Ref,
			Strategy: "create the storage object before the tables", Steps: []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		contribution.Dependencies = append(contribution.Dependencies, order(contribution.Steps)...)
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// fileKind names a data file in a step's effects. A file is a part of its
// filegroup's model, not an object of its own kind, so no model carries it.
const fileKind schemaext.Kind = "ptah.run/mssql/file"

// planStep is the step of one operation. A scheme reads its function and its
// filegroups, so the graph creates them before it and drops them after it.
func planStep(semantics identifier.Semantics, position string, operation *Operation, phase featureplan.Phase) plangraph.Step[featureplan.Operation] {
	action := plangraph.Create
	switch operation.Action {
	case DropFilegroup, DropFunction, DropScheme:
		action = plangraph.Drop
	case AddFile, RemoveFile:
		action = plangraph.Alter
	}
	subject := operation.Subject()
	effects := []plangraph.Effect{{Subject: RefWith(semantics, schemaext.Kind(subject.Kind), subject.Name.Source), Action: action}}
	// A file is created and dropped as an object of its own, so a removed file
	// joins the window of drops, after the tables whose rows it held.
	switch operation.Action {
	case AddFile:
		effects = append(effects, plangraph.Effect{Subject: RefWith(semantics, fileKind, operation.Filegroup.Files[0].Name), Action: plangraph.Create})
	case RemoveFile:
		effects = append(effects, plangraph.Effect{Subject: RefWith(semantics, fileKind, operation.Filegroup.Files[0].Name), Action: plangraph.Drop})
	}
	if operation.Scheme != nil {
		effects = append(effects, plangraph.Effect{Subject: RefWith(semantics, FunctionKind, operation.Scheme.Function), Action: plangraph.Read})
		seen := make(map[string]bool)
		for _, filegroup := range operation.Scheme.Filegroups {
			if seen[key(semantics, filegroup)] || loose(filegroup) == loose(PrimaryFilegroup) {
				continue
			}
			seen[key(semantics, filegroup)] = true
			effects = append(effects, plangraph.Effect{Subject: RefWith(semantics, FilegroupKind, filegroup), Action: plangraph.Read})
		}
	}
	return plangraph.Step[featureplan.Operation]{
		// Zero-padded, because a scheduler orders independent steps by name
		// and the statements should keep the order of the changes.
		ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("storage/%s/%s", position, operation.Action)},
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: phase},
		Effects:     effects,
		Transaction: operation.Transaction(),
		Impact:      operation.Effect(),
	}
}

// ReverseService reconstructs the prior object from complete operands. Its
// zero value is ready for concurrent use and never reads a database.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on
// error or cancellation. An added object is dropped, a dropped one created
// again as the read found it, and a changed one set back to what it was.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if err := checkTarget(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, ok := record.Value.(*Change)
		if !ok {
			return nil, fmt.Errorf("%w: reversal requires a SQL Server storage change", schemaext.ErrInvalidValue)
		}
		if err := ValidateChange(value); err != nil {
			return nil, err
		}
		before, after := operands(value)
		var reversedBefore, reversedAfter schemaext.Value
		var forward []schemaext.ProjectedValue
		var err error
		if after != nil {
			if reversedBefore, err = observedOf(after); err != nil {
				return nil, err
			}
			forward = []schemaext.ProjectedValue{{Placement: schemaext.ObjectPlacement, Kind: after.Kind(), Value: reversedBefore.Clone()}}
		}
		if before != nil {
			if reversedAfter, err = desiredOf(before); err != nil {
				return nil, err
			}
		}
		result = append(result, schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: change(reversedBefore, reversedAfter)},
			ForwardState: forward, Strategy: "restore the storage object as the read found it"})
	}
	return result, ctx.Err()
}

// operands is the observed and the declared value of a valid change, either
// nil where the change has none.
func operands(value *Change) (before, after schemaext.Value) {
	switch value.ObjectKind() {
	case FilegroupKind:
		return optional(value.FilegroupBefore), optional(value.FilegroupAfter)
	case FunctionKind:
		return optional(value.FunctionBefore), optional(value.FunctionAfter)
	default:
		return optional(value.SchemeBefore), optional(value.SchemeAfter)
	}
}

// ConvertService converts storage objects between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		if err := validateValue(value); err != nil {
			return nil, err
		}
		var converted schemaext.Value
		var err error
		switch {
		case request.From == schemaext.Desired && request.To == schemaext.Observed && isDesired(value):
			converted, err = observedOf(value)
		case request.From == schemaext.Observed && request.To == schemaext.Desired && !isDesired(value):
			converted, err = desiredOf(value)
		default:
			return nil, fmt.Errorf("%w: invalid SQL Server storage conversion of %T", schemaext.ErrInvalidValue, value)
		}
		if err != nil {
			return nil, err
		}
		result = append(result, converted)
	}
	return result, ctx.Err()
}

// RelationService reports what each storage object references: a scheme
// its function and its filegroups. A filegroup and a function reference
// nothing. Every record is complete. Its zero value is ready for concurrent
// use.
type RelationService struct{}

// DescribeRelations returns one record per value, in input order.
func (RelationService) DescribeRelations(ctx context.Context, request schemaext.RelationRequest) (schemaext.RelationResult, error) {
	if err := checkTarget(ctx, request.Target, "relation discovery"); err != nil {
		return schemaext.RelationResult{}, err
	}
	result := schemaext.RelationResult{Complete: true, Values: make([]schemaext.ValueRelations, 0, len(request.Values))}
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return schemaext.RelationResult{}, err
		}
		if err := validateValue(value.Value); err != nil {
			return schemaext.RelationResult{}, err
		}
		record := schemaext.ValueRelations{Subject: value.Subject, Complete: true}
		var scheme PartitionScheme
		switch typed := value.Value.(type) {
		case *DesiredScheme:
			scheme = PartitionScheme(*typed)
		case *ObservedScheme:
			scheme = PartitionScheme(*typed)
		}
		if scheme.Name != "" {
			record.Dependencies = append(record.Dependencies, RefWith(request.Identifiers, FunctionKind, scheme.Function))
			for _, filegroup := range scheme.Canonical().Filegroups {
				if loose(filegroup) != loose(PrimaryFilegroup) {
					record.Dependencies = append(record.Dependencies, RefWith(request.Identifiers, FilegroupKind, filegroup))
				}
			}
		}
		result.Values = append(result.Values, record)
	}
	return result, ctx.Err()
}

// ReportService reports captured storage objects without inspecting a
// server. Its zero value is ready for concurrent use.
type ReportService struct{}

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{
		{Kind: FilegroupKind, DisplayName: "filegroups", Metrics: []schemaext.MetricDefinition{{Name: "filegroups", Help: "SQL Server filegroups"}}},
		{Kind: FunctionKind, DisplayName: "partition functions", Metrics: []schemaext.MetricDefinition{{Name: "partition_functions", Help: "SQL Server partition functions"}}},
		{Kind: SchemeKind, DisplayName: "partition schemes", Metrics: []schemaext.MetricDefinition{{Name: "partition_schemes", Help: "SQL Server partition schemes"}}},
	}
}

// ReportValues returns one report per value. Errors and cancellation expose
// no partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	metrics := map[schemaext.Kind]string{FilegroupKind: "filegroups", FunctionKind: "partition_functions", SchemeKind: "partition_schemes"}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := validateValue(value); err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: value.Kind(), Counts: []schemaext.MetricCount{{Name: metrics[value.Kind()], Value: 1}}})
	}
	return reports, ctx.Err()
}
