package postgres

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/tableref"
)

// ResolvesBodyAtCreate reports whether the PostgreSQL family resolves the
// names in routine's body when the routine is created, so that everything the
// body reads has to exist first ([deporder.BodyResolution]).
//
// That is a LANGUAGE sql routine. A PL/pgSQL body is parsed at creation and
// resolved at its first call: measured on PostgreSQL 18.6, a PL/pgSQL function
// reading a table that does not exist is created. A routine stating no
// language is refused by the server, so it has nothing to order.
func ResolvesBodyAtCreate(routine schemamodel.Function) bool {
	return strings.EqualFold(strings.TrimSpace(routine.Language), "sql")
}

// routinePlacements says where each routine this plan creates or replaces
// goes; see [deporder.PlaceRoutines], which is the rule. A replaced routine is
// placed by its new definition, because that is the one the server resolves.
// A routine the view rebuild owns is placed with it; see [routineInRebuild].
func (p *Planner) routinePlacements(diff *difftypes.SchemaDiff, rebuild viewRebuild) (map[string]deporder.RoutinePlacement, error) {
	routines := diff.FunctionsAdded.Declarations()
	for _, fnDiff := range diff.FunctionsModified {
		if fnDiff.Desired.Name != "" {
			routines = append(routines, fnDiff.Desired)
		}
	}
	created, err := routineCreation(diff, rebuild)
	if err != nil {
		return nil, err
	}
	placements := deporder.PlaceRoutinesIn(
		routines,
		diff.DeclaredFunctions.Dependencies,
		created,
		p.targetDialect(),
		ResolvesBodyAtCreate,
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
	)
	for name := range placements {
		if rebuild.ownsRoutine(name) {
			placements[name] = routineInRebuild
		}
	}
	return placements, nil
}

// routineCreation is what this plan creates that a routine's definition can
// name. A rebuilt user type counts, because it is dropped and created again
// after the routines placed first. A table gaining a column counts, because a
// LANGUAGE sql body reading the column is refused until the column exists. A
// type a feature owner creates, rebuilds or changes counts as a common one
// does: the owner's statement joins the type window, which the routines
// naming it follow. And so does every view and materialized view the view
// rebuild creates again or replaces after its drops: before that point it is
// absent or holds its old definition.
func routineCreation(diff *difftypes.SchemaDiff, rebuild viewRebuild) (deporder.RoutineCreation, error) {
	var created deporder.RoutineCreation
	owned, err := schemaext.CreatedTypes(diff.FeatureChanges)
	if err != nil {
		return deporder.RoutineCreation{}, err
	}
	for _, defined := range owned {
		created.Types = append(created.Types, schemamodel.QualifyTableName(defined.ID.Schema.Authored(), defined.ID.Name.Source))
	}
	// A routine an owner creates, such as an aggregate, joins the plan right
	// after the tables, so a body that calls it waits as one that reads a table
	// does.
	routines, err := schemaext.CreatedRoutines(diff.FeatureChanges)
	if err != nil {
		return deporder.RoutineCreation{}, err
	}
	for _, defined := range routines {
		created.Relations = append(created.Relations, schemamodel.QualifyTableName(defined.ID.Schema.Authored(), defined.ID.Name.Source))
	}
	created.Types = append(created.Types, diff.EnumsAdded.Names()...)
	for _, enumDiff := range diff.EnumsModified {
		if enumDiff.Rebuilds() {
			created.Types = append(created.Types, enumDiff.EnumName)
		}
	}
	created.Relations = append(created.Relations, diff.TablesAdded.Names()...)
	created.Relations = append(created.Relations, diff.ViewsAdded.Names()...)
	created.Relations = append(created.Relations, diff.MaterializedViewsAdded.Names()...)
	for _, tableDiff := range diff.TablesModified {
		if len(tableDiff.ColumnsAdded) > 0 {
			created.Relations = append(created.Relations, tableDiff.TableName)
		}
	}
	for _, object := range rebuild.late() {
		if !object.Routine {
			created.Relations = append(created.Relations, object.Name)
		}
	}
	return created, nil
}

// addNewFunctions creates the routines this plan adds that are placed at
// placement, callees before their callers.
func (p *Planner) addNewFunctions(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	placements map[string]deporder.RoutinePlacement,
	placement deporder.RoutinePlacement,
) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, fn := range orderedAddedRoutines(diff) {
		if placements[fn.Name] == placement {
			result = append(result, p.addedRoutine(diff, fn, semantics)...)
		}
	}
	return result
}

func orderedAddedRoutines(diff *difftypes.SchemaDiff) []schemamodel.Function {
	return deporder.FunctionsForCreateWithOrdering(
		diff.FunctionsAdded.Declarations(),
		diff.DeclaredFunctions.Order,
		diff.DeclaredFunctions.Dependencies,
	)
}

// modifyExistingFunctions replaces the routines this plan changes that are
// placed at placement.
func (p *Planner) modifyExistingFunctions(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	placements map[string]deporder.RoutinePlacement,
	placement deporder.RoutinePlacement,
) []ast.Node {
	// The definition travels WITH the change (stokaro/ptah#2315). Without it
	// there is no faithful CREATE OR REPLACE to emit -- the change map records
	// what differs, never the whole body and attribute set -- so a change
	// carrying none is skipped.
	for _, fnDiff := range diff.FunctionsModified {
		if fnDiff.Desired.Name == "" || placements[fnDiff.Desired.Name] != placement {
			continue
		}
		result = append(result, p.modifiedFunctionNodes(fnDiff, diff)...)
	}
	return result
}

// relationRoutines are the routines placed with the relations, and where each
// of them is created.
type relationRoutines struct {
	// objects are the routines as entries in the view-like ordering. Added
	// routines come first, in call order, and replaced ones after them, so a
	// routine that neither reads a view nor is called by one keeps the place it
	// had among the routines.
	objects []deporder.ViewLike
	// nodes are the statements each routine name stands for: every overload,
	// and a replacement's drop where it needs one.
	nodes map[string][]ast.Node
	// tableSteps is the table phase: every new table, and the routines among
	// objects that a table's column default or CHECK calls, moved in between;
	// see [deporder.TablesWithRoutinesForCreate].
	tableSteps []deporder.TableStep
}

// viewLikes are the routines left for the view-like ordering: the ones the
// table phase does not create.
func (r relationRoutines) viewLikes() []deporder.ViewLike {
	inTablePhase := make(map[string]bool)
	for _, step := range r.tableSteps {
		if step.Routine {
			inTablePhase[step.Name] = true
		}
	}
	objects := make([]deporder.ViewLike, 0, len(r.objects))
	for _, object := range r.objects {
		if !inTablePhase[object.Name] {
			objects = append(objects, object)
		}
	}
	return objects
}

// relationRoutines collects the routines placed with the relations and decides
// which of them the table phase creates.
func (p *Planner) relationRoutines(
	diff *difftypes.SchemaDiff,
	placements map[string]deporder.RoutinePlacement,
) relationRoutines {
	routines := relationRoutines{nodes: make(map[string][]ast.Node)}
	var declarations []schemamodel.Function
	add := func(routine schemamodel.Function, statements []ast.Node) {
		if _, seen := routines.nodes[routine.Name]; !seen {
			routines.objects = append(routines.objects, deporder.ViewLike{
				Name:      routine.Name,
				Body:      deporder.RoutineOrderingBody(routine, ResolvesBodyAtCreate),
				Routine:   true,
				DependsOn: diff.DeclaredFunctions.Dependencies[routine.Name],
			})
		}
		routines.nodes[routine.Name] = append(routines.nodes[routine.Name], statements...)
		declarations = append(declarations, routine)
	}
	for _, fn := range orderedAddedRoutines(diff) {
		if placements[fn.Name] == deporder.RoutineWithRelations {
			add(fn, p.addedRoutine(diff, fn, diff.EffectiveIdentifierSemantics(p.targetDialect())))
		}
	}
	for _, fnDiff := range diff.FunctionsModified {
		if fnDiff.Desired.Name != "" && placements[fnDiff.Desired.Name] == deporder.RoutineWithRelations {
			add(fnDiff.Desired, p.modifiedFunctionNodes(fnDiff, diff))
		}
	}
	routines.tableSteps = deporder.TablesWithRoutinesForCreateIn(
		tableCreations(diff),
		declarations,
		diff.DeclaredFunctions.Dependencies,
		p.targetDialect(),
		ResolvesBodyAtCreate,
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
	)
	return routines
}

// refuseRecreatedFunctionInUse refuses a change that drops a function and
// creates it again while an object, such as an aggregate, calls the function by
// its definition. The server refuses that drop.
func (p *Planner) refuseRecreatedFunctionInUse(diff *difftypes.SchemaDiff) error {
	if diff == nil {
		return nil
	}
	for _, change := range diff.FunctionsModified {
		if change.CalledBy == "" || !replacementIsRefused(change) {
			continue
		}
		return fmt.Errorf("%w: a changed %s of function %s needs a drop, and the server refuses it because %s calls the function; "+
			"declare the changed function under another name and let %s call it, or drop %s in a migration of its own",
			ptaherr.ErrUnsupportedFeature, refusedReplacementChanges(change), change.FunctionName, change.CalledBy, change.CalledBy, change.CalledBy)
	}
	return nil
}

// tableCreations are the tables the table phase creates, in dependency order,
// and the existing tables gaining columns: their column defaults are added
// before the view-likes too, so a routine one calls has to come first as well.
func tableCreations(diff *difftypes.SchemaDiff) []deporder.TableCreation {
	creations := diff.TablesAdded.Qualified(diff.DeclaredUserTypes, DialectName).InDependencyOrder()
	tables := make([]deporder.TableCreation, 0, len(creations)+len(diff.TablesModified))
	for _, creation := range creations {
		tables = append(tables, deporder.TableCreation{
			Name:        creation.Name,
			Expressions: deporder.TableExpressions(creation.Table.Checks, creation.Fields, creation.Constraints),
		})
	}
	for _, tableDiff := range diff.TablesModified {
		if len(tableDiff.ColumnsAdded) == 0 {
			continue
		}
		tables = append(tables, deporder.TableCreation{
			Name:        tableDiff.TableName,
			Expressions: deporder.TableExpressions(nil, tableDiff.ColumnsAdded, nil),
			Existing:    true,
		})
	}
	return tables
}

// placeOwnedRoutines gives a routine an owner creates or changes in place a place
// of its own where the creation window does not serve it: after a routine it calls
// that waits for a table or a view, or, for a created one, ahead of a routine a
// new table calls that calls it in turn. result is the whole common sequence.
func placeOwnedRoutines(result []ast.Node, diff *difftypes.SchemaDiff, windows *featurehost.Windows, semantics identifier.Semantics) error {
	created, err := schemaext.CreatedRoutines(diff.FeatureChanges)
	if err != nil {
		return err
	}
	place := func(defined schemaext.DefinedRoutine, at int) {
		calls := strings.Join(append(slices.Clone(defined.Calls), ""), "();")
		for i, node := range result[windows.Creation:] {
			if function, ok := node.(*ast.CreateFunctionNode); ok && deporder.ReferencesRelation(calls, function.Name, semantics) {
				at = windows.Creation + i + 1
			}
		}
		if at != windows.Creation {
			windows.Objects = append(windows.Objects, featurehost.ObjectWindow{Subject: defined.ID, At: at})
		}
	}
	for _, defined := range created {
		name := tableref.CanonicalExact(defined.ID.Schema.Source, defined.ID.Name.Source)
		at := windows.Creation
		for i, node := range slices.Backward(result[:windows.Creation]) {
			if function, ok := node.(*ast.CreateFunctionNode); ok && ResolvesBodyAtCreate(schemamodel.Function{Language: function.Language}) &&
				deporder.ReferencesRelation(function.Body+" "+function.Parameters, name, semantics) {
				at = i
			}
		}
		place(defined, at)
	}
	inPlace, err := routinesChangedInPlace(diff, created)
	if err != nil {
		return err
	}
	for _, defined := range inPlace {
		place(defined, windows.Creation)
	}
	return nil
}

// routinesChangedInPlace are the routines of the feature changes that the
// desired schema defines and the plan does not create: an aggregate that gets
// another state function or another comment. What calls one keeps calling it, so
// only what it calls orders its statement.
func routinesChangedInPlace(diff *difftypes.SchemaDiff, created []schemaext.DefinedRoutine) ([]schemaext.DefinedRoutine, error) {
	var changed []schemaext.DefinedRoutine
	for _, change := range diff.FeatureChanges {
		object, found, err := diff.Features.DesiredObjects.Get(change.Subject)
		if err != nil {
			return nil, err
		}
		definer, defines := object.Value.(schemaext.RoutineDefiner)
		if !found || !defines {
			continue
		}
		defined := definer.DefinedRoutine(object.Ref)
		if !slices.ContainsFunc(created, func(other schemaext.DefinedRoutine) bool { return other.ID.Key() == defined.ID.Key() }) {
			changed = append(changed, defined)
		}
	}
	return changed, nil
}
