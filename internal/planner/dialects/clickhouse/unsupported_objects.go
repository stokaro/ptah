package clickhouse

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chpolicysource"
	"ptah.run/internal/deporder"
	"ptah.run/internal/droppedviews"
	"ptah.run/internal/modelast"
)

// reportUnsupportedObjectsBeforeTables and planObjectsAfterTables append the
// shared schema-object AST nodes in the same order as offline rendering. The
// ClickHouse renderer turns supported plain views into DDL and unsupported
// shapes into named diagnostics.
//
// Both paths route the same nodes through the renderer. Views and materialized
// views preserve their bodies and render as executable DDL; object kinds the
// ClickHouse model cannot represent safely retain their named not-supported
// diagnostics.
//
// The split around the table statements reproduces the order the converter uses
// for `render`, so the two surfaces agree line for line and not merely as sets.
//
// Unsupported nodes carry identity only because that is all their diagnostics
// read. View-like additions and replacements resolve the declaration, carry
// their bodies through modelast, and share one deporder.ViewLikesForCreate
// pass so dependencies precede the objects that read them. Diagnostic comments
// are stripped before execution by atlasschema.SplitApplyStatements.
func reportUnsupportedObjectsBeforeTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	return reportSequences(result, diff)
}

// planObjectsAfterTables sequences everything the ClickHouse plan emits once the
// tables exist. Two of its phases are not diagnostics: roles and grants are
// planned as real statements by rbac.go, which is what stokaro/ptah#1025 asked
// for.
//
// They keep the slots their diagnostics held, and each slot is now load-bearing
// twice over. Roles come first because a grant to a role the server does not know
// fails with Code 511 (UNKNOWN_ROLE), and grants sit between the row-level
// security phase and the triggers because that is where the offline render path
// emits them -- the two surfaces have to agree on order, not merely on content.
//
// The drops of the materialized views the plan replaces come back apart, as
// replacementDrops: they are a phase of their own, ahead of the column and
// feature steps, so a view is gone before anything it reads changes and is
// recreated after. The phase begins with the probes of [viewSecurityProbes],
// also where a view takes the name of a dropped table or of a dropped view of
// the other kind, and the drop itself is among the later objects.
func planObjectsAfterTables(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	caps capability.Capabilities,
	handovers nameHandovers,
) (after, replacementDrops []ast.Node, err error) {
	result = planRoles(result, diff, caps)
	result = reportFunctions(result, diff, unsupportedFunctions)

	result, replacementDrops, err = reportViewLikes(result, diff, caps, handovers)
	if err != nil {
		return nil, nil, err
	}
	result = planGrants(result, diff, handovers.revoked)
	result = reportTriggers(result, diff)
	return result, replacementDrops, nil
}

func reportSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, sequence := range diff.SequencesAdded {
		result = append(result, ast.NewCreateSequence(sequence.QualifiedName()))
	}
	for _, sequence := range diff.SequencesModified {
		result = append(result, ast.NewAlterSequence(sequence.SequenceName))
	}
	for _, sequence := range diff.SequencesRemoved {
		result = append(result, ast.NewDropSequence(sequence.QualifiedName()))
	}
	return result
}

type routinePhase uint8

const (
	lambdaFunctions routinePhase = iota
	unsupportedFunctions
)

// Only SQL lambdas run before table defaults. Diagnostics for other
// routine shapes keep their place beside the grant and trigger reports.
func reportFunctions(result []ast.Node, diff *difftypes.SchemaDiff, phase routinePhase) []ast.Node {
	lambdas := phase == lambdaFunctions
	for _, routine := range diff.FunctionsAdded {
		if strings.Contains(routine.Body, "->") != lambdas {
			continue
		}
		node := modelast.FromFunction(routine.Function)
		result = append(result, node)
	}
	for _, function := range diff.FunctionsModified {
		if strings.Contains(function.Desired.Body, "->") != lambdas {
			continue
		}
		node := modelast.FromFunction(function.Desired).SetReplace()
		node.Name = function.FunctionName
		result = append(result, node)
	}
	if lambdas {
		return result
	}
	for _, routine := range diff.FunctionsRemoved {
		if strings.Contains(routine.Body, "->") {
			continue
		}
		result = append(result, ast.NewDropFunction(routine.Name))
	}
	return result
}

// viewLikeIdentity keys a planned view-like node by kind as well as name, so a
// map lookup can never hand a materialized view's node to a plain view.
type viewLikeIdentity struct {
	name         string
	materialized bool
}

func identityOf(object deporder.ViewLike) viewLikeIdentity {
	return viewLikeIdentity{name: object.Name, materialized: object.Materialized}
}

// reportViewLikes plans plain views and materialized views in one pass.
//
// The two kinds share one dependency order because either can read the other
// and ClickHouse resolves a query when the object is created: a CREATE VIEW
// naming an object that does not exist yet is refused with
// "Unknown table expression identifier ... (UNKNOWN_TABLE)" rather than left to
// fail later. The offline render path orders the two kinds together for the
// same reason, so planning them separately would make the two surfaces disagree
// as well as emit an unexecutable order.
//
// A changed materialized view is planned as a drop followed by a create, the
// shape the PostgreSQL planner uses. Those drops are emitted before every create
// so the object being replaced is gone first. A changed plain view needs none,
// because CREATE OR REPLACE VIEW is one statement.
//
// ClickHouse does have an in-place edit, and it is deliberately not what this
// emits. Measured on 26.7.3.19 and on 24.10.4.191,
// `ALTER TABLE <mv> MODIFY QUERY <select>` rewrites system.tables.as_select and
// leaves every accumulated row in the storage table -- but only while the
// projection is unchanged. A select naming one different output column is
// refused outright:
//
//	ALTER TABLE mq MODIFY QUERY SELECT sum(id) AS total FROM users
//	-> Code: 16. DB::Exception: Column total does not exist in the
//	   materialized view's inner table. (NO_SUCH_COLUMN_IN_TABLE)
//
// A schemamodel.MaterializedView carries a body and no column list, and nothing
// here parses the select, so the planner cannot tell offline which of the two a
// given body change is. Drop and create is the shape that covers both, and what
// it costs is the stored rows. See the discussion on #1519.
//
// The plain view beside it is not affected either way: MODIFY QUERY on a View is
// "Alter of type 'MODIFY_QUERY' is not supported by storage View.
// (NOT_IMPLEMENTED)", and CREATE OR REPLACE VIEW already covers it.
//
// An object can also change KIND without changing its name. The plain-view and
// materialized-view comparators are independent, so a name declared as one kind
// and living in the database as the other arrives as an addition of the desired
// kind next to a removal of the live kind, and the two do not have to spell the
// name the same way: measured through migration/schemadiff, a declared view "x"
// against a database holding a materialized view produces
// ViewsAdded=[x] with MaterializedViewsRemoved=[ptah_test.x]. ClickHouse
// refuses the create while the old object still owns the name — measured on
// server 26.7.3.19, both directions answer "Code: 57. DB::Exception: Table
// ptah_test.x already exists. (TABLE_ALREADY_EXISTS)" — so those removals are
// emitted BEFORE the create pass. They are moved rather than added, so the plan
// still names each object exactly once.
func reportViewLikes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	caps capability.Capabilities,
	handovers nameHandovers,
) (planned, replacementDrops []ast.Node, err error) {
	semantics := diff.EffectiveIdentifierSemantics(platform.ClickHouse)
	capacity := len(diff.ViewsAdded) + len(diff.ViewsModified) +
		len(diff.MaterializedViewsAdded) + len(diff.MaterializedViewsModified)
	objects := make([]deporder.ViewLike, 0, capacity)
	nodes := make(map[viewLikeIdentity]ast.Node, capacity)

	replaced, gone := droppedviews.Split(diff, semantics)
	for _, removal := range replaced {
		result = append(result, dropViewLike(removal))
	}

	for _, view := range diff.ViewsAdded {
		object, node := clickHouseViewChangeFor(view, caps)
		objects = append(objects, object)
		nodes[identityOf(object)] = node
	}
	for _, view := range diff.ViewsModified {
		// A view whose only changes are attached settings keeps its comment
		// and its columns: the owner changes the settings in place.
		if len(view.Changes) == 0 && len(view.FeatureChanges) > 0 && view.KeepsDefinition() {
			continue
		}
		object, node, err := clickHouseRewrittenView(view, caps)
		if err != nil {
			return nil, nil, err
		}
		objects = append(objects, object)
		nodes[identityOf(object)] = node
	}
	for _, view := range diff.MaterializedViewsAdded {
		object, node := clickHouseMaterializedViewChangeFor(view, caps)
		objects = append(objects, object)
		nodes[identityOf(object)] = node
	}
	for _, view := range diff.MaterializedViewsModified {
		// A view whose only changes are attached settings their owner applies
		// in place, such as a refresh schedule changing to another, keeps its
		// rows: the owner plans those changes. Everything else is a drop and a
		// create, which does not.
		if !view.Replaces() {
			continue
		}
		object, node, err := clickHouseMaterializedViewChange(view, caps)
		if err != nil {
			return nil, nil, err
		}
		replacementDrops = appendMaterializedViewReplacementDrop(replacementDrops, view.ViewName, caps)
		objects = append(objects, object)
		nodes[identityOf(object)] = node
	}

	if len(replacementDrops)+len(replaced)+len(handovers.tables) > 0 {
		planned := make([]ast.Node, 0, len(objects))
		for _, object := range objects {
			planned = append(planned, nodes[identityOf(object)])
		}
		probes, err := viewSecurityProbes(planned, semantics)
		if err != nil {
			return nil, nil, err
		}
		replacementDrops = append(probes, replacementDrops...)
	}

	restores, err := rowPolicyRestores(diff, replaced, semantics)
	if err != nil {
		return nil, nil, err
	}
	result = append(result, restores...)
	for _, object := range deporder.ViewLikesForCreateForDialect(objects, platform.ClickHouse) {
		result = append(result, nodes[identityOf(object)])
	}
	vacated := droppedviews.Vacated(diff, semantics)
	for _, removal := range gone {
		if slices.Contains(handovers.viewLikes, removal) {
			continue
		}
		if droppedviews.Holds(vacated, removal.Name, semantics) {
			result = append(result, rowPolicyDrops(diff, removal.Name, semantics)...)
		}
		result = append(result, dropViewLike(removal))
	}
	return result, replacementDrops, nil
}

// dropViewLike drops the view or materialized view removal names.
func dropViewLike(removal droppedviews.Removal) ast.Node {
	if removal.Materialized {
		return ast.NewDropMaterializedView(removal.Name).SetIfExists()
	}
	return ast.NewDropView(removal.Name).SetIfExists()
}

// rowPolicyDrops drops the row policies the read recorded on the view or
// materialized view the plan drops under name. ClickHouse binds a policy to a
// name and keeps it when the relation is dropped, so a policy left behind
// would filter the next relation created under the name, a table among them,
// and the next plan would find it without its relation. The read cannot
// describe a policy on a view, so it is a coverage record rather than an
// object, and the statement drops it by name. A view another view or
// materialized view replaces keeps its policies, as a rebuilt table does
// ([droppedviews.Vacated]).
func rowPolicyDrops(diff *difftypes.SchemaDiff, name string, semantics identifier.Semantics) []ast.Node {
	var nodes []ast.Node
	for _, record := range chpolicysource.Undescribed(diff.Features.CurrentCoverage) {
		if !droppedviews.Below([]droppedviews.Removal{{Name: name}}, record.Subject, semantics) {
			continue
		}
		nodes = append(nodes, &ast.ExtensionStatement{Payload: &chast.RowPolicyCommand{Action: "DROP",
			Database: chschema.RowPolicyDatabase(record.Subject), Table: record.Subject.Parent.Source, Name: record.Subject.Name.Source},
			Transaction: plangraph.TransactionForbidden})
	}
	return nodes
}

// rowPolicyRestores creates the row policies the target holds on each view or
// materialized view the plan creates under a name no view-like removal gives
// up. Such a policy is one the target's read could not describe, so it is a
// coverage record on the desired side, and its definition is the object the
// read kept beside it ([difftypes.FeatureContext.ContextObjects]). Only a
// rollback has such a desired side: the down migration of a plan that dropped
// a view, which dropped its policies with it ([rowPolicyDrops]), creates its
// policies again and then the view. A declaration cannot write a policy on a
// view, so a forward plan has none to create. A view another view-like
// replaces keeps its policies, and nothing creates them.
//
// The policies come ahead of every view the plan creates, because the
// statements run without a transaction and the order decides what a failure
// leaves. ClickHouse accepts a policy on a name that holds no relation, and
// filters the relation created under it later, as measured on 24.10.4.191
// and 26.10.3.7. So a policy that fails, on a role dropped since the read for
// example, leaves no view that shows the rows it hid, and a view that fails
// leaves a policy on a name with no relation, which the next read reports.
//
// A policy whose definition the read did not keep is named in a note, with
// the reason, rather than left out.
func rowPolicyRestores(diff *difftypes.SchemaDiff, replaced []droppedviews.Removal, semantics identifier.Semantics) ([]ast.Node, error) {
	records := chpolicysource.Undescribed(diff.Features.DesiredCoverage)
	if len(records) == 0 {
		return nil, nil
	}
	definitions, err := diff.Features.ContextObjects.All()
	if err != nil {
		return nil, err
	}
	var nodes []ast.Node
	for _, name := range slices.Concat(diff.ViewsAdded.Names(), diff.MaterializedViewsAdded.Names()) {
		if droppedviews.Holds(replaced, name, semantics) {
			continue
		}
		created := []droppedviews.Removal{{Name: name}}
		for _, record := range records {
			if !droppedviews.Below(created, record.Subject, semantics) {
				continue
			}
			policy, found := rowPolicyDefinition(definitions, created, record.Subject, semantics)
			if !found {
				nodes = append(nodes, ast.NewComment(fmt.Sprintf(
					"CLICKHOUSE: row policy %q on %q is not created again: the read kept no definition of it (%s)",
					record.Subject.Name.Source, record.Subject.Parent.Source, record.Knowledge.Reason)))
				continue
			}
			nodes = append(nodes, &ast.ExtensionStatement{Payload: &chast.RowPolicyCommand{Action: "CREATE",
				Database: chschema.RowPolicyDatabase(record.Subject), Table: record.Subject.Parent.Source, Name: record.Subject.Name.Source,
				Values: policy.Desired(), FilterSet: policy.Filter != nil, RolesSet: true},
				Transaction: plangraph.TransactionForbidden})
		}
	}
	return nodes, nil
}

// rowPolicyDefinition finds the definition of the policy subject names among
// definitions: on the relation created names, under the same policy name. It
// matches by name rather than by key, since a comparison qualifies a coverage
// record with the connection's database and the read's object names none.
func rowPolicyDefinition(definitions []schemaext.Object, created []droppedviews.Removal, subject objectidentity.ID, semantics identifier.Semantics) (*chschema.ObservedRowPolicy, bool) {
	for _, object := range definitions {
		policy, ok := object.Value.(*chschema.ObservedRowPolicy)
		if !ok || object.Ref.Kind != subject.Kind || !droppedviews.Below(created, object.Ref, semantics) ||
			object.Ref.Name.Normalized != subject.Name.Normalized {
			continue
		}
		return policy, true
	}
	return nil, false
}

// appendMaterializedViewReplacementDrop writes the drop half of a replacement
// only where the create half will be a real statement. A target whose
// capability set declines materialized views renders both halves as
// diagnostics, and naming the same object twice would say the plan both drops
// and creates it.
func appendMaterializedViewReplacementDrop(
	result []ast.Node,
	name string,
	caps capability.Capabilities,
) []ast.Node {
	if !caps.Has(capability.MaterializedViews) {
		return result
	}
	return append(result, ast.NewDropMaterializedView(name).SetIfExists())
}

// clickHouseRewrittenView is the CREATE OR REPLACE VIEW of a changed plain view.
//
// The view a modification leaves behind travels WITH it, in the direction being
// planned (stokaro/ptah#2315). Looked up by name instead, a rollback renders
// from whichever schema it was handed rather than from the change.
//
// A target whose capability set declines views renders identity only, and
// identity is the diff's own name -- so it needs no declaration, which is what
// TestGenerateMigrationAST_DisabledViewsNeedNoDesiredDeclaration pins. Where a
// statement WOULD be written, a change without a declaration is refused rather
// than skipped, so the plan does not leave out a change it was given.
func clickHouseRewrittenView(view difftypes.ViewDiff, caps capability.Capabilities) (deporder.ViewLike, *ast.CreateViewNode, error) {
	declared := view.Desired
	if declared.Name == "" {
		if caps.Has(capability.Views) {
			return deporder.ViewLike{}, nil, fmt.Errorf(
				"%w: ClickHouse view %q named by diff carries no declaration",
				ptaherr.ErrInvalidSchemaDiff,
				view.ViewName,
			)
		}
		declared.Name = view.ViewName
	}
	object, node := clickHouseViewChangeFor(declared, caps)
	node.SetReplace()
	return object, node, nil
}

// clickHouseViewChangeFor is clickHouseViewChange for a change that carries the
// view, which is every addition (stokaro/ptah#2315).
//
// It returns no error because there is nothing left to fail on: the missing
// declaration the name-taking form reports is a lookup that no longer happens.
func clickHouseViewChangeFor(
	view schemamodel.View,
	caps capability.Capabilities,
) (deporder.ViewLike, *ast.CreateViewNode) {
	if !caps.Has(capability.Views) {
		return deporder.ViewLike{Name: view.Name}, ast.NewCreateView(view.Name)
	}
	node := modelast.FromView(view)
	return deporder.ViewLike{Name: node.Name, Body: node.Body}, node
}

// clickHouseMaterializedViewChange is clickHouseViewChange for the materialized
// kind; the Materialized flag is what keeps the two apart in the shared
// dependency order and in the node map.
func clickHouseMaterializedViewChange(
	change difftypes.MaterializedViewDiff,
	caps capability.Capabilities,
) (deporder.ViewLike, *ast.CreateMaterializedViewNode, error) {
	name := change.ViewName
	// The capability check comes first, and it stays first: a target that has
	// no materialized views renders a placeholder from the name alone, so it
	// must not be refused for carrying no declaration it would never read.
	if !caps.Has(capability.MaterializedViews) {
		return deporder.ViewLike{Name: name, Materialized: true},
			ast.NewCreateMaterializedView(name),
			nil
	}
	if change.Desired.Name == "" {
		return deporder.ViewLike{}, nil, fmt.Errorf(
			"%w: ClickHouse materialized view %q named by diff carries no declaration to recreate it from",
			ptaherr.ErrInvalidSchemaDiff,
			name,
		)
	}
	object, node := clickHouseMaterializedViewChangeFor(change.Desired, caps)
	return object, node, nil
}

// clickHouseMaterializedViewChangeFor is clickHouseMaterializedViewChange for a
// change that carries the view, which is every addition (stokaro/ptah#2315).
//
// It returns no error for the reason [clickHouseViewChangeFor] returns none:
// the missing declaration the name-taking form reports is a lookup that no
// longer happens.
func clickHouseMaterializedViewChangeFor(
	view schemamodel.MaterializedView,
	caps capability.Capabilities,
) (deporder.ViewLike, *ast.CreateMaterializedViewNode) {
	if !caps.Has(capability.MaterializedViews) {
		return deporder.ViewLike{Name: view.Name, Materialized: true},
			ast.NewCreateMaterializedView(view.Name)
	}
	node := modelast.FromMaterializedView(view)
	return deporder.ViewLike{Name: node.Name, Body: node.Body, Materialized: true}, node
}

func reportTriggers(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, trigger := range diff.TriggersAdded {
		result = append(result, ast.NewCreateTrigger(trigger.TriggerName, trigger.TableName))
	}
	for _, trigger := range diff.TriggersModified {
		result = append(result, ast.NewCreateTrigger(trigger.TriggerName, trigger.TableName))
	}
	for _, trigger := range diff.TriggersRemoved {
		result = append(result, ast.NewDropTrigger(trigger.TriggerName, trigger.TableName))
	}
	return result
}
