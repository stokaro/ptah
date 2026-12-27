package safety

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/lintext"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/lintscan"
)

// An owner operation's verdict belongs to the statements that operation
// rendered, and to no other. The planners build every owner operation as a
// node of its own ([ast.IsolatedExtension]), and planning refuses a plan in
// which one shares a node, so the statements a node renders are exactly the
// statements its operation rendered. A node that still carries an owner
// operation beside other work ([ast.MixedExtension]) cannot say which of its
// statements the operation wrote; each of them takes the node's verdict raised
// to the fail-closed one rather than a guess.

// mixedReason is the verdict a statement carries when the node that rendered
// it holds an owner operation beside other operations.
const mixedReason = "an owner operation shares its statement with other operations; manual review is required"

// failClosed is the verdict for a statement no owner verdict can be
// attributed to. It carries an unknown access effect when an owner operation
// among involved makes an access claim, and none otherwise.
func failClosed(reason string, involved ...ast.Node) StatementAssessment {
	verdict := StatementAssessment{Severity: Destructive, Reason: reason}
	if slices.ContainsFunc(involved, declaresAccess) {
		verdict.Access, verdict.AccessReason = schemaext.AccessUnknown, reason
	}
	return verdict
}

// mixedVerdict is the verdict of a node holding an owner operation beside
// other work: the node's own verdict raised to the fail-closed one. Raising
// keeps what the node established, so a widening stays a widening rather than
// becoming unknown.
func mixedVerdict(node ast.Node) StatementAssessment {
	verdict := assessNode(node)
	raiseAssessment(&verdict, failClosed(mixedReason, node))
	return verdict
}

// declaresAccess reports whether an owner operation in node makes an access
// claim, read from its type alone so a malformed payload still counts.
func declaresAccess(node ast.Node) bool {
	return slices.ContainsFunc(ast.OwnerOperations(node), func(payload ast.ExtensionPayload) bool {
		_, ok := payload.(schemaext.AccessEffectSource)
		return ok
	})
}

// OwnerVerdicts returns, for each statement of a plan, the verdict of the
// owner operation that rendered it, and a zero assessment for a statement no
// owner operation rendered.
//
// nodes are the planned nodes; statementNodes holds, position for position
// with the plan's statements, the index of the node whose fragment rendered
// each one, or -1 for a statement no node rendered (see
// [ptah.run/migration/planner.RenderedPlan.PlannedStatements]). Attribution is
// by that provenance alone: no statement text is read or compared.
//
// A statement rendered by a node that is one owner operation gets that node's
// verdict, which includes the operation's lifecycle and access effects. A
// statement rendered by a node holding an owner operation beside other work
// gets the node's verdict raised to Destructive, with an unknown access effect
// when the operation makes an access claim and none was established. An index
// outside nodes is refused with [renderer.ErrInvalidResult].
func OwnerVerdicts(nodes []ast.Node, statementNodes []int) ([]StatementAssessment, error) {
	for _, index := range statementNodes {
		if index < -1 || index >= len(nodes) {
			return nil, fmt.Errorf("%w: statement provenance %d is outside the %d planned nodes", renderer.ErrInvalidResult, index, len(nodes))
		}
	}
	verdicts := make([]StatementAssessment, len(statementNodes))
	nodeVerdicts := make(map[int]StatementAssessment)
	for i, node := range nodes {
		switch ast.PlacementOf(node) {
		case ast.IsolatedExtension:
			nodeVerdicts[i] = assessNode(node)
		case ast.MixedExtension:
			nodeVerdicts[i] = mixedVerdict(node)
		}
	}
	if len(nodeVerdicts) == 0 {
		return verdicts, nil
	}
	for i, index := range statementNodes {
		if verdict, owned := nodeVerdicts[index]; owned {
			verdicts[i] = verdict
		}
	}
	return verdicts, nil
}

// OwnerRestores returns, for each statement of a plan, whether a view or a
// materialized view node that gives the view back to the role that owned it
// before the plan dropped it rendered the statement
// ([ast.CreateViewNode.OwnerRestored]). The words of that node's ALTER ... OWNER
// TO read as any other change of owner, so only the provenance tells them
// apart; [RestoredOwnerReason] gives such a statement its reason.
//
// nodes and statementNodes are as [OwnerVerdicts] takes them, and provenance
// outside nodes is refused with [renderer.ErrInvalidResult].
func OwnerRestores(nodes []ast.Node, statementNodes []int) ([]bool, error) {
	restores := make([]bool, len(statementNodes))
	for i, index := range statementNodes {
		if index < -1 || index >= len(nodes) {
			return nil, fmt.Errorf("%w: statement provenance %d is outside the %d planned nodes", renderer.ErrInvalidResult, index, len(nodes))
		}
		restores[i] = index >= 0 && restoresOwner(nodes[index])
	}
	return restores, nil
}

// RestoredOwnerReason is the reason of a statement [OwnerRestores] reports,
// given the reason its words gave it: the reason of a change of owner becomes
// the reason of an owner given back, and any other reason, such as a CREATE
// VIEW's or a GRANT's, is returned as it is.
func RestoredOwnerReason(reason string) string {
	if reason == ownerReason {
		return restoreOwnerReason
	}
	return reason
}

// ColumnVerdicts returns, for each statement of a plan, what a column or key change
// establishes that the statement's words cannot say, and a zero assessment for any
// other statement.
//
// A statement's words do not name the type it replaces, so ALTER COLUMN ... TYPE
// timestamp(0) reads the same over a timestamp(6) as over a date. They do not say what
// a restated column gives up either: MySQL's MODIFY COLUMN c bigint reads the same
// whether c was NOT NULL, or held a default, or neither. The node knows. An assessment
// of planned statements by their text folds these in with [Fold] and loses nothing
// [AssessRenderedWithCapabilities] reports as destructive.
//
// A verdict is a column modification the classifier rates Destructive, a dropped
// default, the conversion to a type created again under the same name, or a change
// of the collation alone, which the words of a TYPE or MODIFY
// clause cannot tell from a collation the column keeps. A statement whose words write
// a COLLATE that the node keeps gets a Safe verdict saying so, which [Fold] puts in
// place of the reading of those words. A warning that only says a column changes
// stays out, since a statement reports that by being there. A DROP INDEX can
// remove a unique constraint. Only the planned key says which protection goes.
// A node that renders several statements gives its verdict only to one that changes the
// column's type or restates its definition, as [AssessRenderedWithCapabilities] does. A
// node holding an owner operation is left to [OwnerVerdicts].
//
// nodes are the planned nodes; statementNodes holds, position for position with
// statements, the index of the node that rendered each one, or -1 for a statement no
// node rendered. Provenance outside nodes, or lists of different lengths, are refused
// with [renderer.ErrInvalidResult].
func ColumnVerdicts(nodes []ast.Node, statementNodes []int, statements []string) ([]StatementAssessment, error) {
	if len(statementNodes) != len(statements) {
		return nil, fmt.Errorf("%w: %d statements have provenance for %d", renderer.ErrInvalidResult, len(statements), len(statementNodes))
	}
	rendered := make(map[int]int, len(nodes))
	for _, index := range statementNodes {
		if index < -1 || index >= len(nodes) {
			return nil, fmt.Errorf("%w: statement provenance %d is outside the %d planned nodes", renderer.ErrInvalidResult, index, len(nodes))
		}
		rendered[index]++
	}
	verdicts := make([]StatementAssessment, len(statements))
	for i, index := range statementNodes {
		if index == -1 {
			continue
		}
		if rendered[index] == 1 {
			if verdict, ok := removedKeyVerdict(nodes[index]); ok {
				verdicts[i] = verdict
				continue
			}
		}
		verdict, established := columnVerdict(nodes[index])
		switch {
		case established && (rendered[index] == 1 || isTypeChangeSQL(statements[i], "")):
			verdicts[i] = verdict
		case keepsCollation(nodes[index]) && restatesCollation(statements[i]):
			verdicts[i] = StatementAssessment{Severity: Safe, Reason: keptCollationReason}
		}
	}
	return verdicts, nil
}

// restatesCollation reports whether rendered SQL writes the collation of a
// column that exists.
func restatesCollation(sql string) bool {
	return slices.ContainsFunc(lintscan.Split(sql, lintscan.ForDialect("")), func(statement lintext.Statement) bool {
		return setsColumnCollation(statement.Words)
	})
}

// columnVerdict is what [ColumnVerdicts] takes from one node: the strongest of what its
// column modifications establish.
func columnVerdict(node ast.Node) (StatementAssessment, bool) {
	alter, altersTable := node.(*ast.AlterTableNode)
	if !altersTable || alter == nil || ast.PlacementOf(node) != ast.NoExtension {
		return StatementAssessment{}, false
	}
	var verdict StatementAssessment
	for _, operation := range alter.Operations {
		modify, modifies := operation.(*ast.ModifyColumnOperation)
		if !modifies {
			continue
		}
		severity, reason := classifyModifyColumn(modify)
		if severity == Destructive || reason == dropDefaultReason || reason == collationChangeReason || reason == typeCreatedAgainReason {
			raiseAssessment(&verdict, StatementAssessment{Severity: severity, Reason: reason})
		}
	}
	return verdict, verdict.Severity != ""
}

// removedKeyVerdict uses the same classification as the migration plan.
// Other drops, including a view replaced in this plan, need the surrounding
// statements to decide whether anything is lost.
func removedKeyVerdict(node ast.Node) (StatementAssessment, bool) {
	if ast.PlacementOf(node) != ast.NoExtension {
		return StatementAssessment{}, false
	}
	switch n := node.(type) {
	case *ast.DropIndexNode:
		if n != nil {
			return assessNode(node), true
		}
	case *ast.AlterTableNode:
		if n != nil {
			for _, op := range n.Operations {
				if _, drops := op.(*ast.DropConstraintOperation); drops {
					return assessNode(node), true
				}
			}
		}
	}
	return StatementAssessment{}, false
}
