package postgres

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/deporder"
	"ptah.run/internal/modelast"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/routineargs"
)

// This file is the one place that says what a plan puts back on an object it
// drops and creates again. A DROP takes the owner, the privileges and
// everything that exists on the object, and the CREATE brings back only what
// the declaration states. What the database held comes from the read, whole:
// an index or a grant a selector leaves out of the comparison is dropped with
// the object like any other.
//
// Each part is written here unless the plan already accounts for it: the
// declaration writes it, or a step of its own adds, changes or removes it. So
// a part is lost only where the plan names its removal.
//
// The rollback of a removed object goes through the same functions. The read
// reported the object, so the rollback creates it as the database held it. An
// object the plan adds for the first time has nothing in the read, and
// nothing is written for it.

// recreation is the statements that create one object again and put back what
// the database held on it.
type recreation struct {
	// now is written in the object's place in the creation order. It ends with
	// the change of owner, so an object created next that reads this one, such
	// as a materialized view that is filled from it, reads what the owner may
	// read and not what the role that applies the plan may.
	now []ast.Node
	// last is written after every object the step creates: the rules and the
	// column defaults that name one of them.
	last []ast.Node
}

// recreatedView is the statements that create object, a view or a materialized
// view, again with node and complete it. later is what the step creates after
// object, and revokedAhead is what [heldRelationPrivileges] says of it.
//
// Each statement on the object needs the rights of its owner, which the role
// that applies the plan can be allowed to give away and not to use. So the
// change of owner follows every statement that can run before it, and
// PostgreSQL moves the privileges the role granted to the new owner with it. A
// statement that has to run after it runs as the owner; see [asOwner].
func recreatedView(diff *difftypes.SchemaDiff, object deporder.ViewLike, node ast.Node, later []deporder.ViewLike,
	revokedAhead []difftypes.GrantRef, semantics identifier.Semantics,
) recreation {
	restored := takeHeldOwner(diff, object, node, semantics)
	owner := diff.ConnectedRole
	if restored != nil {
		owner = restored.Owner
	}
	now := append([]ast.Node{node}, rebuiltIndexes(diff, object, semantics)...)
	now = append(now, rebuiltTriggers(diff, object, semantics)...)
	attached, last := heldOnView(diff, object, later, semantics)
	now = append(now, attached...)
	privileges, own := heldRelationPrivileges(diff, object, owner, revokedAhead, semantics)
	now = append(now, privileges...)
	if restored != nil {
		now = append(now, restored)
	}
	return recreation{now: append(now, asOwner(diff, owner, own)...), last: asOwner(diff, owner, last)}
}

// returnedView is [recreatedView] for a view or a materialized view the plan
// adds. One the read reported is an object the forward change removed and this
// plan, a rollback, creates again. The reversed diff adds the object and the
// grants on it, and carries the indexes and triggers that went with it only in
// the schema it goes back to. An object the read did not report is new, and
// node alone creates it.
func returnedView(diff *difftypes.SchemaDiff, object deporder.ViewLike, node ast.Node, later []deporder.ViewLike, semantics identifier.Semantics) recreation {
	if heldOwner(diff, viewKind(object), object.Name, semantics) == "" {
		return recreation{now: []ast.Node{node}}
	}
	created := recreatedView(diff, object, node, later, nil, semantics)
	created.now = noteOwnersGivenBack(created.now)
	return created
}

// noteOwnersGivenBack is nodes, the statements that create an object again in a
// rollback, with a comment on each statement that gives the object back to its
// owner. The migration that removed the object needed no right on the owner,
// and the role that will run the rollback is not known when its file is
// written, so the file says what that role needs.
func noteOwnersGivenBack(nodes []ast.Node) []ast.Node {
	var noted []ast.Node
	for _, node := range nodes {
		if owner, ok := node.(*ast.AlterOwnerNode); ok && owner.Restored {
			kind := strings.ToLower(owner.Kind)
			noted = append(noted, ast.NewComment(fmt.Sprintf("The %s %s belonged to role %q. The role that runs this statement needs the right to SET ROLE to %q, "+
				"and %q needs CREATE on the schema", kind, owner.Name, owner.Owner, owner.Owner, owner.Owner)))
		}
		noted = append(noted, node)
	}
	return noted
}

func viewKind(object deporder.ViewLike) objectowner.Kind {
	if object.Materialized {
		return objectowner.MaterializedView
	}
	return objectowner.View
}

// takeHeldOwner takes the owner out of node, the CREATE of object, and answers
// with the statement that gives the object to it, nil where the role that runs
// the CREATE is to own the object.
//
// The CREATE gives a view to the role that runs it, so an object whose
// declaration names no owner goes back to the owner the read reported.
// Otherwise a rebuild would move an unmanaged view to whichever role applies
// the plan. That owner is restored rather than decided, and a declaration that
// names one keeps it.
func takeHeldOwner(diff *difftypes.SchemaDiff, object deporder.ViewLike, node ast.Node, semantics identifier.Semantics) *ast.AlterOwnerNode {
	kind := viewKind(object)
	owner := ""
	switch created := node.(type) {
	case *ast.CreateViewNode:
		owner, created.Owner = created.Owner, ""
	case *ast.CreateMaterializedViewNode:
		owner, created.Owner = created.Owner, ""
	}
	declared := owner != ""
	if !declared {
		owner = heldOwner(diff, kind, object.Name, semantics)
	}
	if owner == "" || !declared && owner == diff.ConnectedRole {
		return nil
	}
	restored := ast.NewAlterOwner(string(kind), object.Name, owner)
	restored.Restored = !declared
	return restored
}

// ownerLast is nodes, the statements on routines the connected role has just
// created, and then the statements that give each to its owner. A GRANT to the
// connected role follows the change of owner: while the role owns the object
// the privilege is part of what the owner holds, and it leaves with the
// ownership.
func ownerLast(diff *difftypes.SchemaDiff, nodes []ast.Node, restored []*ast.AlterOwnerNode, semantics identifier.Semantics) []ast.Node {
	for _, owner := range restored {
		own := func(node ast.Node) bool {
			grant, ok := node.(*ast.GrantPrivilegeNode)
			return ok && grant.Role == diff.ConnectedRole && changesObject(node, owner, semantics)
		}
		grants := slices.DeleteFunc(slices.Clone(nodes), func(node ast.Node) bool { return !own(node) })
		nodes = append(slices.DeleteFunc(nodes, own), owner)
		nodes = append(nodes, asOwner(diff, owner.Owner, grants)...)
	}
	return nodes
}

// setRole and resetRole are what [asOwner] writes around its statements.
const (
	setRole   = "SET ROLE "
	resetRole = "RESET ROLE;"
)

// asOwner is nodes, statements on an object the plan has given to owner, as
// the role that applies the plan can run them. A role that holds the rights of
// the owner, as a superuser does, runs them itself. One that is a member of the
// owner without its rights acts as the owner for them, with the same right to
// SET ROLE it needs to give the object away.
func asOwner(diff *difftypes.SchemaDiff, owner string, nodes []ast.Node) []ast.Node {
	if len(nodes) == 0 || !slices.Contains(diff.RolesNotInherited, owner) {
		return nodes
	}
	return slices.Concat([]ast.Node{ast.NewRawSQL(setRole + quotePostgresIdentifier(owner) + ";")}, nodes, []ast.Node{ast.NewRawSQL(resetRole)})
}

// laterStepsAsOwner is nodes, a whole plan, with each statement on an object
// the plan has given away before it as [asOwner] writes it. A step that adds a
// grant, an index or a trigger runs after the one that creates the object. The
// change of owner cannot wait for it: an object created in between can read
// this one. That object also needs the grants the step gives the applying role,
// so they come first; see [ownGrantsBehindOwner].
func laterStepsAsOwner(diff *difftypes.SchemaDiff, nodes []ast.Node, semantics identifier.Semantics) []ast.Node {
	if len(diff.RolesNotInherited) == 0 {
		return nodes
	}
	nodes = ownGrantsBehindOwner(diff, nodes, semantics)
	var given []*ast.AlterOwnerNode
	var result []ast.Node
	acting := false
	for _, node := range nodes {
		written := []ast.Node{node}
		switch n := node.(type) {
		case *ast.RawSQLNode:
			acting = strings.HasPrefix(n.SQL, setRole) || acting && n.SQL != resetRole
		case *ast.AlterOwnerNode:
			given = append(given, n)
		default:
			at := slices.IndexFunc(given, func(owner *ast.AlterOwnerNode) bool { return changesObject(node, owner, semantics) })
			if at >= 0 && !acting {
				written = asOwner(diff, given[at].Owner, written)
			}
		}
		result = append(result, written...)
	}
	return joinRoles(result)
}

// ownGrantsBehindOwner is nodes with each grant to the applying role on an
// object the plan has given away moved up to the change of owner, for an owner
// whose rights the role does not hold. Once the object belongs to such an
// owner, the grant is all the role has on it, and the next object the plan
// creates can read it: the rollback of a removed view and of a materialized
// view on it creates both, and grants the privileges the first one held in a
// step after them.
//
// A grant stays where a revoke of the role on the object stands between the
// two.
func ownGrantsBehindOwner(diff *difftypes.SchemaDiff, nodes []ast.Node, semantics identifier.Semantics) []ast.Node {
	for at := 0; at < len(nodes); at++ {
		owner, ok := nodes[at].(*ast.AlterOwnerNode)
		if !ok || !slices.Contains(diff.RolesNotInherited, owner.Owner) {
			continue
		}
		var behind, rest []ast.Node
		revoked := false
		for _, node := range nodes[at+1:] {
			revoke, isRevoke := node.(*ast.RevokePrivilegeNode)
			revoked = revoked || isRevoke && revoke.Role == diff.ConnectedRole && changesObject(node, owner, semantics)
			grant, isGrant := node.(*ast.GrantPrivilegeNode)
			if isGrant && !revoked && grant.Role == diff.ConnectedRole && changesObject(node, owner, semantics) {
				behind = append(behind, node)
				continue
			}
			rest = append(rest, node)
		}
		nodes = slices.Concat(nodes[:at+1], behind, rest)
	}
	return nodes
}

// joinRoles takes out each RESET ROLE with the SET ROLE after it, where the
// statements before and after act as one role.
func joinRoles(nodes []ast.Node) []ast.Node {
	text := func(node ast.Node) string {
		raw, _ := node.(*ast.RawSQLNode)
		if raw == nil {
			return ""
		}
		return raw.SQL
	}
	var result []ast.Node
	acting := ""
	for _, node := range nodes {
		if sql := text(node); strings.HasPrefix(sql, setRole) {
			if sql == acting && text(result[len(result)-1]) == resetRole {
				result = result[:len(result)-1]
				continue
			}
			acting = sql
		}
		result = append(result, node)
	}
	return result
}

// changesObject reports whether node grants or revokes a privilege on the
// object owner names, or adds an index or a trigger to it.
func changesObject(node ast.Node, owner *ast.AlterOwnerNode, semantics identifier.Semantics) bool {
	routine := owner.Kind == descriptor.OwnerKindFunction || owner.Kind == descriptor.OwnerKindProcedure
	privilege := func(objectType, name, arguments string) bool {
		return routineObjectTypes[strings.ToUpper(objectType)] == routine && (routine || strings.EqualFold(objectType, "TABLE")) &&
			sameObject(name, owner.Name, semantics) && routineargs.InputTypes(arguments) == routineargs.InputTypes(owner.Arguments)
	}
	switch n := node.(type) {
	case *ast.GrantPrivilegeNode:
		return privilege(n.ObjectType, n.ObjectName, n.Arguments)
	case *ast.RevokePrivilegeNode:
		return privilege(n.ObjectType, n.ObjectName, n.Arguments)
	case *ast.IndexNode:
		return !routine && sameObject(n.Table, owner.Name, semantics)
	case *ast.CreateTriggerNode:
		return !routine && sameObject(n.Table, owner.Name, semantics)
	}
	return false
}

// heldOnView is the statements that put back, after the CREATE of object, what
// the read reported on it beside its owner and privileges: column defaults and
// comments, and the indexes, triggers, rules and statistics the declaration
// does not write and the plan does not add, change or remove. A column default
// and a rule that name an object of later, which the plan creates after this
// one, are in last.
func heldOnView(diff *difftypes.SchemaDiff, object deporder.ViewLike, later []deporder.ViewLike, semantics identifier.Semantics) (now, last []ast.Node) {
	at := slices.IndexFunc(diff.CurrentViewParts, func(parts catalog.ViewParts) bool {
		return parts.Materialized == object.Materialized && sameObject(parts.QualifiedName(), object.Name, semantics)
	})
	if at < 0 {
		return nil, nil
	}
	held := diff.CurrentViewParts[at]
	now, last = heldViewColumns(diff, object, held.Columns, later, semantics)
	for _, part := range held.Attached {
		if part.Statement == "" || attachmentPlanned(diff, object.Name, part, semantics) {
			continue
		}
		nodes := []ast.Node{ast.NewRawSQL(strings.TrimRight(strings.TrimSpace(part.Statement), ";") + ";")}
		if part.Comment != "" {
			nodes = append(nodes, ast.NewRawSQL(fmt.Sprintf("COMMENT ON %s %s IS %s;",
				part.Kind, attachmentTarget(object.Name, part), quotePostgresLiteral(part.Comment))))
		}
		if part.Kind == catalog.ViewRule && readsOneOf(part.Reads, later, semantics) {
			last = append(last, nodes...)
			continue
		}
		now = append(now, nodes...)
	}
	return now, last
}

// missingColumn is the first column part names that the created view does not
// have, empty where it has them all or the definition does not say.
func missingColumn(part catalog.ViewAttachment, present func(string) columnState) string {
	at := slices.IndexFunc(part.Columns, func(column string) bool { return present(column) == columnAbsent })
	if at < 0 {
		return ""
	}
	return part.Columns[at]
}

// partsAheadOfDrops takes off the views of drops, which the plan drops in this
// order, each rule and column default that names an object dropped before its
// view. The order comes from the definitions of the objects, which say nothing
// of a part, and a rule and a default can close a circle no order gets out of:
// a rule on one view writes to another, whose default calls a routine that
// takes the rows of the first. The rebuild writes the parts again; see
// [recreatedView]. Each statement needs the rights of the view's owner, which
// dropping the view does not: the owner of the schema may; see [asOwner]. A
// rule is dropped only where it exists: a dev database the plan is rehearsed on
// holds what a schema describes, which a rule is no part of.
func partsAheadOfDrops(diff *difftypes.SchemaDiff, drops []deporder.ViewLike, semantics identifier.Semantics) []ast.Node {
	var nodes []ast.Node
	for at, object := range drops {
		gone := func(reads []catalog.ViewPartRead) bool { return readsOneOf(reads, drops[:at], semantics) }
		for _, held := range diff.CurrentViewParts {
			if object.Routine || held.Materialized != object.Materialized || !sameObject(held.QualifiedName(), object.Name, semantics) {
				continue
			}
			view := quotePostgresIdentifierPath(object.Name)
			var ahead []ast.Node
			for _, part := range held.Attached {
				if part.Kind == catalog.ViewRule && gone(part.Reads) {
					ahead = append(ahead, ast.NewRawSQL(fmt.Sprintf("DROP RULE IF EXISTS %s ON %s;", quotePostgresIdentifier(part.Name), view)))
				}
			}
			for _, column := range held.Columns {
				if column.Default != "" && gone(column.DefaultReads) {
					ahead = append(ahead, ast.NewRawSQL(fmt.Sprintf("ALTER VIEW %s ALTER COLUMN %s DROP DEFAULT;", view, quotePostgresIdentifier(column.Name))))
				}
			}
			nodes = append(nodes, asOwner(diff, heldOwner(diff, viewKind(object), object.Name, semantics), ahead)...)
		}
	}
	return nodes
}

// readsOneOf reports whether reads, what a part of a view names, has one of
// objects. A routine counts by its name alone, as an object that is a routine
// stands for each overload.
func readsOneOf(reads []catalog.ViewPartRead, objects []deporder.ViewLike, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(reads, func(read catalog.ViewPartRead) bool {
		return slices.ContainsFunc(objects, func(object deporder.ViewLike) bool {
			return object.Routine == read.Routine && (sameObject(object.Name, read.QualifiedName(), semantics) ||
				read.Routine && bareName(object.Name) == bareName(read.QualifiedName()))
		})
	})
}

// attachmentPlanned reports whether the plan accounts for part of the view
// named view: the declaration holds it, so the rebuild writes it from there, or
// a step adds, changes or removes it.
func attachmentPlanned(diff *difftypes.SchemaDiff, view string, part catalog.ViewAttachment, semantics identifier.Semantics) bool {
	switch part.Kind {
	case catalog.ViewIndex:
		planned := func(changes difftypes.IndexChanges) bool {
			return slices.ContainsFunc(changes, func(change difftypes.IndexChange) bool {
				return semantics.IndexIdentityKey(change.Index.Name) == semantics.IndexIdentityKey(part.Name) && sameObject(change.TableName, view, semantics)
			})
		}
		return planned(diff.DeclaredIndexes) || planned(diff.IndexesAdded) ||
			slices.ContainsFunc(diff.IndexRemovals(), func(removed difftypes.IndexRef) bool {
				return semantics.IndexIdentityKey(removed.Name) == semantics.IndexIdentityKey(part.Name) && sameObject(removed.TableName, view, semantics)
			})
	case catalog.ViewTrigger:
		same := func(name, table string) bool {
			return semantics.TableIdentityKey(name) == semantics.TableIdentityKey(part.Name) && sameObject(table, view, semantics)
		}
		named := func(ref difftypes.TriggerRef) bool { return same(ref.TriggerName, ref.TableName) }
		return slices.ContainsFunc(diff.DeclaredTriggers, func(trigger schemamodel.Trigger) bool { return same(trigger.Name, trigger.Table) }) ||
			slices.ContainsFunc(diff.TriggersAdded, named) || slices.ContainsFunc(diff.TriggersRemoved, named) ||
			slices.ContainsFunc(diff.TriggersModified, func(change difftypes.TriggerDiff) bool { return same(change.TriggerName, change.TableName) })
	default:
		return false
	}
}

// attachmentTarget is what COMMENT ON names part of the view named view by. An
// index and extended statistics have a schema of their own, and a trigger and
// a rule are named on their relation.
func attachmentTarget(view string, part catalog.ViewAttachment) string {
	switch part.Kind {
	case catalog.ViewIndex, catalog.ViewStatistics:
		return quotePostgresIdentifierPath(catalog.QualifyTableName(part.Schema, part.Name))
	default:
		return quotePostgresIdentifier(part.Name) + " ON " + quotePostgresIdentifierPath(view)
	}
}

// heldViewColumns is the statements that give the columns of the created
// object the defaults and comments the read reported. A column the new
// definition does not have is left out: it is gone, not lost. Where the
// plan cannot tell whether the column is there, the statements run only if it
// is, because a statement that names a missing column would stop the plan. The
// defaults that name an object of later are in last; see [heldOnView].
func heldViewColumns(diff *difftypes.SchemaDiff, object deporder.ViewLike, held []catalog.ViewColumn, later []deporder.ViewLike, semantics identifier.Semantics) (now, last []ast.Node) {
	if len(held) == 0 {
		return nil, nil
	}
	present := createdViewColumns(diff, object, semantics)
	kind := "VIEW"
	if object.Materialized {
		kind = "MATERIALIZED VIEW"
	}
	view := quotePostgresIdentifierPath(object.Name)
	written := func(column, statement string) ast.Node {
		if present(column) == columnUnknown {
			statement = whereColumnExists(view, column, []string{statement})
		}
		return ast.NewRawSQL(statement)
	}
	for _, column := range held {
		if present(column.Name) == columnAbsent {
			continue
		}
		if column.Comment != "" {
			now = append(now, written(column.Name, fmt.Sprintf("COMMENT ON COLUMN %s.%s IS %s;",
				view, quotePostgresIdentifier(column.Name), quotePostgresLiteral(column.Comment))))
		}
		if column.Default == "" {
			continue
		}
		into := &now
		if readsOneOf(column.DefaultReads, later, semantics) {
			into = &last
		}
		*into = append(*into, written(column.Name, fmt.Sprintf("ALTER %s %s ALTER COLUMN %s SET DEFAULT %s;",
			kind, view, quotePostgresIdentifier(column.Name), column.Default)))
	}
	return now, last
}

// columnState says whether a view the plan creates has a column.
type columnState uint8

const (
	columnUnknown columnState = iota
	columnPresent
	columnAbsent
)

// createdViewColumns answers for each column name whether object, as the plan
// creates it, has the column. A definition whose select list names its columns
// answers for itself. Any other definition the plan does not change has the
// columns it had, except a star, which takes the columns the relations it
// reads have by then; see [starMayLose].
func createdViewColumns(diff *difftypes.SchemaDiff, object deporder.ViewLike, semantics identifier.Semantics) func(string) columnState {
	if items, _, ok := viewProjection(object.Body); ok {
		return func(name string) columnState {
			if slices.ContainsFunc(items, func(item viewSelectItem) bool { return item.column == name }) {
				return columnPresent
			}
			return columnAbsent
		}
	}
	changes := viewDefinitionChanges(diff, object, semantics)
	star := strings.Contains(stripSQLComments(object.Body), "*")
	return func(name string) columnState {
		if changes || star && starMayLose(diff, name) {
			return columnUnknown
		}
		return columnPresent
	}
}

// starMayLose reports whether the plan can take the column name from a view
// that selects a star: a table loses a column of that name, or some view gets
// another definition. The star can reach either through other views, so which
// table or view it is does not matter.
func starMayLose(diff *difftypes.SchemaDiff, name string) bool {
	return slices.ContainsFunc(diff.TablesModified, func(table difftypes.TableDiff) bool {
		return slices.Contains(table.ColumnsRemoved.Names(), name)
	}) || slices.ContainsFunc(diff.ViewsModified, func(change difftypes.ViewDiff) bool {
		return !change.KeepsDefinition()
	}) || slices.ContainsFunc(diff.MaterializedViewsModified, func(change difftypes.MaterializedViewDiff) bool {
		return change.Replaces()
	})
}

// viewDefinitionChanges reports whether the plan gives object another
// definition than the read reported.
func viewDefinitionChanges(diff *difftypes.SchemaDiff, object deporder.ViewLike, semantics identifier.Semantics) bool {
	if object.Materialized {
		return slices.ContainsFunc(diff.MaterializedViewsModified, func(change difftypes.MaterializedViewDiff) bool {
			return change.Replaces() && sameObject(change.Desired.Name, object.Name, semantics)
		})
	}
	return slices.ContainsFunc(diff.ViewsModified, func(change difftypes.ViewDiff) bool {
		return !change.KeepsDefinition() && sameObject(change.Desired.Name, object.Name, semantics)
	})
}

// whereColumnExists is a statement that runs statements only where the
// relation written as relation has column.
func whereColumnExists(relation, column string, statements []string) string {
	body := "BEGIN\n" +
		"  IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = " + quotePostgresLiteral(relation) + "::regclass\n" +
		"      AND attname = " + quotePostgresLiteral(column) + " AND attnum > 0 AND NOT attisdropped) THEN\n" +
		"    " + strings.Join(statements, "\n    ") + "\n" +
		"  END IF;\n" +
		"END"
	tag := "$ptah$"
	for strings.Contains(body, tag) {
		tag = "$" + strings.Trim(tag, "$") + "_$"
	}
	return "DO " + tag + "\n" + body + "\n" + tag + ";"
}

// heldRelationPrivileges is the statements that give the created object, whose
// owner is owner, exactly the privileges the read reported on it: what default
// privileges added and the object did not hold is revoked, and what it held is
// granted again, column privileges included.
//
// What the plan revokes or grants itself is left to its grant steps, which run
// after this one. revokedAhead is the privileges whose revoking step has run
// already, before the object exists: in a late rebuild, the ones the plan
// removes. One of them that default privileges bring back is revoked here.
//
// The privileges are what the database held, not what the declaration grants: a
// comparison leaves alone a privilege of a role the schema does not manage,
// and the drop would take it all the same.
//
// The privileges of the connected role are in own, for the caller to write
// behind the change of owner: while the role owns the object they are part of
// what the owner holds, and they leave with the ownership.
func heldRelationPrivileges(diff *difftypes.SchemaDiff, object deporder.ViewLike, owner string, revokedAhead []difftypes.GrantRef,
	semantics identifier.Semantics,
) (nodes, own []ast.Node) {
	onObject := func(grant difftypes.GrantRef) bool {
		return grant.ObjectType == "TABLE" && sameObject(grant.ObjectName, object.Name, semantics)
	}
	for _, revoke := range surplusPrivileges(diff, grantTarget{objectType: "TABLE", name: object.Name},
		owner, revokedAhead, onObject, semantics) {
		nodes = append(nodes, revoke)
	}
	present := createdViewColumns(diff, object, semantics)
	for _, grant := range diff.CurrentGrants {
		if !onObject(grant) || grantPlanned(diff, grant, semantics) {
			continue
		}
		state := columnPresent
		if grant.Column != "" {
			state = present(grant.Column)
		}
		into := &nodes
		if grant.Role == diff.ConnectedRole {
			into = &own
		}
		switch state {
		case columnPresent:
			*into = append(*into, grantNode(grant))
		case columnUnknown:
			*into = append(*into, ast.NewRawSQL(whereColumnExists(quotePostgresIdentifierPath(object.Name), grant.Column,
				[]string{columnGrantText(object.Name, grant)})))
		}
	}
	return nodes, own
}

// columnGrantText is the GRANT of a column privilege as text, for a statement
// that runs it on a condition. relation is the name of the relation.
func columnGrantText(relation string, grant difftypes.GrantRef) string {
	role, option := grant.Role, ""
	if role != "PUBLIC" {
		role = quotePostgresIdentifier(role)
	}
	if grant.WithOption {
		option = " WITH GRANT OPTION"
	}
	return fmt.Sprintf("GRANT %s (%s) ON TABLE %s TO %s%s;", grant.Privilege, quotePostgresIdentifier(grant.Column),
		quotePostgresIdentifierPath(relation), role, option)
}

// grantTarget is an object as a GRANT or a REVOKE names it.
type grantTarget struct {
	objectType, name, arguments string
}

// surplusPrivileges is the statements that take from created, an object the
// plan has just created for owner, each privilege the server's default
// privileges gave it and it did not hold, for every role but its owner.
// onObject reports a grant on the object. The connected role is left out too:
// it owns the object until the plan gives it away, and its privileges leave
// with the ownership.
//
// Default privileges are the usual way to grant every future table to a
// reporting role, with the access to a sensitive one revoked afterwards. The
// revoke went with the dropped object, so without this the role reads the
// object again.
func surplusPrivileges(
	diff *difftypes.SchemaDiff,
	created grantTarget,
	owner string,
	revokedAhead []difftypes.GrantRef,
	onObject func(difftypes.GrantRef) bool,
	semantics identifier.Semantics,
) []*ast.RevokePrivilegeNode {
	target := func(role string, privileges []string) *ast.RevokePrivilegeNode {
		return ast.NewRevokePrivilege(role, created.objectType, created.name, privileges).SetArguments(created.arguments)
	}
	var roles []string
	revoked, options := make(map[string][]string), make(map[string][]string)
	for _, given := range creationPrivileges(diff, created.objectType, created.name, semantics) {
		if given.Withheld || given.Role == owner || given.Role == diff.ConnectedRole {
			continue
		}
		held, withOption := privilegeKept(diff, given.Role, given.Privilege, revokedAhead, onObject)
		into := revoked
		switch {
		case !held:
		case given.WithOption && !withOption:
			into = options
		default:
			continue
		}
		if !slices.Contains(roles, given.Role) {
			roles = append(roles, given.Role)
		}
		if !slices.Contains(into[given.Role], given.Privilege) {
			into[given.Role] = append(into[given.Role], given.Privilege)
		}
	}
	var nodes []*ast.RevokePrivilegeNode
	for _, role := range roles {
		if privileges := revoked[role]; len(privileges) > 0 {
			nodes = append(nodes, target(role, privileges))
		}
		if privileges := options[role]; len(privileges) > 0 {
			nodes = append(nodes, target(role, privileges).SetGrantOptionFor(true))
		}
	}
	return nodes
}

// privilegeKept reports whether role holds privilege on the whole object once
// the plan has run, and with the grant option: the plan grants it, or the read
// reported it. A held privilege the plan removes counts as held here, since the
// revoking step runs after the object is created, unless it is among
// revokedAhead.
func privilegeKept(
	diff *difftypes.SchemaDiff,
	role, privilege string,
	revokedAhead []difftypes.GrantRef,
	onObject func(difftypes.GrantRef) bool,
) (held, withOption bool) {
	same := func(grant difftypes.GrantRef) bool {
		return grant.Role == role && strings.EqualFold(grant.Privilege, privilege) && grant.Column == "" && onObject(grant)
	}
	added := slices.ContainsFunc(diff.GrantOptionsAdded, same)
	if at := slices.IndexFunc(diff.GrantsAdded, same); at >= 0 {
		return true, added || diff.GrantsAdded[at].WithOption
	}
	at := slices.IndexFunc(diff.CurrentGrants, same)
	if at < 0 || slices.ContainsFunc(revokedAhead, same) {
		return false, false
	}
	return true, added || diff.CurrentGrants[at].WithOption
}

// creationPrivileges is what default privileges change on an object of
// objectType, named name, that the connected role creates. The changes this
// plan makes to them count on both sides: whether one runs before the object is
// created depends on the plan, and taking back a privilege the object was not
// given changes nothing.
func creationPrivileges(diff *difftypes.SchemaDiff, objectType, name string, semantics identifier.Semantics) []catalog.CreationPrivilege {
	applies := func(privilege catalog.CreationPrivilege) bool {
		return privilege.ObjectType == objectType && (privilege.Schema == "" ||
			sameObject(catalog.QualifyTableName(privilege.Schema, unqualified(name)), name, semantics))
	}
	var privileges []catalog.CreationPrivilege
	for _, privilege := range slices.Concat(diff.CurrentCreationPrivileges, changedCreationPrivileges(diff)) {
		if applies(privilege) && !slices.Contains(privileges, privilege) {
			privileges = append(privileges, privilege)
		}
	}
	return privileges
}

// changedCreationPrivileges is the default privileges of the connected role
// this plan changes, as they are before and after each change.
func changedCreationPrivileges(diff *difftypes.SchemaDiff) []catalog.CreationPrivilege {
	var privileges []catalog.CreationPrivilege
	for _, record := range diff.FeatureChanges {
		change, ok := record.Value.(*pgdefaultprivilege.Change)
		if !ok || change == nil {
			continue
		}
		identity, err := pgdefaultprivilege.IdentityOf(record.Subject)
		if err != nil || identity.Grantor != diff.ConnectedRole {
			continue
		}
		objectType := strings.TrimSuffix(identity.ObjectType, "S")
		add := func(privilege string, withOption, withheld bool) {
			privileges = append(privileges, catalog.CreationPrivilege{Schema: identity.Schema, ObjectType: objectType,
				Role: identity.Grantee, Privilege: privilege, WithOption: withOption, Withheld: withheld})
		}
		for _, grant := range change.Granted {
			add(grant.Privilege, grant.WithOption, false)
		}
		for _, state := range []*pgdefaultprivilege.Observed{change.Before, change.Restore} {
			if state == nil {
				continue
			}
			for _, grant := range state.Privileges {
				add(grant.Privilege, grant.WithOption, false)
			}
			for _, privilege := range state.Revoked {
				add(privilege, false, true)
			}
		}
	}
	return privileges
}

// createdRoutine is the CREATE of a routine, and the statement that gives it
// back to the role that owned the routine it takes the place of, held being the
// argument list the database identifies that one by. There is no such statement
// where the read reported no such routine, as for one the plan adds, or where
// the role that owned it is the one that runs the plan. The caller writes it
// after the grants; see [ownerLast].
//
// The owner is restored rather than decided, as a view's is; see
// [takeHeldOwner]. It decides whose rights the body of a SECURITY DEFINER
// routine runs with, so a routine that ran as a restricted role would
// otherwise run as the role that applies the plan, for everyone who may
// execute it. Where the server would refuse the statement, an apply refuses the
// plan of such a routine before it runs.
//
// A routine that runs with the rights of its caller gives nobody other rights
// under another owner. So where the server would refuse the statement, the
// plan leaves it out and says so, rather than stop a schema owner from
// changing a column under a routine of somebody else.
func createdRoutine(diff *difftypes.SchemaDiff, node *ast.CreateFunctionNode, held string, semantics identifier.Semantics) ([]ast.Node, []*ast.AlterOwnerNode) {
	owner, found := heldRoutineOwnerRef(diff, node.Kind, node.Name, held, semantics)
	if !found || owner.Owner == diff.ConnectedRole {
		return []ast.Node{node}, nil
	}
	kind := routineObjectType(node.Kind)
	if owner.Withheld && !strings.EqualFold(node.Security, "DEFINER") {
		return []ast.Node{ast.NewComment(fmt.Sprintf("WARNING: %s %s belongs to role %q, and the role that runs this plan may not give it back: "+
			"it needs the right to SET ROLE to %q, and %q needs CREATE on the schema. The %s will belong to the role that runs this plan. "+
			"It runs with the rights of its caller, so nobody gains access",
			strings.ToLower(kind), node.Name, owner.Owner, owner.Owner, owner.Owner, strings.ToLower(kind))), node}, nil
	}
	restored := ast.NewAlterOwner(kind, node.Name, owner.Owner)
	restored.Arguments, restored.Restored = routineargs.Signature(node.Parameters), true
	return []ast.Node{node}, []*ast.AlterOwnerNode{restored}
}

// addedRoutine is the statements that create fn, a routine the plan adds. One
// the read reported is a routine the forward change removed and this plan, a
// rollback, creates again: it goes back to its owner, and holds no privilege
// default privileges gave it that it did not have. The grants on it are in the
// reversed diff.
func (p *Planner) addedRoutine(diff *difftypes.SchemaDiff, fn schemamodel.Function, semantics identifier.Semantics) []ast.Node {
	nodes, restored := createdRoutine(diff, modelast.FromFunctionFor(fn, p.targetDialect()), fn.Parameters, semantics)
	owner := heldRoutineOwner(diff, fn.Kind, fn.Name, fn.Parameters, semantics)
	if owner == "" {
		return nodes
	}
	arguments := routineargs.Signature(fn.Parameters)
	held := heldRoutine{RoutineChange: difftypes.RoutineChange{Function: fn, Signature: &arguments}, kept: true}
	onRoutine := func(grant difftypes.GrantRef) bool { return held.grantedBy(grant, semantics) }
	if public, _ := privilegeKept(diff, "PUBLIC", "EXECUTE", nil, onRoutine); public && publicExecuteWithheld(diff, fn.Name, semantics) {
		nodes = append(nodes, ast.NewGrantPrivilege("PUBLIC", routineObjectType(fn.Kind), fn.Name, []string{"EXECUTE"}).SetArguments(arguments))
	}
	nodes = append(nodes, surplusRoutinePrivileges(diff, fn, arguments, owner, onRoutine, semantics)...)
	return noteOwnersGivenBack(ownerLast(diff, nodes, restored, semantics))
}

// heldRoutineOwner is the owner the read reported for the overload of the
// routine named name that arguments identifies, empty where it reported none.
func heldRoutineOwner(diff *difftypes.SchemaDiff, kind, name, arguments string, semantics identifier.Semantics) string {
	owner, _ := heldRoutineOwnerRef(diff, kind, name, arguments, semantics)
	return owner.Owner
}

func heldRoutineOwnerRef(diff *difftypes.SchemaDiff, kind, name, arguments string, semantics identifier.Semantics) (difftypes.OwnerRef, bool) {
	for _, owner := range diff.CurrentOwners {
		if (owner.Kind == descriptor.OwnerKindFunction || owner.Kind == descriptor.OwnerKindProcedure) &&
			owner.Kind == routineObjectType(kind) && sameObject(owner.Name, name, semantics) &&
			routineargs.InputTypes(owner.Arguments) == routineargs.InputTypes(arguments) {
			return owner, true
		}
	}
	return difftypes.OwnerRef{}, false
}

// publicExecuteWithheld reports whether default privileges take from PUBLIC the
// EXECUTE a new routine otherwise gives it, so a routine PUBLIC could execute
// needs the grant written.
func publicExecuteWithheld(diff *difftypes.SchemaDiff, name string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(creationPrivileges(diff, "FUNCTION", name, semantics), func(given catalog.CreationPrivilege) bool {
		return given.Withheld && given.Role == "PUBLIC" && given.Privilege == "EXECUTE"
	})
}

// surplusRoutinePrivileges is [surplusPrivileges] for a routine the plan has
// just created. onRoutine reports a grant on the routine it takes the place of
// or on the new one. PUBLIC's EXECUTE is the caller's: a new routine has it
// without any default privilege.
func surplusRoutinePrivileges(
	diff *difftypes.SchemaDiff,
	routine schemamodel.Function,
	arguments, owner string,
	onRoutine func(difftypes.GrantRef) bool,
	semantics identifier.Semantics,
) []ast.Node {
	var nodes []ast.Node
	// ALTER DEFAULT PRIVILEGES names a procedure as a function, and the
	// statement names it as what it is.
	target := grantTarget{objectType: "FUNCTION", name: routine.Name, arguments: arguments}
	for _, revoke := range surplusPrivileges(diff, target, cmp.Or(owner, diff.ConnectedRole), nil, onRoutine, semantics) {
		if revoke.Role != "PUBLIC" {
			revoke.ObjectType = routineObjectType(routine.Kind)
			nodes = append(nodes, revoke)
		}
	}
	return nodes
}
