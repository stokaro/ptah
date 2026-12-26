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
	"ptah.run/core/ptaherr"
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

// returnedView is what a rollback writes after the CREATE of object, a view or
// a materialized view the forward change removed, whose owner is owner: what
// the read reported on it. The reversed diff adds the object and the grants on
// it, and carries the indexes and triggers that went with it only in the
// schema it goes back to. An object the read did not report is new, and nothing
// is written for it.
func returnedView(diff *difftypes.SchemaDiff, object deporder.ViewLike, owner string, semantics identifier.Semantics) []ast.Node {
	kind := objectowner.View
	if object.Materialized {
		kind = objectowner.MaterializedView
	}
	if heldOwner(diff, kind, object.Name, semantics) == "" {
		return nil
	}
	nodes := rebuiltIndexes(diff, object, semantics)
	nodes = append(nodes, rebuiltTriggers(diff, object, semantics)...)
	nodes = append(nodes, heldOnView(diff, object, semantics)...)
	return append(nodes, heldRelationPrivileges(diff, object, owner, nil, semantics)...)
}

// heldOnView is the statements that put back, after the CREATE of object, what
// the read reported on it beside its owner and privileges: column defaults and
// comments, and the indexes, triggers, rules and statistics the declaration
// does not write and the plan does not add, change or remove.
func heldOnView(diff *difftypes.SchemaDiff, object deporder.ViewLike, semantics identifier.Semantics) []ast.Node {
	at := slices.IndexFunc(diff.CurrentViewParts, func(parts catalog.ViewParts) bool {
		return parts.Materialized == object.Materialized && sameObject(parts.QualifiedName(), object.Name, semantics)
	})
	if at < 0 {
		return nil
	}
	held := diff.CurrentViewParts[at]
	nodes := heldViewColumns(diff, object, held.Columns, semantics)
	present := createdViewColumns(diff, object, semantics)
	for _, part := range held.Attached {
		if part.Statement == "" || attachmentPlanned(diff, object.Name, part, semantics) || missingColumn(part, present) != "" {
			continue
		}
		nodes = append(nodes, ast.NewRawSQL(strings.TrimRight(strings.TrimSpace(part.Statement), ";")+";"))
		if part.Comment != "" {
			nodes = append(nodes, ast.NewRawSQL(fmt.Sprintf("COMMENT ON %s %s IS %s;",
				part.Kind, attachmentTarget(object.Name, part), quotePostgresLiteral(part.Comment))))
		}
	}
	return nodes
}

// missingColumn is the first column part is on that the created view does not
// have, empty where it has them all or the definition does not say.
//
// Extended statistics on such a column are left out, as the server drops the
// ones on a table's column with the column. An index is refused before the
// plan is written; see [refuseIndexesWithoutColumns].
func missingColumn(part catalog.ViewAttachment, present func(string) columnState) string {
	at := slices.IndexFunc(part.Columns, func(column string) bool { return present(column) == columnAbsent })
	if at < 0 {
		return ""
	}
	return part.Columns[at]
}

// refuseIndexesWithoutColumns refuses a rebuild of a materialized view that
// would leave out an index the plan does not remove, because the new
// definition has no column the index is on. The schema does not declare the
// index, so a selector or the skip policy keeps it, and the plan would delete
// it without a word.
func refuseIndexesWithoutColumns(diff *difftypes.SchemaDiff, rebuild viewRebuild, semantics identifier.Semantics) error {
	for _, object := range rebuild.recreate {
		if !object.Materialized {
			continue
		}
		present := createdViewColumns(diff, object, semantics)
		for _, held := range diff.CurrentViewParts {
			if !held.Materialized || !sameObject(held.QualifiedName(), object.Name, semantics) {
				continue
			}
			for _, part := range held.Attached {
				column := missingColumn(part, present)
				if part.Kind != catalog.ViewIndex || column == "" || attachmentPlanned(diff, object.Name, part, semantics) {
					continue
				}
				return fmt.Errorf("%w: the plan drops materialized view %s and creates it again without column %s, "+
					"and index %s, which the plan is to keep, is on that column. Keep the column, or drop the index first",
					ptaherr.ErrUnsupportedFeature, object.Name, column, part.Name)
			}
		}
	}
	return nil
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
			return strings.EqualFold(name, part.Name) && sameObject(table, view, semantics)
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
// is, because a statement that names a missing column would stop the plan.
func heldViewColumns(diff *difftypes.SchemaDiff, object deporder.ViewLike, held []catalog.ViewColumn, semantics identifier.Semantics) []ast.Node {
	if len(held) == 0 {
		return nil
	}
	present := createdViewColumns(diff, object, semantics)
	kind := "VIEW"
	if object.Materialized {
		kind = "MATERIALIZED VIEW"
	}
	view := quotePostgresIdentifierPath(object.Name)
	var nodes []ast.Node
	for _, column := range held {
		state := present(column.Name)
		if state == columnAbsent {
			continue
		}
		var statements []string
		if column.Default != "" {
			statements = append(statements, fmt.Sprintf("ALTER %s %s ALTER COLUMN %s SET DEFAULT %s;",
				kind, view, quotePostgresIdentifier(column.Name), column.Default))
		}
		if column.Comment != "" {
			statements = append(statements, fmt.Sprintf("COMMENT ON COLUMN %s.%s IS %s;",
				view, quotePostgresIdentifier(column.Name), quotePostgresLiteral(column.Comment)))
		}
		if state == columnUnknown {
			nodes = append(nodes, ast.NewRawSQL(whereColumnExists(view, column.Name, statements)))
			continue
		}
		for _, statement := range statements {
			nodes = append(nodes, ast.NewRawSQL(statement))
		}
	}
	return nodes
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
func heldRelationPrivileges(diff *difftypes.SchemaDiff, object deporder.ViewLike, owner string, revokedAhead []difftypes.GrantRef, semantics identifier.Semantics) []ast.Node {
	onObject := func(grant difftypes.GrantRef) bool {
		return grant.ObjectType == "TABLE" && sameObject(grant.ObjectName, object.Name, semantics)
	}
	var nodes []ast.Node
	for _, revoke := range surplusPrivileges(diff, grantTarget{objectType: "TABLE", name: object.Name},
		cmp.Or(owner, diff.ConnectedRole), revokedAhead, onObject, semantics) {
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
		switch state {
		case columnPresent:
			nodes = append(nodes, grantNode(grant))
		case columnUnknown:
			nodes = append(nodes, ast.NewRawSQL(whereColumnExists(quotePostgresIdentifierPath(object.Name), grant.Column,
				[]string{columnGrantText(object.Name, grant)})))
		}
	}
	return nodes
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
// onObject reports a grant on the object.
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
		if given.Withheld || given.Role == owner {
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

// createdRoutine is the CREATE of a routine followed by the statements that
// give it back to the role that owned the routine it takes the place of, held
// being the argument list the database identifies that one by. It is the
// CREATE alone where the read reported no such routine, as for one the plan
// adds, or where the role that owned it is the one that runs the plan.
//
// The owner is restored rather than decided, as a view's is; see
// [keepHeldOwner]. It decides whose rights the body of a SECURITY DEFINER
// routine runs with, so a routine that ran as a restricted role would
// otherwise run as the role that applies the plan, for everyone who may
// execute it.
func createdRoutine(diff *difftypes.SchemaDiff, node *ast.CreateFunctionNode, held string, semantics identifier.Semantics) []ast.Node {
	nodes := []ast.Node{node}
	if owner := heldRoutineOwner(diff, node.Kind, node.Name, held, semantics); owner != "" && owner != diff.ConnectedRole {
		restored := ast.NewAlterOwner(routineObjectType(node.Kind), node.Name, owner)
		restored.Arguments, restored.Restored = routineargs.Signature(node.Parameters), true
		nodes = append(nodes, restored)
	}
	return nodes
}

// addedRoutine is the statements that create fn, a routine the plan adds. One
// the read reported is a routine the forward change removed and this plan, a
// rollback, creates again: it goes back to its owner, and holds no privilege
// default privileges gave it that it did not have. The grants on it are in the
// reversed diff.
func (p *Planner) addedRoutine(diff *difftypes.SchemaDiff, fn schemamodel.Function, semantics identifier.Semantics) []ast.Node {
	nodes := createdRoutine(diff, modelast.FromFunctionFor(fn, p.targetDialect()), fn.Parameters, semantics)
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
	return append(nodes, surplusRoutinePrivileges(diff, fn, arguments, owner, onRoutine, semantics)...)
}

// heldRoutineOwner is the owner the read reported for the overload of the
// routine named name that arguments identifies, empty where it reported none.
func heldRoutineOwner(diff *difftypes.SchemaDiff, kind, name, arguments string, semantics identifier.Semantics) string {
	for _, owner := range diff.CurrentOwners {
		if (owner.Kind == descriptor.OwnerKindFunction || owner.Kind == descriptor.OwnerKindProcedure) &&
			owner.Kind == routineObjectType(kind) && sameObject(owner.Name, name, semantics) &&
			routineargs.InputTypes(owner.Arguments) == routineargs.InputTypes(arguments) {
			return owner.Owner
		}
	}
	return ""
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
