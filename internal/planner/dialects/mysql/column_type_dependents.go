package mysql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/planner/keyrelease"
	"ptah.run/internal/sqlservercolumnchange"
	"ptah.run/internal/tableref"
)

// columnChangeChecks holds the CHECK constraints that a column type or
// collation change on SQL Server takes out of the way, around every column
// change of the plan.
//
//   - drops are emitted before the column changes, for every CHECK the
//     database holds that reads a column whose type or collation changes.
//   - readds are emitted after the column changes, for the CHECKs the diff
//     neither removes nor replaces: the constraint machinery adds a
//     replacement, and a removed CHECK has nothing to come back.
//   - dropped is the set of CHECKs dropped here, so the constraint machinery
//     does not drop them a second time.
//   - renamed maps each CHECK that comes back under another name to that
//     name, so the plan's later statements that name it find it.
//   - holders are the constraints the diff removes from another table that
//     hold a name a CHECK comes back under
//     ([sqlservercolumnchange.NameHolders]), and those that hold a name a
//     DEFAULT the column changes write takes
//     ([sqlservercolumnchange.DefaultNameHolders]), once each, but those dropped here and the
//     foreign keys [Planner.releaseForeignKeysOverNameHolders] finds dropped
//     already. The plan releases them with the keys it drops ahead of the
//     column changes.
type columnChangeChecks struct {
	drops     []ast.Node
	readds    []ast.Node
	dropped   map[difftypes.ConstraintIdentity]struct{}
	renamed   map[difftypes.ConstraintIdentity]string
	holders   []difftypes.ConstraintRemovalInfo
	semantics identifier.Semantics
}

// retarget points each validation and disable among nodes that names a CHECK
// that came back under another name at that name. The diff names a CHECK as
// the database holds it: one the server named and holds disabled, paired with
// an enabled declaration, is enabled after it comes back as t_n_check.
func (c columnChangeChecks) retarget(nodes []ast.Node) {
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			switch op := operation.(type) {
			case *ast.ValidateConstraintOperation:
				if renamed := c.nameOf(alter.Name, op.ConstraintName); renamed != op.ConstraintName {
					// The CHECK comes back under a name the plan wrote.
					op.ConstraintName, op.GeneratedName = renamed, false
				}
			case *ast.DisableConstraintOperation:
				op.ConstraintName = c.nameOf(alter.Name, op.ConstraintName)
			}
		}
	}
}

// nameOf answers the name the CHECK held as name on table comes back under.
func (c columnChangeChecks) nameOf(table, name string) string {
	if renamed, found := c.renamed[constraintscope.Identity(c.semantics, table, name)]; found {
		return renamed
	}
	return name
}

// planColumnChangeChecks plans the CHECK constraints a column type or
// collation change on SQL Server has to drop and add back. A change another
// dependent blocks is refused before planning starts, by
// [Planner.refuseColumnChangeDependents].
//
// ALTER COLUMN that changes the type or the collation of a column fails with
// Msg 5074 and Msg 4922 while a CHECK reads the column, enabled or disabled
// alike. Measured on SQL Server 2025: int to bigint or smallint, varchar to
// nvarchar, varchar(10) to varchar(max) and a change of collation fail. A
// longer or shorter length, precision or scale of the same type is accepted,
// but telling the two apart needs the type in the server's spelling on both
// sides, so every type change takes the drop, as [sqlServerColumnChange] does
// for a default. It costs a scan of the table where the CHECK comes back
// enforced.
//
// Each CHECK comes back in the state the database holds it in, before the
// plan validates or disables it, under the name
// [sqlservercolumnchange.ReleasedCheckName] gives it. A disabled one is added
// with WITH NOCHECK ADD and disabled again: checked, its ADD fails with error
// 547 on a row it refuses. The CHECKs are read from the table the plan
// changes: the read on a forward plan, and the state the forward plan leaves
// on a rollback, so a rollback puts back what the forward plan left and its
// own disables and validations restore the rest.
func (p *Planner) planColumnChangeChecks(diff *difftypes.SchemaDiff) columnChangeChecks {
	plan := columnChangeChecks{dropped: make(map[difftypes.ConstraintIdentity]struct{}), renamed: make(map[difftypes.ConstraintIdentity]string)}
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return plan
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	plan.semantics = semantics
	removed := make(map[difftypes.ConstraintIdentity]bool, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removed[info.Identity] = true
	}
	disables := p.capabilities().Has(capability.DisabledConstraints)
	for _, table := range diff.TablesModified {
		released := sqlservercolumnchange.ColumnsOf(table, semantics).Released
		if len(released) == 0 {
			continue
		}
		for _, held := range table.Current.Constraints {
			if !strings.EqualFold(held.Type, "CHECK") || held.CheckClause == nil ||
				!sqlservercolumnchange.Reads(*held.CheckClause, released, semantics) {
				continue
			}
			identity := constraintscope.Identity(semantics, table.TableName, held.Name)
			plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
				Name:            held.Name,
				TableName:       table.TableName,
				Type:            "CHECK",
				GeneratedName:   held.GeneratedName,
				CheckExpression: *held.CheckClause,
			}))
			plan.dropped[identity] = struct{}{}
			if removed[identity] {
				continue
			}
			// A CHECK without a name to come back under is refused up front.
			name, _ := sqlservercolumnchange.ReleasedCheckName(diff, table, held, semantics)
			readds, added := heldCheckAddition(table.TableName, held, name, disables)
			plan.readds = append(plan.readds, readds...)
			if added != "" && added != held.Name {
				plan.renamed[identity] = added
			}
		}
	}
	held := make(map[difftypes.ConstraintIdentity]struct{})
	for _, holder := range slices.Concat(
		sqlservercolumnchange.NameHolders(p.targetDialect(), diff, semantics),
		sqlservercolumnchange.DefaultNameHolders(p.targetDialect(), diff, semantics),
	) {
		identity := constraintscope.Identity(semantics, holder.TableName, holder.Name)
		_, dropped := plan.dropped[identity]
		_, listed := held[identity]
		if !dropped && !listed {
			held[identity] = struct{}{}
			plan.holders = append(plan.holders, holder)
		}
	}
	// A key another table renames in place frees the name here rather than
	// where keys are renamed, and the step that renames keys skips it.
	for _, rename := range sqlservercolumnchange.RenamedNameHolders(p.targetDialect(), diff, semantics) {
		plan.drops = append(plan.drops, &ast.AlterTableNode{
			Name:       rename.TableName,
			Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{From: rename.RenamedFrom, To: rename.Name}},
		})
		plan.dropped[constraintscope.Identity(semantics, rename.TableName, rename.RenamedFrom)] = struct{}{}
	}
	return plan
}

// refuseColumnChangeDependents refuses, on SQL Server, a column change that
// an index, a key, a computed column or a CHECK the server named over several
// columns stands in the way of; see [refuseTableColumnChangeDependents].
func (p *Planner) refuseColumnChangeDependents(diff *difftypes.SchemaDiff) error {
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return nil
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	ahead := keyrelease.PrimaryKeysUnderColumnChanges(diff, p.targetDialect()).
		With(p.uniqueKeysUnderColumnChanges(diff)).ConstraintSet()
	for _, table := range diff.TablesModified {
		if err := refuseTableColumnChangeDependents(diff, table, ahead, semantics); err != nil {
			return err
		}
	}
	return refuseReleasedCheckNamesHeldByDrops(diff, semantics)
}

// uniqueKeysUnderColumnChanges moves removed UNIQUE constraints ahead of the
// ALTER COLUMN they would block. The ordinary addition pass writes any
// replacement after the ALTER, once the new column definition is in place.
func (p *Planner) uniqueKeysUnderColumnChanges(diff *difftypes.SchemaDiff) keyrelease.Releases {
	if p.targetDialect() != platform.SQLServer {
		return keyrelease.Releases{}
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	blocked := make(map[string]map[string]bool)
	for _, table := range diff.TablesModified {
		blocked[semantics.QualifiedTableIdentityKey(table.TableName)] = sqlservercolumnchange.ColumnsOf(table, semantics).IndexBlocked
	}
	var released keyrelease.Releases
	for _, removal := range diff.ConstraintsRemoved {
		if !strings.EqualFold(removal.Type, "UNIQUE") {
			continue
		}
		columns := blocked[semantics.QualifiedTableIdentityKey(removal.TableName)]
		if _, blocks := firstBlocked(removal.Columns, columns, semantics); blocks {
			removal.Identity = constraintscope.Identity(semantics, removal.TableName, removal.Name)
			released.Constraints = append(released.Constraints, removal)
		}
	}
	return released
}

// refuseReleasedCheckNamesHeldByDrops refuses a plan whose column change adds
// a CHECK the server named back under a name that a table, a routine, a
// sequence or a DML trigger the plan drops holds ([sqlservercolumnchange.TakenName]).
// The CHECK comes back after the column changes, and the plan drops those
// objects later, so the ADD fails with error 2714: measured on SQL Server
// 2025 beside a table and a function t_n_check that the plan drops, and the
// rollback creates the table before it drops the CHECK (stokaro/ptah#7415).
// The plan is not reordered to drop first, for the reason
// [ptah.run/migration/planner] gives for a create and a drop of two kinds
// under one name: the drop takes every privilege on the object, and its
// rollback creates the object while the CHECK holds the name. A view is
// dropped ahead instead ([takenByReleasedCheck]). The remedy names the CHECK
// or splits the change.
func refuseReleasedCheckNamesHeldByDrops(diff *difftypes.SchemaDiff, semantics identifier.Semantics) error {
	for _, name := range sqlservercolumnchange.TakenNames(platform.SQLServer, diff, semantics) {
		kind, holder, held := droppedHolderOf(diff, name, semantics)
		if !held {
			continue
		}
		origin, remedy := "the name the declaration gives it", "give the CHECK another name"
		if name.Derived {
			origin, remedy = "the name Ptah derives for it, because the declaration names none", "declare a name for the CHECK"
		}
		return fmt.Errorf(
			"%w: the CHECK on table %q comes back after the change of its column under %q, %s, and %s %q holds "+
				"that name until the plan drops it after the column changes; SQL Server keeps both kinds in one "+
				"namespace in a schema and refuses the CHECK with error 2714, and the plan is not reordered to drop "+
				"first; %s, or make the change in two migrations, the first dropping %s %q and the second "+
				"changing the column",
			ptaherr.ErrInvalidSchemaDiff, name.Table, name.Name, origin, kind, holder, remedy, kind, holder,
		)
	}
	return nil
}

// droppedHolderOf answers the kind and the name of a table, a routine, a
// sequence or a DML trigger diff drops that holds the name of taken, and
// false where none does. A trigger is named in the schema of its table.
func droppedHolderOf(diff *difftypes.SchemaDiff, taken sqlservercolumnchange.TakenName, semantics identifier.Semantics) (kind, name string, found bool) {
	for _, table := range diff.TablesRemoved.Names() {
		if taken.HeldBy("", table, semantics) {
			return "table", table, true
		}
	}
	for _, routine := range slices.Concat(diff.FunctionsRemoved, diff.ProceduresRemoved) {
		if taken.HeldBy("", routine.Name, semantics) {
			return routineKind(routine), routine.Name, true
		}
	}
	for _, sequence := range diff.SequencesRemoved.Names() {
		if taken.HeldBy("", sequence, semantics) {
			return "sequence", sequence, true
		}
	}
	for _, trigger := range diff.TriggersRemoved {
		ref, _ := tableref.Parse(trigger.TableName)
		if taken.HeldBy(ref.Schema, trigger.TriggerName, semantics) {
			return "trigger", trigger.TriggerName, true
		}
	}
	return "", "", false
}

// routineKind is the noun of routine in a refusal: procedure or function.
func routineKind(routine difftypes.RoutineChange) string {
	if routine.IsProcedure() {
		return "procedure"
	}
	return "function"
}

// heldCheckAddition adds back on table the CHECK held, under name, in the
// state the database holds it in, and answers the name it is added under. An
// empty name adds it unnamed, so the server names it. One held disabled is
// added without checking the rows the table holds and disabled after it: by
// name, or for an unnamed one by its condition, since the server names it
// where the plan runs ([ast.DisableConstraintOperation.GeneratedName]).
func heldCheckAddition(table string, held catalog.Constraint, name string, disables bool) ([]ast.Node, string) {
	disabled := disables && held.Disabled
	nodes := []ast.Node{&ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.AddConstraintOperation{
		Constraint: &ast.ConstraintNode{Type: ast.CheckConstraint, Name: name, Expression: *held.CheckClause},
		Disabled:   disabled,
	}}}}
	if disabled {
		disable := &ast.DisableConstraintOperation{ConstraintName: name}
		if name == "" {
			disable.ConstraintName, disable.GeneratedName, disable.CheckExpression = held.Name, true, *held.CheckClause
		}
		nodes = append(nodes, &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{disable}})
	}
	return nodes, name
}

// refuseTableColumnChangeDependents refuses a column change of table that an
// object the plan does not move stands in the way of, as
// [sqlservercolumnchange.Columns] says each refuses it: an index, a primary
// key or a unique constraint, or a computed column. SQL Server answers the
// ALTER COLUMN with Msg 5074 and Msg 4922 while one stands, so the refusal
// comes before any statement runs rather than in the middle of the migration.
//
// A primary key in ahead, which the plan drops before the column changes
// ([keyrelease.PrimaryKeysUnderColumnChanges]), stands in the way of nothing.
// The rollback of a change that gives a nullable column a key has that shape:
// it drops the key, then makes the column nullable again.
//
// A CHECK the server named that the plan moves but has no name to add back
// under is refused too: added back unnamed, it takes a name the rollback
// cannot know ([sqlservercolumnchange.ReleasedCheckName]).
//
// So are the objects the read records only as reading the columns
// ([catalog.ColumnDependent]), as [refuseReadDependents] says.
func refuseTableColumnChangeDependents(
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	ahead map[difftypes.ConstraintIdentity]struct{},
	semantics identifier.Semantics,
) error {
	columns := sqlservercolumnchange.ColumnsOf(table, semantics)
	if len(columns.ComputedBlocked) == 0 {
		return nil
	}
	if err := refuseKeyDependents(table, columns, ahead, semantics); err != nil {
		return err
	}
	if err := refuseComputedDependents(table, columns, semantics); err != nil {
		return err
	}
	if err := refuseReadDependents(table, columns, diff.ViewsRemoved.Names(), semantics); err != nil {
		return err
	}
	return refuseServerNamedChecks(diff, table, columns, semantics)
}

// refuseReadDependents refuses a change of a column that statistics made with
// CREATE STATISTICS, an index the description leaves out, or a view or function created WITH SCHEMABINDING, reads.
// Measured on SQL Server 2025, statistics refuse what an index refuses for a
// key column: a type change other than a longer length, a collation change
// and NULL to NOT NULL. So does an index of a kind the read only names, such as a
// columnstore index, measured on SQL Server 2022. A column the WHERE of filtered statistics reads, and
// one a schema-bound view or function reads, refuses every change of type,
// collation or nullability, a longer varchar and NOT NULL to NULL too. The
// plan drops a removed schema-bound view before the column changes. Statistics,
// schema-bound functions and views that stay in the schema still block the ALTER.
func refuseReadDependents(
	table difftypes.TableDiff,
	columns sqlservercolumnchange.Columns,
	removedViews []string,
	semantics identifier.Semantics,
) error {
	for _, dependent := range table.Current.ColumnDependents {
		if dependent.Kind == catalog.ColumnDependentSchemaBoundView && objectlookup.Contains(removedViews, dependent.Name, semantics) {
			continue
		}
		blocked := columns.ComputedBlocked
		if dependent.Kind == catalog.ColumnDependentStatistics || dependent.Kind == catalog.ColumnDependentIndex {
			blocked = columns.IndexBlocked
		}
		if column, found := firstBlocked(dependent.Columns, blocked, semantics); found {
			return refuseDependent(table.TableName, column, string(dependent.Kind), dependent.Name)
		}
	}
	return nil
}

// refuseDependent is the refusal of a change of column of table while the
// object name of kind depends on it.
func refuseDependent(table, column, kind, name string) error {
	return fmt.Errorf(
		"%w: the type, collation or nullability of column %q of table %q cannot change while %s %q depends on it: "+
			"SQL Server refuses the ALTER COLUMN with error 5074; drop the %s in a change of its own first",
		ptaherr.ErrUnsupportedFeature, column, table, kind, name, kind,
	)
}

// refuseKeyDependents refuses a change columns blocks under a primary key, a
// unique constraint or an index of table, other than a key in ahead. An index
// that backs a key is the key's, so it is reported once, as the key.
func refuseKeyDependents(
	table difftypes.TableDiff,
	columns sqlservercolumnchange.Columns,
	ahead map[difftypes.ConstraintIdentity]struct{},
	semantics identifier.Semantics,
) error {
	keyNames := make(map[string]bool)
	for _, held := range table.Current.Constraints {
		kind := strings.ToUpper(held.Type)
		if kind != "PRIMARY KEY" && kind != "UNIQUE" {
			continue
		}
		keyNames[strings.ToLower(held.Name)] = true
		if _, dropped := ahead[constraintscope.Identity(semantics, table.TableName, held.Name)]; dropped {
			continue
		}
		blocked := columns.IndexBlocked
		if kind == "PRIMARY KEY" {
			blocked = columns.PrimaryKeyBlocked
		}
		if column, found := firstBlocked(held.ColumnNamesOrDefault(), blocked, semantics); found {
			return refuseDependent(table.TableName, column, strings.ToLower(kind)+" constraint", held.Name)
		}
	}
	for _, index := range table.Current.Indexes {
		if keyNames[strings.ToLower(index.Name)] {
			continue
		}
		blocked, kind := columns.IndexBlocked, "index"
		if index.IsPrimary {
			blocked, kind = columns.PrimaryKeyBlocked, "primary key constraint"
		}
		if column, found := firstBlocked(slices.Concat(index.Columns, index.IncludeColumns), blocked, semantics); found {
			return refuseDependent(table.TableName, column, kind, index.Name)
		}
	}
	return nil
}

// firstBlocked answers the first of names whose change blocked holds.
func firstBlocked(names []string, blocked map[string]bool, semantics identifier.Semantics) (string, bool) {
	for _, name := range names {
		if blocked[semantics.ColumnIdentityKey(name)] {
			return name, true
		}
	}
	return "", false
}

// refuseComputedDependents refuses any change of a column a computed column of
// table reads.
func refuseComputedDependents(table difftypes.TableDiff, columns sqlservercolumnchange.Columns, semantics identifier.Semantics) error {
	for _, computed := range table.Current.Table.Columns {
		if computed.GeneratedExpression == nil {
			continue
		}
		for _, column := range table.ColumnsModified {
			key := semantics.ColumnIdentityKey(column.ColumnName)
			if columns.ComputedBlocked[key] && sqlservercolumnchange.Reads(*computed.GeneratedExpression, map[string]bool{key: true}, semantics) {
				return refuseDependent(table.TableName, column.ColumnName, "computed column", computed.Name)
			}
		}
	}
	return nil
}

// refuseServerNamedChecks refuses a change that releases a CHECK the server
// named of table, which the diff keeps, where the plan has no name to add it
// back under ([serverNamedCheckRefusal]).
func refuseServerNamedChecks(diff *difftypes.SchemaDiff, table difftypes.TableDiff, columns sqlservercolumnchange.Columns, semantics identifier.Semantics) error {
	removed := make(map[difftypes.ConstraintIdentity]bool, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removed[info.Identity] = true
	}
	for _, held := range table.Current.Constraints {
		if !held.GeneratedName || !strings.EqualFold(held.Type, "CHECK") || held.CheckClause == nil ||
			removed[constraintscope.Identity(semantics, table.TableName, held.Name)] ||
			!sqlservercolumnchange.Reads(*held.CheckClause, columns.Released, semantics) {
			continue
		}
		if _, ok := sqlservercolumnchange.ReleasedCheckName(diff, table, held, semantics); !ok {
			return serverNamedCheckRefusal(table.TableName, held.Name, sqlservercolumnchange.RefusalOf(diff, table, held, semantics))
		}
	}
	return nil
}

// serverNamedCheckRefusal is the refusal of a change of a column of table
// under check, a CHECK the server named, for the reason refusal gives. The
// remedy differs by reason. A CHECK given a name of its own in the same change
// takes that name. A holder the plan drops after the column change frees the
// name when it goes in a change of its own first. A holder whose name stays
// ([sqlservercolumnchange.Holder.Kept]) frees it only under another name.
// Giving the CHECK the held name fails with error 2714, like the plan.
func serverNamedCheckRefusal(table, check string, refusal sqlservercolumnchange.Refusal) error {
	switch {
	case refusal.Name == "":
		return fmt.Errorf(
			"%w: the type or collation of a column of table %q cannot change while CHECK %q, which the server named, "+
				"reads it: no named declaration pairs with it, so the plan has no name to add it back under; "+
				"name the CHECK in a change of its own first",
			ptaherr.ErrUnsupportedFeature, table, check,
		)
	case refusal.TooLong:
		return fmt.Errorf(
			"%w: the type or collation of a column of table %q cannot change while CHECK %q, which the server named, "+
				"reads it: it comes back as %q, which is longer than the 128 characters SQL Server takes for a constraint; "+
				"give the CHECK a shorter name in the same change",
			ptaherr.ErrUnsupportedFeature, table, check, refusal.Name,
		)
	case refusal.Holder.Kept:
		return fmt.Errorf(
			"%w: the type or collation of a column of table %q cannot change while CHECK %q, which the server named, "+
				"reads it: it comes back as %q, which %s constraint %q of table %q holds past the column change; "+
				"give the CHECK a name no constraint in the schema holds, in the same change, "+
				"or give that constraint another name in a change of its own first",
			ptaherr.ErrUnsupportedFeature, table, check, refusal.Name,
			strings.ToUpper(refusal.Holder.Type), refusal.Holder.Name, spelledLike(table, refusal.Holder.Table),
		)
	default:
		return fmt.Errorf(
			"%w: the type or collation of a column of table %q cannot change while CHECK %q, which the server named, "+
				"reads it: it comes back as %q, which %s constraint %q of table %q holds until after the column change; "+
				"give the CHECK a name no constraint in the schema holds, or drop that constraint in a change of its own first",
			ptaherr.ErrUnsupportedFeature, table, check, refusal.Name,
			strings.ToUpper(refusal.Holder.Type), refusal.Holder.Name, spelledLike(table, refusal.Holder.Table),
		)
	}
}

// spelledLike spells holder, a table in the schema of table, the way table is
// spelled: with the schema of table where table carries one, and bare where
// it does not. A table a plan drops reaches the plan as the database names
// it, schema included, and one a file changes as the file names it.
func spelledLike(table, holder string) string {
	ref, ok := tableref.Parse(holder)
	if !ok {
		return holder
	}
	if spelled, qualified := tableref.Parse(table); qualified && spelled.Qualified {
		return tableref.Canonical(spelled.Schema, ref.Name)
	}
	return tableref.Canonical("", ref.Name)
}

// releaseForeignKeysOverNameHolders adds to plan the foreign keys the diff
// removes that reference the table of a primary key or a unique constraint
// among holders, and answers holders without the foreign keys plan drops
// already. Step 4a drops holders ahead of the column changes
// ([sqlservercolumnchange.NameHolders]), and SQL Server refuses to drop a key
// a foreign key still references with error 3725. A foreign key the diff
// keeps over such a key leaves the declaration without the key it
// references, which the server refuses wherever the drop goes.
func (p *Planner) releaseForeignKeysOverNameHolders(
	diff *difftypes.SchemaDiff,
	plan *columnTypeForeignKeyPlan,
	holders []difftypes.ConstraintRemovalInfo,
) []difftypes.ConstraintRemovalInfo {
	if len(holders) == 0 {
		return holders
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	keyed := make(map[string]bool)
	for _, holder := range holders {
		if kind := strings.ToUpper(holder.Type); kind == "PRIMARY KEY" || kind == "UNIQUE" {
			keyed[semantics.QualifiedTableIdentityKey(holder.TableName)] = true
		}
	}
	for _, info := range diff.ForeignKeysRemovedWithTables {
		if _, done := plan.dropped[info.Identity]; done || !keyed[semantics.QualifiedTableIdentityKey(info.ForeignTable)] {
			continue
		}
		plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
			Name: info.Name, TableName: info.TableName, Type: "FOREIGN KEY",
		}))
		plan.dropped[info.Identity] = struct{}{}
	}
	return slices.DeleteFunc(holders, func(holder difftypes.ConstraintRemovalInfo) bool {
		_, dropped := plan.dropped[holder.Identity]
		return dropped
	})
}
