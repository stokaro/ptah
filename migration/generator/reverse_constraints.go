package generator

// Reversing constraints and indexes. Foreign keys carry the most: a removal
// has to be reconstructed with the columns it referenced, which no name holds.

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/schemaprep"
)

// refuseUnrestorableUniqueIndexes keeps a rollback from restoring only the
// visible columns of a unique key a server could not describe completely.
func refuseUnrestorableUniqueIndexes(diff *difftypes.SchemaDiff, database *catalog.Database, dialect string) error {
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	incomplete := make(map[difftypes.IndexRef]bool)
	for _, index := range database.Indexes {
		if index.IsUnique && index.KeyPartsIncomplete {
			ref := difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()}
			incomplete[indexscope.IdentityKeyWithSemantics(semantics, ref)] = true
		}
	}
	removals := diff.IndexRemovals()
	for _, constraint := range diff.ConstraintsRemoved {
		if strings.EqualFold(constraint.Type, "UNIQUE") {
			removals = append(removals, difftypes.IndexRef{Name: constraint.Name, TableName: constraint.TableName})
		}
	}
	for _, ref := range removals {
		if incomplete[indexscope.IdentityKeyWithSemantics(semantics, ref)] {
			return fmt.Errorf("%w: cannot restore unique index %q on table %q: its catalog key parts are incomplete",
				ptaherr.ErrInvalidSchemaDiff, ref.Name, ref.TableName)
		}
	}
	return nil
}

// reverseIndexRemovals splits the up direction's index removals by what the
// object each one names actually is, because the down direction has to put that
// object back and only one of the two spellings does.
//
// An ordinary index removal reverses into an index addition, which the down
// path resolves from the introspected schema. A removal the comparator marked
// as constraint-backed (ConstraintBackedIndexRemovals) does not: the object is
// a UNIQUE constraint whose index carries the constraint's name, the up
// direction dropped it with ALTER TABLE ... DROP CONSTRAINT, and the statement
// that restores it is ALTER TABLE ... ADD CONSTRAINT ... UNIQUE. Reversing it
// into an index addition is wrong twice over: the down path builds its target
// from ConvertDBSchemaToGoSchema, which deliberately omits a constraint-backed
// index (it is the constraint's, not an index of its own), so the addition has
// no definition to resolve and down generation fails outright with
// `added index users.uq_users_email at position 0 is missing or ambiguous in
// the target schema` -- and where it did resolve it would rebuild a plain
// unique index in place of the constraint, leaving the rollback's catalog
// different from the one the migration started against.
//
// The prior body comes from the introspected constraint, the same source
// reverseConstraintAdditions restores a removed UNIQUE constraint from, so a
// covering INCLUDE list and NULLS [NOT] DISTINCT survive the round trip.
//
// A marked removal with no introspected constraint to rebuild from -- a nil
// dbSchema, or a hand-built diff -- stays an index addition rather than
// disappearing. That is the loud failure above, which is the right outcome: a
// down migration that silently omits the uniqueness protection it is supposed
// to restore is worse than one that refuses to be generated.
func reverseIndexRemovals(
	diff *difftypes.SchemaDiff,
	dbSchema *catalog.Database,
	prior *schemamodel.Database,
) (additions []difftypes.IndexRef, restored []difftypes.ConstraintAdditionInfo) {
	removals := diff.IndexRemovals()
	constraintBacked := diff.ConstraintBackedIndexRemovalSet()
	if len(constraintBacked) == 0 {
		return removals, nil
	}
	uniqueConstraints := introspectedUniqueConstraintsByHost(dbSchema)
	for _, ref := range removals {
		if _, ownedByConstraint := constraintBacked[ref]; !ownedByConstraint {
			additions = append(additions, ref)
			continue
		}
		if len(difftypes.IndexAdditionsFor(prior, ref)) > 0 {
			additions = append(additions, ref)
			continue
		}
		dbConstraint, hasBody := uniqueConstraints[tableMemberKey{table: ref.TableName, member: ref.Name}]
		columns := dbConstraint.ColumnNamesOrDefault()
		if !hasBody || len(columns) == 0 {
			additions = append(additions, ref)
			continue
		}
		restored = append(restored, difftypes.ConstraintAdditionInfo{
			Name:            ref.Name,
			TableName:       ref.TableName,
			Type:            "UNIQUE",
			Columns:         slices.Clone(columns),
			IncludeColumns:  slices.Clone(dbConstraint.IncludeColumns),
			NullsDistinct:   cloneBoolPtr(dbConstraint.NullsDistinct),
			Deferrable:      dbConstraint.Deferrable,
			Initially:       dbConstraint.Initially,
			WithoutOverlaps: dbConstraint.WithoutOverlaps,
		})
	}
	return additions, restored
}

// introspectedUniqueConstraintsByHost keys the pre-change UNIQUE constraints by
// the host table and name an IndexRef names, which is the identity the
// comparator marked the removal under.
func introspectedUniqueConstraintsByHost(
	dbSchema *catalog.Database,
) map[tableMemberKey]catalog.Constraint {
	constraints := make(map[tableMemberKey]catalog.Constraint)
	if dbSchema == nil {
		return constraints
	}
	for _, constraint := range dbSchema.Constraints {
		if constraint.Type != "UNIQUE" {
			continue
		}
		constraints[tableMemberKey{table: constraint.QualifiedTableName(), member: constraint.Name}] = constraint
	}
	return constraints
}

// reverseConstraintAdditions builds the table-qualified additions for the down
// migration. In the down direction the constraints to add back are the ones the
// up migration REMOVED (diff.ConstraintsRemoved) — restoring their
// prior definition. The prior body is read from the introspected (pre-change)
// database schema, which is the authoritative source for what the down must
// restore.
//
// Carrying the full per-host body here lets both dialect planners' add-paths
// (which already prefer ConstraintsAdded) emit one correct ALTER TABLE
// per real host table. This is what makes the down of a multi-host mixin FK
// modify apply cleanly: a name-only down re-adds only one host (and drops only
// one host), so the others collide on re-add (issue #197 DOWN path). When
// dbSchema is nil, the names still flow through ConstraintsAdded and the
// planners fall back to the name-only field scan.
func reverseConstraintAdditions(
	diff *difftypes.SchemaDiff,
	dbSchema *catalog.Database,
	semantics identifier.Semantics,
) difftypes.ConstraintAdditions {
	if dbSchema == nil || len(diff.ConstraintsRemoved) == 0 {
		return nil
	}

	// Index the introspected constraints by (table, name) so each reversed
	// addition restores the body from the exact host it was removed from. A
	// mixin-shared FK name legitimately repeats across host tables, so a
	// name-only key would collapse them onto one host. A MySQL table can hold
	// one name for a foreign key, a CHECK and a key, so each keeps its own.
	dbConstraintsByTableName := make(map[tableMemberKey][]catalog.Constraint)
	for _, c := range dbSchema.Constraints {
		if c.Type != "FOREIGN KEY" && c.Type != "PRIMARY KEY" && c.Type != "CHECK" && c.Type != "UNIQUE" {
			continue
		}
		key := tableMemberKey{table: c.QualifiedTableName(), member: c.Name}
		dbConstraintsByTableName[key] = append(dbConstraintsByTableName[key], c)
	}

	var infos difftypes.ConstraintAdditions
	for _, removed := range diff.ConstraintsRemoved {
		if removed.TableName == "" {
			continue
		}
		dbConstraint, ok := constraintOfKind(dbConstraintsByTableName[tableMemberKey{table: removed.TableName, member: removed.Name}], removed.Type)
		if !ok {
			// No introspected body to restore (e.g. the constraint was a
			// pure-removal not present pre-change, or a type this helper does not
			// reconstruct). The name still rides in ConstraintsAdded for the
			// name-only fallback.
			continue
		}
		if addition, valid := priorConstraintAddition(removed, dbConstraint, semantics); valid {
			infos = append(infos, addition)
		}
	}
	return infos
}

// constraintOfKind is the constraint of kind among those that share a name on a
// table, or the last of them where none is of that kind.
func constraintOfKind(sharing []catalog.Constraint, kind string) (catalog.Constraint, bool) {
	if len(sharing) == 0 {
		return catalog.Constraint{}, false
	}
	at := slices.IndexFunc(sharing, func(constraint catalog.Constraint) bool { return strings.EqualFold(constraint.Type, kind) })
	if at < 0 {
		at = len(sharing) - 1
	}
	return sharing[at], true
}

// restoredDisables is what a rollback disables among the constraints it adds
// back: each CHECK and foreign key the database held disabled, on a target
// with [capability.DisabledConstraints]. The planner adds each without
// checking the rows the table holds and then disables it, which restores the
// state the change started from. Added checked, as a constraint the server
// enforces, the rollback fails with error 547 on any row the constraint
// refuses, measured on SQL Server 2025 (stokaro/ptah#7370).
//
// A CHECK or a foreign key the server named goes back unnamed, as the
// database held it, and the disable finds it by its definition, a CHECK by
// its condition and a foreign key by its columns and the table it references:
// the name the server gave it in the database the migration was made from is
// one no other database gave it, and added back under that name the server
// records it as chosen by a user (stokaro/ptah#7461, stokaro/ptah#7482).
func restoredDisables(
	additions difftypes.ConstraintAdditions,
	dbSchema *catalog.Database,
	caps capability.Capabilities,
) []difftypes.ConstraintValidation {
	if dbSchema == nil || !caps.Has(capability.DisabledConstraints) {
		return nil
	}
	held := make(map[tableMemberKey]bool)
	for _, constraint := range dbSchema.Constraints {
		if constraint.Disabled && (constraint.Type == "CHECK" || constraint.Type == "FOREIGN KEY") {
			held[tableMemberKey{table: constraint.QualifiedTableName(), member: constraint.Name}] = true
		}
	}
	var disables []difftypes.ConstraintValidation
	for i, add := range additions {
		if !held[tableMemberKey{table: add.TableName, member: add.Name}] {
			continue
		}
		// HeldDisabled describes a validation, not a disable.
		disable := difftypes.ConstraintValidation{
			TableName:       add.TableName,
			Name:            add.Name,
			Type:            "",
			GeneratedName:   false,
			Columns:         nil,
			ForeignTable:    "",
			CheckExpression: "",
			Deferrable:      false,
			Initially:       "",
			HeldDisabled:    false,
		}
		switch {
		case add.GeneratedName && strings.EqualFold(add.Type, "CHECK") && strings.TrimSpace(add.CheckExpression) != "":
			disable.Type, disable.GeneratedName, disable.CheckExpression = "CHECK", true, add.CheckExpression
		case add.GeneratedName && strings.EqualFold(add.Type, "FOREIGN KEY") && len(add.Columns) > 0 && add.ForeignTable != "":
			disable.Type, disable.GeneratedName = "FOREIGN KEY", true
			disable.Columns, disable.ForeignTable = slices.Clone(add.Columns), add.ForeignTable
		default:
			additions[i].GeneratedName = false
		}
		disables = append(disables, disable)
	}
	return disables
}

// generatedNameRemoval is removal, the reversal of add, marked as the removal
// of a constraint whose name the server chose where add writes none: the
// server names the constraint add creates, so the removal finds it by its
// definition rather than by the name add carries.
//
// restored is what the forward direction removes, which the rollback adds
// back. Where it holds another server-named constraint of the same definition
// on the table, the rollback holds two such twins, and the definition alone
// finds both. The removal then finds its constraint by the state add leaves it
// in as well: enabled, since no declaration states a disabled constraint, and
// validated unless add asked for NotValid. Without a twin the three stay
// unset, so the removal finds its constraint whatever state it is in.
func generatedNameRemoval(
	add difftypes.ConstraintAdditionInfo,
	restored difftypes.ConstraintRemovals,
	removal difftypes.ConstraintRemovalInfo,
) difftypes.ConstraintRemovalInfo {
	if !add.GeneratedName {
		return removal
	}
	removal.GeneratedName = true
	if strings.EqualFold(add.Type, "CHECK") {
		removal.CheckExpression = add.CheckExpression
		removal.Deferrable, removal.Initially = add.Deferrable, add.Initially
	}
	if strings.EqualFold(add.Type, "FOREIGN KEY") {
		removal.ForeignTable = add.ForeignTable
	}
	if slices.ContainsFunc(restored, func(other difftypes.ConstraintRemovalInfo) bool {
		return sameGeneratedDefinition(removal, other)
	}) {
		removal.TwinState, removal.Disabled, removal.NotValid = true, false, add.NotValid
	}
	return removal
}

// sameGeneratedDefinition reports whether other is a server-named constraint
// of removal's table and kind that removal's definition also finds: the
// CHECK's condition and deferral, or the key's columns, which with the table
// a foreign key references are what a removal of a server-named constraint
// finds it by. A foreign key is compared by its columns alone, since the
// addition spells the referenced table as the declaration does and the
// removal as the database does; a key on the same columns to another table
// then only adds the state to the lookup, which finds the key added enabled
// either way.
func sameGeneratedDefinition(removal, other difftypes.ConstraintRemovalInfo) bool {
	switch {
	case !other.GeneratedName || !strings.EqualFold(other.TableName, removal.TableName) ||
		!strings.EqualFold(other.Type, removal.Type):
		return false
	case strings.EqualFold(removal.Type, "CHECK"):
		return strings.TrimSpace(other.CheckExpression) == strings.TrimSpace(removal.CheckExpression) &&
			other.Deferrable == removal.Deferrable && strings.EqualFold(other.Initially, removal.Initially)
	default:
		return len(removal.Columns) > 0 && slices.EqualFunc(other.Columns, removal.Columns, strings.EqualFold)
	}
}

// priorConstraintAddition restores the full definition read before removal.
// Validation status belongs to that definition too.
func priorConstraintAddition(removed difftypes.ConstraintRemovalInfo, current catalog.Constraint, semantics identifier.Semantics) (difftypes.ConstraintAdditionInfo, bool) {
	if removed.Type == "FOREIGN KEY" {
		return foreignKeyAdditionFromDBConstraint(removed.Name, removed.TableName, current, semantics), true
	}
	columns := current.ColumnNamesOrDefault()
	switch removed.Type {
	case "PRIMARY KEY", "UNIQUE":
		if len(columns) == 0 {
			return difftypes.ConstraintAdditionInfo{}, false
		}
	case "CHECK":
		if derefString(current.CheckClause) == "" {
			return difftypes.ConstraintAdditionInfo{}, false
		}
	default:
		return difftypes.ConstraintAdditionInfo{}, false
	}
	return difftypes.ConstraintAdditionInfo{
		Name: removed.Name, TableName: removed.TableName, GeneratedName: current.GeneratedName,
		Identity: constraintscope.Identity(semantics, removed.TableName, removed.Name),
		Type:     removed.Type, Columns: slices.Clone(columns),
		// The settings owners keep on the constraint are restored as read,
		// as a rollback restores a column's.
		Facets: current.Facets, IncludeColumns: slices.Clone(current.IncludeColumns),
		NullsDistinct: cloneBoolPtr(current.NullsDistinct),
		Deferrable:    current.Deferrable, Initially: current.Initially,
		Comment: current.Comment, NotEnforced: current.NotEnforced, NotValid: current.NotValid,
		WithoutOverlaps: current.WithoutOverlaps, Period: current.Period,
		CheckExpression: derefString(current.CheckClause), UsingMethod: derefString(current.UsingMethod),
	}, true
}

// restoreForeignKeySettings gives each foreign key in additions, the
// constraints a rollback adds back, the settings owners keep on it, in the form
// prior, the pre-change declaration, gives them, such as the columns its ON
// DELETE SET NULL is limited to. A key added back without that list sets every
// referencing column where the prior key set some.
func restoreForeignKeySettings(additions difftypes.ConstraintAdditions, prior *schemamodel.Database, semantics identifier.Semantics) {
	if prior == nil {
		return
	}
	for i, addition := range additions {
		if addition.Type != "FOREIGN KEY" {
			continue
		}
		for _, constraint := range prior.Constraints {
			if constraint.Name == addition.Name &&
				semantics.QualifiedTableIdentityKey(constraint.Table) == semantics.QualifiedTableIdentityKey(addition.TableName) {
				additions[i].Facets = constraint.Facets
			}
		}
	}
}

// foreignKeyAdditionFromDBConstraint builds a ConstraintAdditionInfo carrying the
// full FK body from an introspected database FOREIGN KEY constraint. The
// referential actions come straight from the pre-change DB, so the down
// migration restores exactly the prior ON DELETE / ON UPDATE behavior.
func foreignKeyAdditionFromDBConstraint(
	name, table string,
	dbFK catalog.Constraint,
	semantics identifier.Semantics,
) difftypes.ConstraintAdditionInfo {
	info := difftypes.ConstraintAdditionInfo{
		Name:      name,
		TableName: table,
		Identity:  constraintscope.Identity(semantics, table, name),
		Type:      "FOREIGN KEY",
		OnDelete:  derefString(dbFK.DeleteRule),
		OnUpdate:  derefString(dbFK.UpdateRule),
		// The comment the dropped key carried, which the statement that adds it
		// back writes.
		Comment: dbFK.Comment,
		// And how the prior key checked its rows: a key added back without its
		// deferral, MATCH type or enforcement is not the key that was dropped
		// (stokaro/ptah#3853).
		Deferrable:  dbFK.Deferrable,
		Initially:   dbFK.Initially,
		Match:       dbFK.Match,
		NotEnforced: dbFK.NotEnforced,
		NotValid:    dbFK.NotValid,
		Period:      dbFK.Period,

		// A name the server chose is not written back; see
		// [difftypes.ConstraintAdditionInfo.GeneratedName].
		GeneratedName: dbFK.GeneratedName,
	}
	if columns := dbFK.ColumnNamesOrDefault(); len(columns) > 0 {
		info.Columns = schemaprep.WithoutRepeats(columns)
	}
	// Qualified, because the reader keeps the referenced table's schema apart
	// from its name. A bare name resolves through the connection's
	// search_path, so without the schema a key into another schema is added
	// back against a table the server cannot find, or against another table
	// of the same name (stokaro/ptah#3688).
	info.ForeignTable = dbFK.QualifiedForeignTableName()
	if foreignColumns := dbFK.ForeignColumnsOrDefault(); len(foreignColumns) > 0 {
		foreignColumns = schemaprep.WithoutRepeats(foreignColumns)
		info.ForeignColumn = foreignColumns[0]
		info.ForeignColumns = foreignColumns
	}
	return info
}

// reverseConstraintRemovals builds the table-qualified removal info for the
// down migration. In the down direction the constraints to remove are the ones
// the up migration ADDED (diff.ConstraintsAdded); their owning table and type
// are resolved from the generated schema, which is the source the up side
// synthesized them from. This lets dialect planners that need the table and a
// type-specific drop syntax (MySQL/MariaDB DROP FOREIGN KEY) emit a real drop in
// the down migration. When the schema is unavailable, the names still flow
// through ConstraintsRemoved; only the richer per-table info is omitted.
func reverseConstraintRemovals(
	diff *difftypes.SchemaDiff,
	schema *schemamodel.Database,
	semantics identifier.Semantics,
	dialect string,
) difftypes.ConstraintRemovals {
	if schema == nil {
		return nil
	}

	// Index explicit table-level constraints by name.
	tableConstraints := make(map[string]schemamodel.Constraint, len(schema.Constraints))
	for _, c := range schema.Constraints {
		tableConstraints[c.Name] = c
	}

	// Prefer the table-qualified additions the comparator recorded. A
	// field-level FK contributed by an embedded inline-relation mixin shares one
	// name across every host table, so resolving the table from a field's Go
	// struct name collapses every host onto the same (often non-table) name —
	// the down migration would then drop the constraint from the wrong table or
	// from a struct name that does not exist (issue #197). ConstraintsAdded
	// carries the concrete table for each addition, so the down side drops the
	// FK from exactly the table the up side added it to. Names present here are
	// recorded so the field-scan fallback below does not double-emit them.
	var infos difftypes.ConstraintRemovals
	seen := make(map[removedConstraintKey]struct{})
	handled := make(map[string]struct{})
	rebuild := constraintsChangeByRebuild(dialect)
	for _, add := range diff.ConstraintsAdded {
		if add.TableName == "" {
			continue
		}
		removal := generatedNameRemoval(add, diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{
			Name: add.Name, TableName: add.TableName, Type: add.Type, Columns: slices.Clone(add.Columns),
			// Carried, not re-derived: this record IS the forward addition,
			// turned around. Deriving it again would be a second answer to a
			// question the comparator already answered.
			Identity: add.Identity,
		})
		if add.Name == "" && rebuild {
			// The rollback rebuilds this table using its prior declaration.
			// Retain the transition even when there is no name to look up.
			removal.CheckExpression = add.CheckExpression
			infos = append(infos, removal)
		} else {
			infos = appendConstraintRemovalInfo(infos, seen, removal)
		}
		handled[add.Name] = struct{}{}
	}
	infos = appendAddedTableForeignKeyRemovals(infos, seen, diff.TablesAdded, schema)
	infos = appendAddedColumnForeignKeyRemovals(infos, seen, diff.TablesModified, schema)

	// Index field-level constraint names to their owning table for the names
	// that did not arrive with table-qualified info.
	structToTable := make(map[string]string, len(schema.Tables))
	for _, t := range schema.Tables {
		structToTable[t.StructName] = t.Name
	}
	fkTables := make(map[string]string, len(schema.Fields))
	checkTables := make(map[string]string, len(schema.Fields))
	for _, f := range schema.Fields {
		tableName := structToTable[f.StructName]
		if tableName == "" {
			tableName = f.StructName
		}

		if f.Foreign != "" {
			name := f.ForeignKeyName
			if name == "" {
				name = schemaprep.GenerateForeignKeyName(tableName, f.Name)
			}
			fkTables[name] = tableName
		}

		if f.Check != "" {
			name := f.CheckName
			if name == "" {
				name = schemaprep.DefaultCheckName(tableName, f.Name)
			}
			checkTables[name] = tableName
		}
	}

	for _, name := range diff.ConstraintsAdded.Names() {
		if _, done := handled[name]; done {
			continue
		}
		switch {
		case tableConstraints[name].Name != "":
			c := tableConstraints[name]
			infos = appendConstraintRemovalInfo(infos, seen, difftypes.ConstraintRemovalInfo{
				Name: name, TableName: c.Table, Type: c.Type, Columns: slices.Clone(c.Columns),
				Identity: constraintscope.Identity(semantics, c.Table, name),
			})
		case fkTables[name] != "":
			infos = appendConstraintRemovalInfo(infos, seen, difftypes.ConstraintRemovalInfo{
				Name: name, TableName: fkTables[name], Type: "FOREIGN KEY",
			})
		case checkTables[name] != "":
			infos = appendConstraintRemovalInfo(infos, seen, difftypes.ConstraintRemovalInfo{Name: name, TableName: checkTables[name], Type: "CHECK", Identity: constraintscope.Identity(semantics, checkTables[name], name)})
		}
	}
	return infos
}

func reverseForeignKeyRemovals(
	diff *difftypes.SchemaDiff,
	schema *schemamodel.Database,
	dialect string,
) []difftypes.ForeignKeyRemovalInfo {
	if diff == nil || schema == nil {
		return nil
	}
	collector := newReverseForeignKeyRemovalCollector(diff, dialect)
	collector.addQualifiedAdditions(diff.ConstraintsAdded)
	collector.addFieldForeignKeys(schema)
	collector.addTableForeignKeys(schema)
	return collector.result()
}

type reverseForeignKeyRemovalCollector struct {
	diff        *difftypes.SchemaDiff
	semantics   identifier.Semantics
	removals    map[tableMemberKey]difftypes.ForeignKeyRemovalInfo
	addedNames  map[string]struct{}
	addedHosts  map[tableMemberKey]struct{}
	addedTables map[string]struct{}
}

func newReverseForeignKeyRemovalCollector(
	diff *difftypes.SchemaDiff,
	dialect string,
) *reverseForeignKeyRemovalCollector {
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	collector := &reverseForeignKeyRemovalCollector{
		diff:        diff,
		semantics:   semantics,
		removals:    make(map[tableMemberKey]difftypes.ForeignKeyRemovalInfo),
		addedNames:  make(map[string]struct{}, len(diff.ConstraintsAdded)),
		addedHosts:  make(map[tableMemberKey]struct{}, len(diff.ConstraintsAdded)),
		addedTables: stringSet(diff.TablesAdded.Names()),
	}
	for _, name := range diff.ConstraintsAdded.Names() {
		collector.addedNames[semantics.IndexIdentityKey(name)] = struct{}{}
	}
	return collector
}

func (c *reverseForeignKeyRemovalCollector) addQualifiedAdditions(
	constraints difftypes.ConstraintAdditions,
) {
	for _, constraint := range constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		c.addedHosts[canonicalTableMemberKey(c.semantics, constraint.TableName, constraint.Name)] = struct{}{}
		foreignColumns := slices.Clone(constraint.ForeignColumns)
		if len(foreignColumns) == 0 && constraint.ForeignColumn != "" {
			foreignColumns = []string{constraint.ForeignColumn}
		}
		c.add(difftypes.ForeignKeyRemovalInfo{
			Name: constraint.Name, TableName: constraint.TableName,
			Columns: slices.Clone(constraint.Columns), ForeignTable: constraint.ForeignTable,
			ForeignColumns: foreignColumns,
			Identity:       constraintscope.Identity(c.semantics, constraint.TableName, constraint.Name),
		})
	}
}

func (c *reverseForeignKeyRemovalCollector) addFieldForeignKeys(schema *schemamodel.Database) {
	for _, field := range schema.Fields {
		if field.Foreign == "" {
			continue
		}
		table := generatedTableByStructName(schema.Tables, field.StructName)
		if table == nil {
			continue
		}
		name := field.ForeignKeyName
		if name == "" {
			name = schemaprep.GenerateForeignKeyName(table.Name, field.Name)
		}
		if !c.selectedFieldForeignKey(*table, name, field.Name) {
			continue
		}
		ref := schemaprep.ParseForeignKeyReference(field.Foreign)
		if ref == nil {
			continue
		}
		c.add(difftypes.ForeignKeyRemovalInfo{
			Name: name, TableName: table.QualifiedName(), Columns: []string{field.Name},
			ForeignTable: ref.Table, ForeignColumns: slices.Clone(ref.ReferencedColumns()),
			Identity: constraintscope.Identity(c.semantics, table.QualifiedName(), name),
		})
	}
}

func (c *reverseForeignKeyRemovalCollector) addTableForeignKeys(schema *schemamodel.Database) {
	for _, constraint := range schema.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		table := generatedTableReference(schema.Tables, constraint.StructName, constraint.Table)
		if table == nil {
			continue
		}
		name := constraint.Name
		if name == "" {
			name = defaultForeignKeyConstraintName(table.Name, constraint.Columns)
		}
		tableName := table.QualifiedName()
		if constraint.Table != "" {
			tableName = constraint.Table
		}
		if !c.selectedTableForeignKey(*table, tableName, name) {
			continue
		}
		c.add(difftypes.ForeignKeyRemovalInfo{
			Name: name, TableName: tableName, Columns: slices.Clone(constraint.Columns),
			ForeignTable:   constraint.ForeignTable,
			ForeignColumns: slices.Clone(constraint.ForeignColumnsOrDefault()),
			Identity:       constraintscope.Identity(c.semantics, tableName, name),
		})
	}
}

func (c *reverseForeignKeyRemovalCollector) selectedFieldForeignKey(
	table schemamodel.Table,
	name,
	column string,
) bool {
	return c.namedOrHostedAddition(table.QualifiedName(), name) ||
		generatedTableInSet(table, c.addedTables) ||
		tableDiffAddsColumn(c.diff.TablesModified, table, column)
}

func (c *reverseForeignKeyRemovalCollector) selectedTableForeignKey(
	table schemamodel.Table,
	tableName,
	name string,
) bool {
	return c.namedOrHostedAddition(tableName, name) || generatedTableInSet(table, c.addedTables)
}

func (c *reverseForeignKeyRemovalCollector) namedOrHostedAddition(table, name string) bool {
	_, named := c.addedNames[c.semantics.IndexIdentityKey(name)]
	_, hosted := c.addedHosts[canonicalTableMemberKey(c.semantics, table, name)]
	return named || hosted
}

func (c *reverseForeignKeyRemovalCollector) add(info difftypes.ForeignKeyRemovalInfo) {
	if !completeForeignKeyRemovalInfo(info) {
		return
	}
	key := canonicalTableMemberKey(c.semantics, info.TableName, info.Name)
	c.removals[key] = info
}

func (c *reverseForeignKeyRemovalCollector) result() []difftypes.ForeignKeyRemovalInfo {
	result := make([]difftypes.ForeignKeyRemovalInfo, 0, len(c.removals))
	for _, removal := range c.removals {
		result = append(result, removal)
	}
	slices.SortFunc(result, func(a, b difftypes.ForeignKeyRemovalInfo) int {
		if order := strings.Compare(a.TableName, b.TableName); order != 0 {
			return order
		}
		return strings.Compare(a.Name, b.Name)
	})
	return result
}

func completeForeignKeyRemovalInfo(info difftypes.ForeignKeyRemovalInfo) bool {
	return info.Name != "" && info.TableName != "" && len(info.Columns) > 0 &&
		info.ForeignTable != "" && len(info.ForeignColumns) > 0
}

func appendAddedColumnForeignKeyRemovals(
	infos difftypes.ConstraintRemovals,
	seen map[removedConstraintKey]struct{},
	tableDiffs []difftypes.TableDiff,
	schema *schemamodel.Database,
) difftypes.ConstraintRemovals {
	for _, tableDiff := range tableDiffs {
		if len(tableDiff.ColumnsAdded) == 0 {
			continue
		}
		table := generatedTableReference(schema.Tables, "", tableDiff.TableName)
		if table == nil {
			continue
		}
		for _, field := range schema.Fields {
			if field.StructName != table.StructName ||
				field.Foreign == "" ||
				!slices.Contains(tableDiff.ColumnsAdded.Names(), field.Name) {
				continue
			}
			name := field.ForeignKeyName
			if name == "" {
				name = schemaprep.GenerateForeignKeyName(table.Name, field.Name)
			}
			info := difftypes.ConstraintRemovalInfo{
				Name: name, TableName: table.QualifiedName(), Type: "FOREIGN KEY",
			}
			infos = appendConstraintRemovalInfo(infos, seen, info)
		}
	}
	return infos
}

// appendAddedTableForeignKeyRemovals adds the removal of each foreign key of
// a table creations adds. A column's foreign key is dropped under the name
// its creation carries, which the comparison gave it past the names of the
// schema's other objects; the declaration's own field may carry none, and the
// name derived from it again misses that numbering.
func appendAddedTableForeignKeyRemovals(
	infos difftypes.ConstraintRemovals,
	seen map[removedConstraintKey]struct{},
	creations difftypes.TableChanges,
	schema *schemamodel.Database,
) difftypes.ConstraintRemovals {
	addedTables := make(map[string]struct{}, len(creations))
	carried := make(map[string]string)
	for _, creation := range creations {
		addedTables[creation.Name] = struct{}{}
		for _, field := range creation.Fields {
			if field.Foreign != "" && field.ForeignKeyName != "" {
				carried[creation.Table.QualifiedName()+"\x00"+field.Name] = field.ForeignKeyName
			}
		}
	}
	if len(addedTables) == 0 {
		return infos
	}

	for _, field := range schema.Fields {
		if field.Foreign == "" {
			continue
		}
		table := generatedTableByStructName(schema.Tables, field.StructName)
		if table == nil || !generatedTableInSet(*table, addedTables) {
			continue
		}
		tableName := table.QualifiedName()
		name := cmp.Or(carried[tableName+"\x00"+field.Name], field.ForeignKeyName)
		if name == "" {
			name = schemaprep.GenerateForeignKeyName(table.Name, field.Name)
		}
		info := difftypes.ConstraintRemovalInfo{Name: name, TableName: tableName, Type: "FOREIGN KEY"}
		infos = appendConstraintRemovalInfo(infos, seen, info)
	}

	for _, constraint := range schema.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		table := generatedTableReference(schema.Tables, constraint.StructName, constraint.Table)
		if table == nil || !generatedTableInSet(*table, addedTables) {
			continue
		}
		tableName := table.QualifiedName()
		if constraint.Table != "" {
			tableName = constraint.Table
		}
		name := constraint.Name
		if name == "" {
			name = defaultForeignKeyConstraintName(table.Name, constraint.Columns)
		}
		infos = appendConstraintRemovalInfo(infos, seen, difftypes.ConstraintRemovalInfo{
			Name: name, TableName: tableName, Type: "FOREIGN KEY",
		})
	}

	return infos
}

// removedConstraintKey tells the constraints a rollback removes apart. The kind
// is part of it, since MySQL keeps the names of each kind of a table apart.
type removedConstraintKey struct{ table, name, kind string }

func appendConstraintRemovalInfo(
	infos difftypes.ConstraintRemovals,
	seen map[removedConstraintKey]struct{},
	info difftypes.ConstraintRemovalInfo,
) difftypes.ConstraintRemovals {
	if info.Name == "" || info.TableName == "" {
		return infos
	}
	key := removedConstraintKey{table: info.TableName, name: info.Name, kind: strings.ToUpper(info.Type)}
	if _, ok := seen[key]; ok {
		return infos
	}
	seen[key] = struct{}{}
	return append(infos, info)
}

func defaultForeignKeyConstraintName(tableName string, columns []string) string {
	columnName := strings.Join(columns, "_")
	if columnName == "" {
		columnName = "foreign_key"
	}
	return schemaprep.GenerateForeignKeyName(tableName, columnName)
}

// reverseConstraintComments exchanges each constraint comment transition's two
// states: the down direction puts back the comment the up direction replaced.
func reverseConstraintComments(changes []difftypes.ConstraintCommentChange) []difftypes.ConstraintCommentChange {
	if changes == nil {
		return nil
	}
	reversed := make([]difftypes.ConstraintCommentChange, 0, len(changes))
	for _, change := range changes {
		change.Current, change.Desired = change.Desired, change.Current
		reversed = append(reversed, change)
	}
	return reversed
}

// renameKeysBack marks each restored primary key that the up migration renamed: the
// rollback renames it back, and a rebuild would stop at a foreign key over it.
//
// A CHECK the server named ([difftypes.ConstraintAdditionInfo.GeneratedName]) is
// not renamed back. A rename leaves a name the server marks as chosen by a user:
// measured on SQL Server 2025, CK__items__n__4AB81AF0 renamed to items_n_check
// and back reads is_system_named 0, and a declaration that leaves the CHECK
// unnamed no longer pairs with it, so the next plan drops it and adds it again.
// Restored unnamed after the written one is dropped, the server names it again.
// Nothing references a CHECK, so the rebuild costs one scan of the table.
func renameKeysBack(restored, forward difftypes.ConstraintAdditions, semantics identifier.Semantics) {
	for _, add := range forward {
		if add.RenamedFrom == "" {
			continue
		}
		table := semantics.QualifiedTableIdentityKey(add.TableName)
		for i := range restored {
			if restored[i].Name == add.RenamedFrom && semantics.QualifiedTableIdentityKey(restored[i].TableName) == table &&
				!restoredServerNamedCheck(restored[i]) {
				restored[i].RenamedFrom = add.Name
			}
		}
	}
}

// restoredServerNamedCheck reports a restored CHECK whose name the server chose.
func restoredServerNamedCheck(restored difftypes.ConstraintAdditionInfo) bool {
	return restored.GeneratedName && strings.EqualFold(strings.TrimSpace(restored.Type), "CHECK")
}
