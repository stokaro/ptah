package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
	"ptah.run/migration/internal/generatedschema"
)

// synthesizeFieldLevelCheckConstraints turns each field-level `check=`
// annotation on an existing database column into a synthetic
// schemamodel.Constraint of type CHECK so the standard [ConstraintsWithRules] diff path
// can compare it against the introspected CHECK from pg_constraint.
//
// The constraint name is the one [schemaprep.ColumnCheckNames] answers for the
// target: the user-provided `check_name=` value when set, otherwise the name
// the server gives the unnamed CHECK the renderer writes, so the name lines up
// with whatever the reader sees on the DB side.
//
// Columns that do not yet exist in the database are deliberately skipped:
// those CHECKs ship inline as part of CREATE TABLE / ALTER TABLE ADD COLUMN,
// and emitting an ADD CONSTRAINT alongside would attempt to create the same
// constraint twice in the same migration.
//
// Precedence: an explicit table-level constraint declared via
// `//ptah:schema:constraint` that happens to share the synthesized
// name wins — synthesis never clobbers it. See the guard in
// [ConstraintsWithRules] where genConstraints is populated.
func synthesizeFieldLevelCheckConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) []schemamodel.Constraint {
	if desired == nil || database == nil {
		return nil
	}

	structToTable := make(map[string]schemamodel.Table, len(desired.Tables))
	checkNames := make(map[string]map[string]string, len(desired.Tables))
	members := schemaprep.IndexTableMembers(desired.Fields, desired.Constraints)
	for _, t := range desired.Tables {
		structToTable[t.StructName] = t
		fields, constraints := members.CheckInputs(t, desired.Fields, desired.Constraints)
		checkNames[t.StructName] = schemaprep.ColumnCheckNames(t, fields, constraints, dialect)
	}

	dbColumns := make(map[tableMemberKey]string, 16)
	for _, t := range database.Tables {
		for _, c := range t.Columns {
			dbColumns[newTableMemberKey(t.QualifiedName(), c.Name, semantics)] = c.RawType()
		}
	}

	var synthesized []schemamodel.Constraint
	for _, f := range desired.Fields {
		table, ok := structToTable[f.StructName]
		tableName := table.QualifiedName()
		tableLeafName := table.Name
		if !ok || tableName == "" {
			tableName = f.StructName
			tableLeafName = f.StructName
		}
		currentType, exists := dbColumns[newTableMemberKey(tableName, f.Name, semantics)]
		if schemaprep.HoldsJSONText(currentType, dialect) {
			f = schemaprep.WithJSONCheck(f, dialect)
		}
		if f.Check == "" || !exists {
			continue
		}
		name, named := checkNames[f.StructName][f.Name]
		if !named {
			name = schemaprep.DefaultCheckName(tableLeafName, f.Name)
		}
		synthesized = append(synthesized, schemamodel.Constraint{
			StructName:      f.StructName,
			Name:            name,
			Type:            "CHECK",
			Table:           tableName,
			CheckExpression: f.Check,
			NotEnforced:     f.CheckNotEnforced,
			NameDerived:     f.CheckName == "" || f.CheckNameDerived,
		})
	}
	return synthesized
}

// synthesizeTableLevelCheckConstraints turns each entry of a table's `checks`
// list into the schemamodel.Constraint the renderer emits for it, so the list
// participates in comparison the way the CHECK it becomes does.
//
// [schemaprep.TableCheckConstraints] is the single answer both sides read --
// the name it gives an entry is the name the DDL carries, so the constraint the
// server reports lines up with the declaration. Deriving it twice is what this
// avoids: measured before the synthesis existed, rendering the list alone made
// the next plan emit
// `ALTER TABLE "products" DROP CONSTRAINT IF EXISTS "products_check"`, so a
// second apply deleted the check the first one created (stokaro/ptah#2590).
//
// Tables absent from the database are skipped, for the reason
// [synthesizeFieldLevelCheckConstraints] skips absent columns: their checks
// ship inline in CREATE TABLE, and an ADD CONSTRAINT beside it would create the
// same constraint twice in one migration.
func synthesizeTableLevelCheckConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) []schemamodel.Constraint {
	if desired == nil || database == nil {
		return nil
	}

	dbTables := make(map[tableIdentity]struct{}, len(database.Tables))
	for _, table := range database.Tables {
		dbTables[newQualifiedTableIdentity(table.QualifiedName(), semantics)] = struct{}{}
	}

	var synthesized []schemamodel.Constraint
	for _, table := range desired.Tables {
		if _, exists := dbTables[newQualifiedTableIdentity(table.QualifiedName(), semantics)]; !exists {
			continue
		}
		synthesized = append(synthesized, schemaprep.TableCheckConstraints(table, desired.Fields, desired.Constraints, dialect)...)
	}
	return synthesized
}

func synthesizeTablePrimaryKeyConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) []schemamodel.Constraint {
	if desired == nil || database == nil {
		return nil
	}

	dbTables := make(map[tableIdentity]struct{}, len(database.Tables))
	for _, table := range database.Tables {
		dbTables[newQualifiedTableIdentity(table.QualifiedName(), semantics)] = struct{}{}
	}

	var synthesized []schemamodel.Constraint
	for _, table := range desired.Tables {
		identity := newQualifiedTableIdentity(table.QualifiedName(), semantics)
		columns := tablePrimaryKeyColumns(table)
		if len(columns) == 0 && (liveKeyOutgrowsTheColumnFlag(database, identity, semantics) ||
			columnKeyDiffersFromLive(table, desired.Fields, database, identity, dialect, semantics)) {
			columns = columnPrimaryKey(table, desired.Fields)
		}
		if len(columns) == 0 {
			continue
		}
		if _, exists := dbTables[identity]; !exists {
			continue
		}
		if livePrimaryKeyIsOnTheColumns(database, identity, columns, semantics) {
			// The key is already there and the read carries it on the columns
			// rather than as a constraint row, so there is nothing to compare a
			// synthesized constraint against and an addition would be planned
			// for a key that exists.
			//
			// Oracle is the engine that does this. Its reader drops a
			// system-named PRIMARY KEY after copying the fact onto the columns
			// (stokaro/ptah#1890), which is right for a key declared on a field
			// and left a table-level `primary_key` block with no counterpart:
			// measured on Oracle Free 23, applying one HCL document twice
			// answered `ORA-02260: table can have only one primary key`
			// (stokaro/ptah#2057).
			continue
		}

		name := tablePrimaryKeyConstraintName(table, database.Constraints, dialect, semantics)
		synthesized = append(synthesized, schemamodel.Constraint{
			StructName: table.StructName,
			Name:       name,
			Type:       "PRIMARY KEY",
			Table:      table.QualifiedName(),
			Columns:    append([]string(nil), columns...),
			// primaryKeyConstraintChanged compares the payload, so a synthesized
			// constraint without it is unequal to every covering key the catalog
			// reports -- and the difference is a DROP and an ADD that removes the
			// payload from the live index, after which the schema reads as synced
			// (stokaro/ptah#2199).
			IncludeColumns: append([]string(nil), table.PrimaryKeyInclude...),
			// Compared the same way, for the same reason (stokaro/ptah#3824,
			// stokaro/ptah#3853).
			Deferrable:  table.PrimaryKeyDeferrable,
			Initially:   table.PrimaryKeyInitially,
			UsingMethod: table.PrimaryKeyMethod,
			Comment:     table.PrimaryKeyComment,
			// WITHOUT OVERLAPS is compared, for the same reason
			// (stokaro/ptah#6330).
			WithoutOverlaps: table.PrimaryKeyWithoutOverlaps,
			// So do the settings owners keep on the key, which a common
			// replacement writes with it.
			Facets: table.PrimaryKeyFacets,
		})
	}
	return synthesized
}

// keyOutgrowsTheColumnFlag reports whether constraint, a live PRIMARY KEY or
// UNIQUE, accepts other rows than the key the flag on a column asks for: a
// deferred check, WITHOUT OVERLAPS, or NULLS NOT DISTINCT. A column's own key
// is compared as that flag, so such a key is never the column's own. It is
// compared as a constraint instead, and the difference is planned.
//
// An INCLUDE list is no such difference. The key accepts what the column's key
// accepts, and a column cannot say anything about the columns its key covers,
// so the live key stays with its list. A constraint of the table states its
// columns and is compared with them.
//
// Both sides of the comparison ask here. Where the live side alone set the key
// apart, the declared key would be added beside it; where the declared side
// alone did, the live key would stay as it is and read as synced.
func keyOutgrowsTheColumnFlag(constraint catalog.Constraint) bool {
	return constraint.Deferrable || constraint.WithoutOverlaps ||
		(constraint.NullsDistinct != nil && !*constraint.NullsDistinct)
}

// liveKeyOutgrowsTheColumnFlag reports whether [keyOutgrowsTheColumnFlag]
// answers yes for the live table's primary key. A column's own primary key is
// then compared as the table's key. [fieldLevelConstraints.has] asks the same
// about the live constraint.
func liveKeyOutgrowsTheColumnFlag(database *catalog.Database, identity tableIdentity, semantics identifier.Semantics) bool {
	for _, constraint := range database.Constraints {
		if constraint.Type == "PRIMARY KEY" && keyOutgrowsTheColumnFlag(constraint) &&
			newQualifiedTableIdentity(constraint.QualifiedTableName(), semantics) == identity {
			return true
		}
	}
	return false
}

// columnKeyDiffersFromLive reports a column's own primary key that is not the key
// the live table holds, on a dialect whose plan has no statement for the column's
// flag; see [ptah.run/core/platform/descriptor.Comparison.ColumnPrimaryKeyIsTheTablesKey].
// A key the table already holds stays a flag on its column, where the comparison
// has nothing to do. A column the plan adds takes its key in its own ADD COLUMN.
func columnKeyDiffersFromLive(
	table schemamodel.Table,
	fields []schemamodel.Field,
	database *catalog.Database,
	identity tableIdentity,
	dialect string,
	semantics identifier.Semantics,
) bool {
	if !comparisonOf(dialect).ColumnPrimaryKeyIsTheTablesKey {
		return false
	}
	declared := columnPrimaryKey(table, fields)
	return len(declared) > 0 && liveTableHoldsColumns(database, identity, declared, semantics) &&
		!columnSetsMatch(declared, livePrimaryKeyColumns(database, identity, semantics), semantics)
}

// liveTableHoldsColumns reports whether the live table has every column of columns.
func liveTableHoldsColumns(database *catalog.Database, identity tableIdentity, columns []string, semantics identifier.Semantics) bool {
	held := make(map[string]bool)
	for _, table := range database.Tables {
		if newQualifiedTableIdentity(table.QualifiedName(), semantics) != identity {
			continue
		}
		for _, column := range table.Columns {
			held[semantics.ColumnIdentityKey(column.Name)] = true
		}
	}
	return !slices.ContainsFunc(columns, func(column string) bool { return !held[semantics.ColumnIdentityKey(column)] })
}

// columnPrimaryKey names the columns of table that declare themselves its
// primary key, in declaration order.
func columnPrimaryKey(table schemamodel.Table, fields []schemamodel.Field) []string {
	var columns []string
	for _, field := range fields {
		if field.StructName == table.StructName && field.Primary {
			columns = append(columns, field.Name)
		}
	}
	return columns
}

// livePrimaryKeyIsOnTheColumns reports that the live table already has exactly
// this primary key, recorded on its columns rather than as a constraint row.
//
// Both halves are required. A table whose read carries a PRIMARY KEY row is
// compared through that row, as every engine but Oracle does. A key on the
// columns that does not MATCH the declared one is a real change and has to be
// planned, so the column set is compared and not merely counted.
func livePrimaryKeyIsOnTheColumns(
	database *catalog.Database,
	identity tableIdentity,
	declared []string,
	semantics identifier.Semantics,
) bool {
	for _, constraint := range database.Constraints {
		if constraint.Type != "PRIMARY KEY" {
			continue
		}
		if newQualifiedTableIdentity(constraint.QualifiedTableName(), semantics) == identity {
			return false
		}
	}
	live := livePrimaryKeyColumns(database, identity, semantics)
	if len(live) == 0 {
		return false
	}
	return columnSetsMatch(declared, live, semantics)
}

// livePrimaryKeyColumns names the columns the read marked as this table's
// primary key.
func livePrimaryKeyColumns(
	database *catalog.Database,
	identity tableIdentity,
	semantics identifier.Semantics,
) []string {
	for _, table := range database.Tables {
		if newQualifiedTableIdentity(table.QualifiedName(), semantics) != identity {
			continue
		}
		columns := make([]string, 0, len(table.Columns))
		for _, column := range table.Columns {
			if column.IsPrimaryKey {
				columns = append(columns, column.Name)
			}
		}
		return columns
	}
	return nil
}

// columnSetsMatch compares two column lists under the target's identifier
// rules, which is what makes an upper-cased catalog and a lower-cased
// declaration one key.
func columnSetsMatch(declared, live []string, semantics identifier.Semantics) bool {
	if len(declared) != len(live) {
		return false
	}
	folded := make(map[string]int, len(live))
	for _, column := range live {
		folded[semantics.ColumnIdentityKey(column)]++
	}
	for _, column := range declared {
		key := semantics.ColumnIdentityKey(column)
		if folded[key] == 0 {
			return false
		}
		folded[key]--
	}
	return true
}

// tablePrimaryKeyConstraintName adopts the name the database already uses for
// this table's primary key, so the synthesized constraint compares equal to it
// instead of being reported as a rename. A table the database holds no key on
// takes the name it declares.
//
// The lookup normalizes both sides for the same reason the keys around it do:
// the database reports the schema as empty wherever the engine treats it as
// implicit, and the desired side carries it. Comparing the two spellings
// directly meant the lookup never matched and the name always came from the
// fallback below. That was invisible wherever the fallback happens to be right
// -- MySQL always names it PRIMARY, PostgreSQL usually names it <table>_pkey --
// and wrong the moment a schema names its primary key itself, which surfaced as
// dropping the real constraint and adding a differently named one
// (stokaro/ptah#1244).
func tablePrimaryKeyConstraintName(
	table schemamodel.Table,
	dbConstraints []catalog.Constraint,
	dialect string,
	semantics identifier.Semantics,
) string {
	wanted := newQualifiedTableIdentity(table.QualifiedName(), semantics)
	live, found := livePrimaryKey(dbConstraints, wanted, semantics)
	if declaresKeyName(table, dialect) {
		return table.PrimaryKeyName
	}
	if found {
		return live.Name
	}

	if name := comparisonOf(dialect).PrimaryKeyName; name != "" {
		return name
	}
	if table.PrimaryKeyName != "" {
		return table.PrimaryKeyName
	}
	return schemaprep.PrimaryKeyName(table.Name, dialect)
}

// declaresKeyName reports a primary key name the table declares, on a dialect that
// compares it with the live key's name. Without it a declared name over the columns
// the key holds reads as synced, and the two names stay apart for good. The name
// is the author's whatever it is: over a key the server named itself
// ([catalog.Constraint.GeneratedName]) it renames that key too, the name Ptah
// writes for a key nobody named included. Measured on SQL Server 2025, a schema
// declaring CONSTRAINT items_pkey over PK__items__3213E83F1435EC19 renames the
// key, and a later DROP CONSTRAINT items_pkey finds it. A key the declaration
// leaves unnamed takes the live key's name.
func declaresKeyName(table schemamodel.Table, dialect string) bool {
	return table.PrimaryKeyName != "" && comparisonOf(dialect).PrimaryKeyRenames
}

// addedPrimaryKeyNamed gives a primary key that replaces the live one the name
// its table declares. The comparison pairs the two under the live key's name, and
// the replacement is the one statement that can write the declared name. A
// dialect whose server names every primary key itself has nothing to write, and
// a table that declares no name keeps the live one.
func addedPrimaryKeyNamed(
	constraint schemamodel.Constraint,
	desired *schemamodel.Database,
	dialect string,
	semantics identifier.Semantics,
) schemamodel.Constraint {
	if !strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") || comparisonOf(dialect).PrimaryKeyName != "" {
		return constraint
	}
	identity := newQualifiedTableIdentity(constraint.Table, semantics)
	for _, table := range desired.Tables {
		if table.PrimaryKeyName != "" && newQualifiedTableIdentity(table.QualifiedName(), semantics) == identity {
			constraint.Name = table.PrimaryKeyName
			break
		}
	}
	return constraint
}

// addedPrimaryKeyPastHolders answers constraint, a key the plan adds to a
// table that holds none, with the name its unnamed declaration takes past the
// names the feature objects of desired and of database hold in the object
// namespace of its schema ([schemaprep.NameCreatedPrimaryKey]), as the key of
// a created table takes. Any other constraint, a key the declaration names,
// and a key whose derived name is free, are returned as they are.
func addedPrimaryKeyPastHolders(
	constraint schemamodel.Constraint,
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) schemamodel.Constraint {
	if !strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") || database == nil {
		return constraint
	}
	held := schemaprep.HeldIn(database, desired.FeatureCoverage, dialect)
	identity := newQualifiedTableIdentity(constraint.Table, semantics)
	for _, table := range desired.Tables {
		if newQualifiedTableIdentity(table.QualifiedName(), semantics) != identity {
			continue
		}
		if keyed, renamed := schemaprep.NameCreatedPrimaryKey(desired, table, dialect, held); renamed {
			constraint.Name = keyed.PrimaryKeyName
		}
		break
	}
	return constraint
}

// inheritReplacedPrimaryKey carries the layout of a table's held primary
// key when a declaration replaces it under another name.
func inheritReplacedPrimaryKey(
	constraint schemamodel.Constraint, current []catalog.Constraint, semantics identifier.Semantics, rules schemacomparison.Constraints,
) schemamodel.Constraint {
	if rules != nil && isPrimaryKey(constraint.Type) {
		table := newQualifiedTableIdentity(constraint.Table, semantics)
		if held, found := livePrimaryKey(current, table, semantics); found {
			return rules.Rebuild(constraint, held)
		}
	}
	return constraint
}

// livePrimaryKey answers the primary key the database holds on the table, and
// false where it holds none.
func livePrimaryKey(
	dbConstraints []catalog.Constraint,
	table tableIdentity,
	semantics identifier.Semantics,
) (catalog.Constraint, bool) {
	for _, constraint := range dbConstraints {
		if constraint.Type != "PRIMARY KEY" {
			continue
		}
		if newQualifiedTableIdentity(constraint.QualifiedTableName(), semantics) == table {
			return constraint, true
		}
	}
	return catalog.Constraint{}, false
}

// synthesizeFieldLevelForeignKeyConstraints turns each field-level `foreign=`
// annotation on an existing database column into a synthetic
// schemamodel.Constraint of type FOREIGN KEY so the standard [ConstraintsWithRules] diff
// path can compare it against the introspected FK from
// information_schema.referential_constraints. This is what makes on_delete /
// on_update drift on a pre-existing field-level FK observable (issue #189).
//
// The constraint name follows the user-provided `foreign_key_name=` value when
// set, otherwise it falls back to the conventional generated name from
// schemaprep.GenerateForeignKeyName ("fk_<table>_<column>"), which is the name
// the planner emits when it creates the FK, so the synthesized name lines up
// with whatever the reader sees on the DB side.
//
// Columns that do not yet exist in the database are deliberately skipped: those
// FKs ship inline as part of CREATE TABLE / ALTER TABLE ADD COLUMN, and emitting
// an ADD CONSTRAINT alongside would attempt to create the same constraint twice
// in the same migration. This mirrors synthesizeFieldLevelCheckConstraints
// exactly and is what keeps added-table generation untouched.
//
// Precedence: an explicit table-level constraint declared via
// `//ptah:schema:constraint` that happens to share the synthesized name
// wins — synthesis never clobbers it (see the guard in [ConstraintsWithRules]).
func synthesizeFieldLevelForeignKeyConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	semantics identifier.Semantics,
) []schemamodel.Constraint {
	if desired == nil || database == nil {
		return nil
	}

	dbColumns := make(map[tableMemberKey]struct{}, 16)
	for _, t := range database.Tables {
		for _, c := range t.Columns {
			dbColumns[newTableMemberKey(t.QualifiedName(), c.Name, semantics)] = struct{}{}
		}
	}

	// Iterate the fields that actually materialize on each concrete table,
	// not the raw parse result. A `foreign=` annotation declared on an
	// embedded inline-relation mixin (e.g. a TenantGroupAwareEntityID base
	// struct carrying tenant_id/group_id/created_by_user_id FKs) lives on the
	// mixin's StructName, which is NOT a table. Synthesizing against
	// f.StructName therefore produced a constraint targeting the Go struct
	// name (ALTER TABLE TenantGroupAwareEntityID ...) once per embedding host,
	// all collapsed onto the same bogus name (issue #197). Resolving via the
	// same CREATE-path embedded expansion that [TableColumnsWithSemantics] uses
	// gives one field per real host table with the host's StructName, so each
	// embedding table gets its own correctly-targeted FK.
	//
	// dedupe guards against a host that both declares a field directly and
	// inherits one of the same (table, constraint name) from a mixin.
	dedupe := make(map[tableMemberKey]struct{})
	var synthesized []schemamodel.Constraint
	for _, f := range resolveTableFields(desired) {
		if f.Foreign == "" {
			continue
		}
		// resolveTableFields only returns fields that belong to a real table,
		// tagged with that table's name. An empty tableName would mean the
		// field is not part of any table, so skip it rather than synthesize
		// against a struct name.
		tableName := f.qualifiedTableName
		if tableName == "" {
			continue
		}
		if _, exists := dbColumns[newTableMemberKey(tableName, f.Name, semantics)]; !exists {
			continue
		}
		name := f.ForeignKeyName
		derived := f.ForeignKeyNameDerived
		if name == "" {
			name = schemaprep.GenerateForeignKeyName(f.tableName, f.Name)
			derived = true
		}
		// Reuse the canonical generate-path parser so the synthesized table /
		// column always match exactly what the planner emits (issue #189
		// follow-up: a single source of truth removes the latent two-parser
		// divergence). A malformed foreign= reference yields nil and is skipped
		// rather than synthesizing a garbage constraint.
		fkRef := schemaprep.ParseForeignKeyReference(f.Foreign)
		if fkRef == nil {
			continue
		}
		dedupeKey := newTableMemberKey(tableName, name, semantics)
		if _, seen := dedupe[dedupeKey]; seen {
			continue
		}
		dedupe[dedupeKey] = struct{}{}
		synthesized = append(synthesized, schemamodel.Constraint{
			StructName:     f.StructName,
			Name:           name,
			NameDerived:    derived,
			Type:           "FOREIGN KEY",
			Table:          tableName,
			Columns:        []string{f.Name},
			ForeignTable:   fkRef.Table,
			ForeignColumn:  fkRef.Column,
			ForeignColumns: fkRef.ReferencedColumns(),
			OnDelete:       f.OnDelete,
			OnUpdate:       f.OnUpdate,
			// foreignKeyConstraintChanged compares the deferral, so a
			// synthesized constraint without it is unequal to every deferrable
			// key the catalog reports -- and a single-column foreign key is
			// ALWAYS synthesized, because a declaration carries it on the field
			// rather than as a constraint. It went unnoticed only while no
			// reader reported the property (stokaro/ptah#2202).
			Deferrable: f.Deferrable,
			Initially:  f.Initially,
			// The same holds for the MATCH type and enforcement, which a
			// column's foreign key carries on the field (stokaro/ptah#3853).
			Match:       f.ForeignKeyMatch,
			NotEnforced: f.ForeignKeyNotEnforced,
		})
	}
	return synthesized
}

// resolvedField is a schemamodel.Field paired with the concrete database table it
// materializes on. Fields declared directly on a table struct carry that
// table's name; fields contributed by an embedded inline / inline-relation
// mixin are expanded once per embedding host and carry the host table's name.
type resolvedField struct {
	schemamodel.Field
	tableName          string
	qualifiedTableName string
}

// resolveTableFields uses the shared generated-schema expansion and tags each
// resulting field with its concrete host table name. This keeps field-level
// synthesis aligned with CREATE and column-diff paths, so constraints target
// host tables rather than mixin struct names (issue #197).
//
// Only fields whose owning struct is a declared table are returned: a
// `foreign=` annotation on a mixin that is never embedded, or on a struct that
// is not a //ptah:schema:table, has no concrete table and must not be
// synthesized.
func resolveTableFields(desired *schemamodel.Database) []resolvedField {
	if desired == nil {
		return nil
	}

	fieldsFor := generatedschema.TableFields(desired)
	var resolved []resolvedField
	for _, table := range desired.Tables {
		for _, f := range fieldsFor(table) {
			resolved = append(resolved, resolvedField{Field: f, tableName: table.Name, qualifiedTableName: table.QualifiedName()})
		}
	}
	return resolved
}
