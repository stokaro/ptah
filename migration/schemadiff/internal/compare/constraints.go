package compare

import (
	"cmp"
	"slices"
	"sort"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintowner"
	"ptah.run/internal/exprkey"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablelookup"
)

// Constraints compares constraint definitions between generated and database schemas.
//
// This function identifies differences in common table constraints:
// CHECK, UNIQUE, PRIMARY KEY, and FOREIGN KEY. It compares constraints
// defined through Go struct annotations with constraints that exist in the database.
//
// # Constraint Types Supported
//
//   - CHECK: Table-level CHECK constraints for data validation
//   - UNIQUE: Table-level UNIQUE constraints spanning multiple columns
//   - PRIMARY KEY: Composite primary key constraints
//   - FOREIGN KEY: Table-level foreign key constraints
//
// # Comparison Logic
//
// The function performs constraint comparison by:
//  1. **Constraint Discovery**: Creates lookup maps for efficient constraint comparison
//  2. **Addition Detection**: Identifies constraints in generated schema but not in database
//  3. **Removal Detection**: Identifies constraints in database but not in generated schema
//
// # Database Schema Constraints
//
// The function currently focuses on constraints defined through schema annotations.
// Database-introspected constraints are not yet fully supported, so this function
// primarily detects constraint additions from the generated schema.
//
// # Example Usage
//
//	// Compare constraints between schemas
//	compare.Constraints(generated, database, diff)
//
//	// Check for constraint changes
//	if len(diff.ConstraintsAdded) > 0 {
//		log.Printf("Found %d new constraints to add", len(diff.ConstraintsAdded))
//	}
//
// # Parameters
//
//   - generated: Target schema parsed from Go struct annotations
//   - database: Current database schema from database introspection
//   - diff: Schema difference structure to populate with constraint changes
//
// # Limitations
//
//   - Database constraint introspection is not yet fully implemented
//   - Currently focuses on constraint additions from generated schema
//   - Constraint modifications are not yet detected
func Constraints(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff, opts *config.CompareOptions) {
	dialect := ""
	if opts != nil {
		dialect = opts.Dialect
	}
	ConstraintsWithSemantics(desired, current, diff, opts, identifier.ForDialect(dialect))
}

// ConstraintsWithSemantics is [Constraints] told which identifier rules the
// target actually has, rather than the offline defaults its dialect name
// implies. Table and index comparison already take the resolved rules; this
// entry point exists so constraint comparison stops being the one side that
// rebuilds them from the dialect string.
//
// The difference is not cosmetic on MySQL and MariaDB. A schema there is a
// database, so [identifier.ForDialect] cannot name the one that owns an
// unqualified table and returns an empty DefaultSchema; only a connection can
// supply it. Re-deriving the offline rules here discarded that value, the
// normalization in [tableMemberKey] became a no-op, and every constraint the
// database had was reported as removed -- the exact failure #1232 fixed on
// PostgreSQL and SQLite, still live on MySQL because it could never see a
// default schema (stokaro/ptah#1244).
func ConstraintsWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	opts *config.CompareOptions,
	semantics identifier.Semantics,
) {
	ConstraintsWithRules(desired, database, diff, opts, semantics, nil)
}

// ConstraintsWithRules compares constraints with the selected target's
// rules for settings beyond the common definitions.
func ConstraintsWithRules(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	opts *config.CompareOptions,
	semantics identifier.Semantics,
	rules schemacomparison.Constraints,
) {
	dialect := ""
	if opts != nil {
		dialect = opts.Dialect
	}
	genConstraints, dbConstraints := pairedConstraints(desired, database, dialect, checkExpressionsOf(opts), semantics)

	// Find added constraints (constraints in generated schema but not in database)
	for constraintKey, genConstraint := range genConstraints {
		if _, exists := dbConstraints[constraintKey]; !exists {
			genConstraint = addedPrimaryKeyPastHolders(genConstraint, desired, database, dialect, semantics)
			genConstraint = inheritReplacedPrimaryKey(genConstraint, database.Constraints, semantics, rules)
			diff.ConstraintsAdded = appendConstraintAddition(diff.ConstraintsAdded, genConstraint, semantics)
			diff.ConstraintsDisabled = appendAddedDisabled(diff.ConstraintsDisabled, genConstraint)
		}
	}

	// Find removed constraints (constraints in database but not in generated
	// schema). One in a schema the desired state does not describe stays.
	cov := removalCoverage(desired, semantics)
	for constraintKey, dbConstraint := range dbConstraints {
		if _, exists := genConstraints[constraintKey]; !exists && cov.PlansRemovalIn(dbConstraint.Schema) {
			if mariaDBColumnCheckChange(desired, database, diff, dbConstraint, nil, dialect, semantics) {
				continue
			}
			diff.ConstraintsRemoved = appendConstraintRemoval(diff.ConstraintsRemoved, dbConstraint, database.Constraints, semantics)
			diff.ForeignKeysRemovedWithTables = appendForeignKeyRemoval(diff.ForeignKeysRemovedWithTables, dbConstraint, semantics)
		}
	}

	renamed := renamedConstraints(genConstraints, dbConstraints, dialect, checkExpressionsOf(opts), semantics, rules)
	markRenamedConstraints(diff.ConstraintsAdded, renamed, dbConstraints, semantics)

	// Find modified constraints (constraints that exist in both but have different definitions)
	underRemovedKey := foreignKeysOverRemovedKeys(genConstraints, constraintsLessRenames(dbConstraints, renamed), database, diff, dialect, semantics, opts, rules)
	for constraintKey, genConstraint := range genConstraints {
		if dbConstraint, exists := dbConstraints[constraintKey]; exists {
			if constraintDefinitionsChanged(genConstraint, dbConstraint, dialect, semantics, opts, rules) || underRemovedKey[constraintKey] {
				if mariaDBColumnCheckChange(desired, database, diff, dbConstraint, &genConstraint, dialect, semantics) {
					continue
				}
				// For now, treat modified constraints as removed + added
				// In the future, we could add a ConstraintsModified field to SchemaDiff
				diff.ConstraintsRemoved = appendConstraintRemoval(diff.ConstraintsRemoved, dbConstraint, database.Constraints, semantics)
				diff.ForeignKeysRemovedWithTables = appendForeignKeyRemoval(diff.ForeignKeysRemovedWithTables, dbConstraint, semantics)
				genConstraint = rebuildConstraint(genConstraint, dbConstraint, rules)
				diff.ConstraintsAdded = appendConstraintAddition(diff.ConstraintsAdded, addedPrimaryKeyNamed(genConstraint, desired, dialect, semantics), semantics)
				diff.ConstraintsDisabled = appendAddedDisabled(diff.ConstraintsDisabled, genConstraint)
				continue
			}
			diff.Matched.Constraints++
			appendStateChange(diff, genConstraint, dbConstraint)
			recordServerNamedCheck(diff, genConstraint, dbConstraint, database, dialect, semantics)
		}
	}
	if comparisonOf(dialect).ColumnCheckDropByModify {
		slices.SortFunc(diff.TablesModified, func(a, b difftypes.TableDiff) int {
			return strings.Compare(a.TableName, b.TableName)
		})
	}
	countKeptTwins(diff.ConstraintsRemoved, database.Constraints)
	sortConstraintStates(diff.ConstraintsValidated)
	sortConstraintStates(diff.ConstraintsDisabled)

	// Sort for consistent output. One list per direction now, ordered by host
	// then name, so a plan lists its constraint work the same way whatever the
	// map iteration produced (stokaro/ptah#2315). Unnamed constraints share a
	// name, so their definitions order them.
	slices.SortFunc(diff.ConstraintsAdded, func(a, b difftypes.ConstraintAdditionInfo) int {
		return cmp.Or(
			strings.Compare(a.TableName, b.TableName),
			strings.Compare(a.Name, b.Name),
			strings.Compare(a.Type, b.Type),
			strings.Compare(a.CheckExpression, b.CheckExpression),
			slices.Compare(a.Columns, b.Columns),
			strings.Compare(a.ForeignTable, b.ForeignTable),
			slices.Compare(a.ForeignColumns, b.ForeignColumns),
		)
	})
	sort.Slice(diff.ConstraintsRemoved, func(i, j int) bool {
		a, b := diff.ConstraintsRemoved[i], diff.ConstraintsRemoved[j]
		if a.TableName != b.TableName {
			return a.TableName < b.TableName
		}
		return a.Name < b.Name
	})
	sort.Slice(diff.ForeignKeysRemovedWithTables, func(i, j int) bool {
		a, b := diff.ForeignKeysRemovedWithTables[i], diff.ForeignKeysRemovedWithTables[j]
		if a.TableName != b.TableName {
			return a.TableName < b.TableName
		}
		return a.Name < b.Name
	})
}

// pairedConstraints keys both sides' constraints the way the comparison pairs
// them: the desired side's declared constraints with the ones it synthesizes
// from columns and tables, and the database's constraints less the ones
// another representation owns. A key on both sides is one constraint.
//
// It is the one pairing, because the definitions and the comments of a
// constraint are compared by two functions that must agree on which database
// constraint a declaration is. checks are the server's spellings of the
// declared CHECKs, nil where nothing resolved them.
func pairedConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	checks map[string]config.CheckExpression,
	semantics identifier.Semantics,
) (genConstraints map[tableMemberKey]schemamodel.Constraint, dbConstraints map[tableMemberKey]catalog.Constraint) {
	// Create maps for detailed constraint comparison
	genConstraints = declaredAndCheckConstraints(desired, database, dialect, semantics)

	recordSynthesized(genConstraints, synthesizeTablePrimaryKeyConstraints(desired, database, dialect, semantics), dialect, semantics)

	// Synthesize table-level Constraint entries from field-level `foreign=`
	// annotations so on_delete / on_update drift on an existing field-level
	// FK participates in comparison (issue #189), mirroring the field-level
	// CHECK synthesis above. Only synthesized for columns that already exist
	// in the database — new tables/columns get their FK inline via CREATE
	// TABLE / ALTER TABLE ADD CONSTRAINT, so emitting an ADD CONSTRAINT here
	// would double-create it in the same migration step.
	//
	// Every database foreign key stays in the comparison and is paired by
	// name, whichever form declares its counterpart; see
	// [fieldLevelConstraints.has] for why none is excused by its column.
	recordSynthesized(genConstraints, synthesizeFieldLevelForeignKeyConstraints(desired, database, semantics), dialect, semantics)
	resolveReferencesInTheirTablesSchema(genConstraints, desired, dialect, semantics)

	dbConstraints = collectDatabaseConstraints(
		desired,
		database,
		genConstraints,
		dialect,
		semantics,
	)
	pairNumberedForeignKeys(genConstraints, dbConstraints, dialect, semantics)
	pairGeneratedNameForeignKeys(genConstraints, dbConstraints, semantics)
	pairGeneratedNameChecks(genConstraints, dbConstraints, database, dialect, checks, semantics)
	pairGeneratedNameUniques(genConstraints, dbConstraints, semantics)

	return genConstraints, dbConstraints
}

// resolveReferencesInTheirTablesSchema resolves the reference of each declared
// foreign key written without a schema against the declared tables, as the
// target reads it and the plan resolves it ([tablelookup.ResolveReference]).
// MySQL reads REFERENCES t of a table app.y as app.t. SQL Server and the
// PostgreSQL family read it along the session's search path, and the plan
// writes it as declared: a reference the default schema resolves stays as
// written and keys there, and one a later schema of the path resolves, such
// as dbo.u for a session whose default schema app holds no u, keys in that
// schema, where the server put the key (stokaro/ptah#7459). So does one the
// target reads as a table spelled otherwise, as SQL Server under a
// case-insensitive collation reads u as a declared U: the catalog records the
// key against U.
func resolveReferencesInTheirTablesSchema(
	constraints map[tableMemberKey]schemamodel.Constraint,
	desired *schemamodel.Database,
	dialect string,
	semantics identifier.Semantics,
) {
	scope := tablelookup.SessionScopeOf(dialect, semantics)
	for key, constraint := range constraints {
		if constraint.ForeignTable == "" || scope.BareInSession && !resolvedPastTheDefaultSchema(desired.Tables, constraint.ForeignTable, scope) &&
			!resolvedInAnotherSpelling(desired.Tables, constraint.ForeignTable, scope) {
			continue
		}
		index := slices.IndexFunc(desired.Tables, func(table schemamodel.Table) bool {
			return table.QualifiedName() == constraint.Table
		})
		if index < 0 {
			continue
		}
		constraint.ForeignTable = tablelookup.ResolveReference(desired.Tables, desired.Tables[index], constraint.ForeignTable, scope)
		constraints[key] = constraint
	}
}

// resolvedPastTheDefaultSchema reports a reference written without a schema
// that scope's search path resolves in another schema than the default one.
func resolvedPastTheDefaultSchema(tables []schemamodel.Table, reference string, scope tablelookup.Scope) bool {
	if strings.Contains(reference, ".") {
		return false
	}
	resolved := tablelookup.ResolveReference(tables, schemamodel.Table{}, reference, scope)
	schema, _, qualified := strings.Cut(resolved, ".")
	return qualified && schema != scope.DefaultSchema
}

// resolvedInAnotherSpelling reports a reference written without a schema that
// scope resolves to a declared table whose name is spelled otherwise, which
// a target that compares names without regard to case does
// ([tablelookup.Scope.CaseInsensitive]).
func resolvedInAnotherSpelling(tables []schemamodel.Table, reference string, scope tablelookup.Scope) bool {
	if strings.Contains(reference, ".") {
		return false
	}
	resolved := tablelookup.ResolveReference(tables, schemamodel.Table{}, reference, scope)
	_, name, qualified := strings.Cut(resolved, ".")
	if !qualified {
		name = resolved
	}
	return name != reference
}

// collectDatabaseConstraints keys the database's constraints by table and name,
// leaving out the ones another representation of the same object already owns.
//
// Two exclusions, and they are different in kind. A field-level constraint is
// carried by the column it belongs to, so the column's lifecycle creates and
// drops it; for a UNIQUE, [readColumnKeys] says which one that is. A UNIQUE constraint the desired state names as an *index* is the
// same catalog object as that index, so index comparison creates and drops it;
// see [uniqueConstraintOwnedByDeclaredIndex]. A desired state that names the
// object as a constraint keeps it here, which is why the hand-off asks about
// genConstraints first: a schema that declares both spellings of one name has
// its constraint honored rather than being handed to a pool that would then
// plan an ADD CONSTRAINT on top of the existing index.
func collectDatabaseConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dialect string,
	semantics identifier.Semantics,
) map[tableMemberKey]catalog.Constraint {
	declaredIndexes := generatedIndexIdentities(desired, semantics)
	ownedByColumns := readColumnKeys(desired, database, dialect, semantics).owned
	dbConstraints := make(map[tableMemberKey]catalog.Constraint, len(database.Constraints))
	fieldLevel := newFieldLevelConstraints(desired, semantics)
	for _, constraint := range database.Constraints {
		key := newCatalogConstraintKey(constraint, dialect, semantics)
		if _, owned := ownedByColumns[key]; owned {
			continue
		}
		_, declaredAsConstraint := genConstraints[key]
		// A partition's copy of its parent's constraint is the parent's to
		// change: `ALTER TABLE ... DROP CONSTRAINT` answers `cannot drop inherited
		// constraint`. One the desired state names is still paired, so a source
		// that spells a partition's constraints as its own plans no addition.
		if constraint.Inherited && !declaredAsConstraint {
			continue
		}
		// A primary key compared as the table's stays in the comparison though
		// its first column declares itself primary: a key over more columns than
		// that one is not the column's.
		if fieldLevel.has(constraint) && (!declaredAsConstraint || constraint.Type != "PRIMARY KEY") {
			continue
		}
		if !declaredAsConstraint &&
			uniqueConstraintOwnedByDeclaredIndex(
				constraint,
				dialect,
				declaredIndexes,
				semantics,
			) {
			continue
		}
		dbConstraints[key] = constraint
	}
	return dbConstraints
}

// appendConstraintRemoval records the table-qualified removal info for a
// database constraint that is being dropped (or modified, which is expressed as
// remove + add). Dialects that need the owning table and a type-specific drop
// syntax — MySQL/MariaDB FOREIGN KEY uses DROP FOREIGN KEY rather than DROP
// CONSTRAINT — read this parallel slice instead of the bare name list.
func appendConstraintRemoval(
	infos difftypes.ConstraintRemovals,
	dbConstraint catalog.Constraint,
	held []catalog.Constraint,
	semantics identifier.Semantics,
) difftypes.ConstraintRemovals {
	info := difftypes.ConstraintRemovalInfo{
		Name:          dbConstraint.Name,
		TableName:     dbConstraint.QualifiedTableName(),
		Type:          dbConstraint.Type,
		Columns:       slices.Clone(dbConstraint.ColumnNamesOrDefault()),
		Identity:      constraintIdentity(dbConstraint.QualifiedTableName(), dbConstraint.Name, semantics),
		GeneratedName: dbConstraint.GeneratedName,
	}
	if dbConstraint.GeneratedName && strings.EqualFold(dbConstraint.Type, "CHECK") && dbConstraint.CheckClause != nil {
		info.CheckExpression = *dbConstraint.CheckClause
		info.Deferrable, info.Initially = dbConstraint.Deferrable, dbConstraint.Initially
	}
	if dbConstraint.GeneratedName && strings.EqualFold(dbConstraint.Type, "FOREIGN KEY") {
		info.ForeignTable = dbConstraint.QualifiedForeignTableName()
	}
	if twins := generatedTwins(dbConstraint, held); len(twins) > 0 {
		info.TwinState, info.Disabled, info.NotValid = true, dbConstraint.Disabled, dbConstraint.NotValid
		info.Twins = len(twinsInState(dbConstraint, twins))
	}
	return append(infos, info)
}

// generatedTwins returns the constraints of held, the constraints the
// database holds, whose name the server chose on dbConstraint's table, of its
// kind and with the definition a removal finds it by: the CHECK's condition
// and deferral, or the foreign key's columns and the table it references. A
// removal of one of such twins finds it by its state as well.
func generatedTwins(dbConstraint catalog.Constraint, held []catalog.Constraint) []catalog.Constraint {
	if !dbConstraint.GeneratedName {
		return nil
	}
	check := strings.EqualFold(dbConstraint.Type, "CHECK")
	if !check && !strings.EqualFold(dbConstraint.Type, "FOREIGN KEY") {
		return nil
	}
	var twins []catalog.Constraint
	for _, other := range held {
		switch {
		case !other.GeneratedName || other.Name == dbConstraint.Name ||
			other.QualifiedTableName() != dbConstraint.QualifiedTableName() || !strings.EqualFold(other.Type, dbConstraint.Type):
		case check && (strings.TrimSpace(getStringValue(other.CheckClause)) != strings.TrimSpace(getStringValue(dbConstraint.CheckClause)) ||
			other.Deferrable != dbConstraint.Deferrable || !strings.EqualFold(other.Initially, dbConstraint.Initially)):
		case !check && (!slices.Equal(other.ColumnNamesOrDefault(), dbConstraint.ColumnNamesOrDefault()) ||
			other.QualifiedForeignTableName() != dbConstraint.QualifiedForeignTableName()):
		default:
			twins = append(twins, other)
		}
	}
	return twins
}

// twinsInState returns the twins of dbConstraint in its state, which a
// removal that finds it by its definition and state finds as well.
func twinsInState(dbConstraint catalog.Constraint, twins []catalog.Constraint) []catalog.Constraint {
	return slices.DeleteFunc(slices.Clone(twins), func(other catalog.Constraint) bool {
		return other.Disabled != dbConstraint.Disabled || other.NotValid != dbConstraint.NotValid
	})
}

// countKeptTwins sets TwinsKept on each removal that has twins: how many of
// the twins its lookup finds no removal of the plan drops. It runs once every
// removal is known, since a twin removed later in the comparison is not kept.
func countKeptTwins(removals difftypes.ConstraintRemovals, held []catalog.Constraint) {
	type member struct{ table, name string }
	removed := make(map[member]bool, len(removals))
	for _, removal := range removals {
		removed[member{removal.TableName, removal.Name}] = true
	}
	for i, removal := range removals {
		if removal.Twins == 0 {
			continue
		}
		at := slices.IndexFunc(held, func(constraint catalog.Constraint) bool {
			return constraint.QualifiedTableName() == removal.TableName && constraint.Name == removal.Name
		})
		if at < 0 {
			continue
		}
		for _, twin := range twinsInState(held[at], generatedTwins(held[at], held)) {
			if !removed[member{twin.QualifiedTableName(), twin.Name}] {
				removals[i].TwinsKept++
			}
		}
	}
}

func appendForeignKeyRemoval(
	infos []difftypes.ForeignKeyRemovalInfo,
	dbConstraint catalog.Constraint,
	semantics identifier.Semantics,
) []difftypes.ForeignKeyRemovalInfo {
	if !strings.EqualFold(dbConstraint.Type, "FOREIGN KEY") {
		return infos
	}
	return append(infos, difftypes.ForeignKeyRemovalInfo{
		Name:           dbConstraint.Name,
		TableName:      dbConstraint.QualifiedTableName(),
		Identity:       constraintIdentity(dbConstraint.QualifiedTableName(), dbConstraint.Name, semantics),
		Columns:        append([]string(nil), dbConstraint.ColumnNamesOrDefault()...),
		ForeignTable:   dbConstraint.QualifiedForeignTableName(),
		ForeignColumns: append([]string(nil), dbConstraint.ForeignColumnsOrDefault()...),
	})
}

// appendConstraintAddition records the table-qualified definition of a
// constraint that is being added (or modified, which is expressed as remove +
// add). The bare ConstraintsAdded name list cannot disambiguate a field-level
// FK whose name repeats across several tables — the canonical case being an
// embedded inline-relation mixin (e.g. fk_entity_tenant on every table that
// embeds a tenant-aware base struct, issue #197). Planners read this parallel
// slice to emit one correctly-targeted ALTER TABLE per real host table instead
// of re-deriving the table from a field's Go struct name (which, for a mixin,
// is not a table at all). For a unique-named constraint this carries exactly
// one entry and matches the previous field-scan behavior.
func appendConstraintAddition(
	infos difftypes.ConstraintAdditions,
	genConstraint schemamodel.Constraint,
	semantics identifier.Semantics,
) difftypes.ConstraintAdditions {
	return append(infos, difftypes.ConstraintAdditionInfo{
		Name:            genConstraint.Name,
		TableName:       genConstraint.Table,
		Type:            genConstraint.Type,
		Columns:         append([]string(nil), genConstraint.Columns...),
		IncludeColumns:  append([]string(nil), genConstraint.IncludeColumns...),
		NullsDistinct:   cloneBoolPtr(genConstraint.NullsDistinct),
		Comment:         genConstraint.Comment,
		CheckExpression: genConstraint.CheckExpression,
		UsingMethod:     genConstraint.UsingMethod,
		Facets:          genConstraint.Facets,
		ForeignTable:    genConstraint.ForeignTable,
		ForeignColumn:   genConstraint.ForeignColumn,
		ForeignColumns:  append([]string(nil), genConstraint.ForeignColumnsOrDefault()...),
		OnDelete:        genConstraint.OnDelete,
		OnUpdate:        genConstraint.OnUpdate,
		Deferrable:      genConstraint.Deferrable,
		Initially:       genConstraint.Initially,
		Match:           genConstraint.Match,
		NotEnforced:     genConstraint.NotEnforced,
		WithoutOverlaps: genConstraint.WithoutOverlaps,
		Period:          genConstraint.Period,
		NotValid:        genConstraint.NotValid,
		Identity:        constraintIdentity(genConstraint.Table, genConstraint.Name, semantics),
	})
}

// needsValidation reports whether the database holds NOT VALID, or
// disabled, a CHECK or foreign key the declaration holds validated. The other
// direction is no change: a declaration that allows NOT VALID is satisfied by
// a constraint the server has validated, and one it has not.
//
// A declaration that disables the constraint is satisfied by a disabled one,
// whatever its rows hold, and one the server holds enabled is planned disabled
// instead ([difftypes.SchemaDiff.ConstraintsDisabled]). A disabled constraint
// whose definition matches a declaration that does not disable it is planned
// enabled rather than replaced. Oracle answers ORA-02293 to
// ENABLE VALIDATE over a row the CHECK refuses and leaves it disabled, where a
// drop and an add commit apart and lose the constraint when the add fails.
func needsValidation(genConstraint schemamodel.Constraint, dbConstraint catalog.Constraint) bool {
	if genConstraint.NotValid || genConstraint.Disabled {
		return false
	}
	if dbConstraint.Disabled && (strings.EqualFold(dbConstraint.Type, "CHECK") || strings.EqualFold(dbConstraint.Type, "FOREIGN KEY")) {
		return true
	}
	return dbConstraint.NotValid
}

// appendStateChange appends what brings a matched constraint to the state the
// declaration gives it: the disable where the declaration disables one the
// server holds enabled, and otherwise the validation [needsValidation] names.
func appendStateChange(diff *difftypes.SchemaDiff, genConstraint schemamodel.Constraint, dbConstraint catalog.Constraint) {
	switch {
	case genConstraint.Disabled && !dbConstraint.Disabled:
		diff.ConstraintsDisabled = append(diff.ConstraintsDisabled, constraintValidation(dbConstraint))
	case needsValidation(genConstraint, dbConstraint):
		validation := constraintValidation(dbConstraint)
		validation.HeldDisabled = dbConstraint.Disabled
		diff.ConstraintsValidated = append(diff.ConstraintsValidated, validation)
	}
}

// sortConstraintStates orders validations or disables by table, then name.
func sortConstraintStates(entries []difftypes.ConstraintValidation) {
	slices.SortFunc(entries, func(a, b difftypes.ConstraintValidation) int {
		return cmp.Or(strings.Compare(a.TableName, b.TableName), strings.Compare(a.Name, b.Name))
	})
}

// appendAddedDisabled appends the disabling of genConstraint, which the diff
// adds, where the declaration disables it: the statement that adds a
// constraint checks every row, and a later one disables it.
func appendAddedDisabled(entries []difftypes.ConstraintValidation, genConstraint schemamodel.Constraint) []difftypes.ConstraintValidation {
	if !genConstraint.Disabled {
		return entries
	}
	return append(entries, difftypes.ConstraintValidation{TableName: genConstraint.Table, Name: genConstraint.Name})
}

// constraintValidation is the validation of dbConstraint. A constraint whose
// name the server chose carries its definition too, so the statement finds it
// in a database where the server chose another name.
func constraintValidation(dbConstraint catalog.Constraint) difftypes.ConstraintValidation {
	validation := difftypes.ConstraintValidation{TableName: dbConstraint.QualifiedTableName(), Name: dbConstraint.Name}
	if !dbConstraint.GeneratedName {
		return validation
	}
	validation.Type, validation.GeneratedName = dbConstraint.Type, true
	switch {
	case strings.EqualFold(dbConstraint.Type, "CHECK") && dbConstraint.CheckClause != nil:
		validation.CheckExpression = *dbConstraint.CheckClause
		validation.Deferrable, validation.Initially = dbConstraint.Deferrable, dbConstraint.Initially
	case strings.EqualFold(dbConstraint.Type, "FOREIGN KEY"):
		validation.Columns = slices.Clone(dbConstraint.ColumnNamesOrDefault())
		validation.ForeignTable = dbConstraint.QualifiedForeignTableName()
	}
	return validation
}

// constraintDefinitionsChanged compares constraint definitions between generated and database schemas
// to detect if a constraint needs to be recreated due to definition changes.
func constraintDefinitionsChanged(
	genConstraint schemamodel.Constraint,
	dbConstraint catalog.Constraint,
	dialect string,
	semantics identifier.Semantics,
	opts *config.CompareOptions,
	rules schemacomparison.Constraints,
) bool {
	// Basic constraint type comparison
	if genConstraint.Type != dbConstraint.Type || (rules != nil && rules.OptionsChanged(genConstraint, dbConstraint)) {
		return true
	}

	// Type-specific comparisons
	switch genConstraint.Type {
	case "CHECK":
		return checkConstraintChanged(genConstraint, dbConstraint, checkExpressionsOf(opts), dialect, semantics)
	case "UNIQUE":
		return uniqueConstraintChanged(genConstraint, dbConstraint, semantics)
	case "PRIMARY KEY":
		return primaryKeyConstraintChanged(genConstraint, dbConstraint, dialect, semantics)
	case "FOREIGN KEY":
		return foreignKeyConstraintChanged(genConstraint, dbConstraint, dialect, semantics)
	default:
		// For unknown constraint types, assume no change
		return false
	}
}

// primaryKeyConstraintChanged compares primary keys. The columns compare as
// the dialect resolves names: Oracle reports an unquoted `id` as ID, and
// compared as text, a key read back from Oracle 23 was dropped and added on
// every plan. The access method compares as any MySQL-family index's does,
// where the server keeps it; see [mysqlindex.MethodSatisfiedBy]. The settings
// owners keep on the key are theirs to compare.
func primaryKeyConstraintChanged(
	genConstraint schemamodel.Constraint,
	dbConstraint catalog.Constraint,
	dialect string,
	semantics identifier.Semantics,
) bool {
	if comparisonOf(dialect).ConstraintComments && genConstraint.Comment != dbConstraint.Comment {
		return true
	}
	return !sameColumnNames(semantics, genConstraint.Columns, dbConstraint.ColumnNamesOrDefault()) ||
		!stringSetsEqual(genConstraint.IncludeColumns, dbConstraint.IncludeColumns) ||
		deferralChanged(genConstraint, dbConstraint) ||
		temporalKeyChanged(genConstraint, dbConstraint, semantics) ||
		!mysqlindex.MethodSatisfiedBy(dialect, genConstraint.UsingMethod, getStringValue(dbConstraint.UsingMethod))
}

// declaredAndCheckConstraints collects the desired side's declared constraints
// and the CHECK constraints the comparison synthesizes, keyed as the comparison
// keys them. A declared constraint wins over a synthesized one with its name.
func declaredAndCheckConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) map[tableMemberKey]schemamodel.Constraint {
	constraints := make(map[tableMemberKey]schemamodel.Constraint)
	for _, constraint := range desired.Constraints {
		constraint, key := comparedDeclaredConstraint(constraint, desired.Tables, database, dialect, semantics)
		constraints[key] = constraint
	}

	// Synthesize table-level Constraint entries from field-level `check=`
	// annotations so they participate in drift comparison alongside table
	// constraints from `//ptah:schema:constraint`. Only synthesized for
	// columns that already exist in the database — new tables/columns get
	// their CHECK inline via CREATE TABLE / ALTER TABLE ADD COLUMN, and
	// double-emitting an ALTER TABLE ADD CONSTRAINT would fail because the
	// constraint is created in the same migration step.
	recordSynthesized(constraints, synthesizeFieldLevelCheckConstraints(desired, database, dialect, semantics), dialect, semantics)

	// Synthesize table-level Constraint entries from the table's own `checks`
	// list, which renders as a named CHECK. Without this the constraint the
	// render created is reported as one to drop on every run after the first
	// (stokaro/ptah#2590).
	recordSynthesized(constraints, synthesizeTableLevelCheckConstraints(desired, database, dialect, semantics), dialect, semantics)
	return constraints
}

// declaredConstraint returns a constraint the declaration states, with its
// table named the way the comparison names it, and the key it pairs by. The
// constraint comparison and the comment comparison both key a declared
// constraint through it, so the two cannot disagree about which constraint a
// declaration is.
func declaredConstraint(
	constraint schemamodel.Constraint, tables []schemamodel.Table, dialect string, semantics identifier.Semantics,
) (schemamodel.Constraint, tableMemberKey) {
	constraint.Table = constraintowner.TableName(constraint, tables)
	return constraint, newDeclaredConstraintKey(constraint, dialect, semantics)
}

// comparedDeclaredConstraint is [declaredConstraint] for a comparison with
// database on dialect. A declared primary key takes the name of the database's
// primary key where its own name cannot find it: always on MySQL and MariaDB,
// which call every primary key PRIMARY whatever the declaration says, and on
// any dialect when the declaration names none. Keyed by the declared name, the
// key the first apply built never meets its declaration, and every later apply
// plans it again (stokaro/ptah#3959).
//
// The constraint comparison and the comment comparison both key a declaration
// through it, so the two pair a declared key with the same database key.
func comparedDeclaredConstraint(
	constraint schemamodel.Constraint,
	tables []schemamodel.Table,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) (schemamodel.Constraint, tableMemberKey) {
	constraint, key := declaredConstraint(constraint, tables, dialect, semantics)
	if !strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") || database == nil {
		return constraint, key
	}
	if comparisonOf(dialect).PrimaryKeyName == "" && strings.TrimSpace(constraint.Name) != "" {
		return constraint, key
	}
	identity := newQualifiedTableIdentity(constraint.Table, semantics)
	live, found := livePrimaryKey(database.Constraints, identity, semantics)
	if !found {
		return constraint, key
	}
	constraint.Name = live.Name
	return constraint, newDeclaredConstraintKey(constraint, dialect, semantics)
}

// ComparedCheckConstraints returns every CHECK constraint the constraint
// comparison holds for the desired side against database on dialect: the
// declared ones, and the ones it synthesizes from a column's check and a
// table's checks list. They are ordered by table and name. A table CHECK
// desired leaves unnamed is returned under the name the comparison gives it
// ([schemaprep.AssignConstraintNamesBeside]), past the names the foreign keys
// take and the feature objects of database hold, whether or not the caller
// named it first: the resolver
// reads this set before the comparison names the CHECKs,
// and keys each answer by name. Read unnamed, SQL Server's CHECK (n > 0) on
// items is never asked about, and the comparison finds items_n_check, which
// the server holds as ([n]>(0)), changed on every plan.
//
// The resolver that asks the server to spell each CHECK reads this set, so the
// set it resolves is the set compared. The resolver read the declared
// constraints alone, and a column-level CHECK the server rewrites -- `kind IN
// ('plugin')`, stored by PostgreSQL 18.6 as `(kind = 'plugin'::text)` -- was
// never asked about and was dropped and re-added on every run
// (stokaro/ptah#3643).
func ComparedCheckConstraints(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) []schemamodel.Constraint {
	if desired == nil {
		return nil
	}
	var held schemaprep.HeldNamesBesideChecks
	if database != nil {
		held = schemaprep.HeldIn(database, desired.FeatureCoverage, dialect)
	}
	desired = schemaprep.AssignConstraintNamesBeside(desired, dialect, held)
	var checks []schemamodel.Constraint
	for _, constraint := range declaredAndCheckConstraints(desired, database, dialect, semantics) {
		if strings.EqualFold(constraint.Type, "CHECK") {
			checks = append(checks, constraint)
		}
	}
	slices.SortFunc(checks, func(a, b schemamodel.Constraint) int {
		return cmp.Or(
			strings.Compare(a.Table, b.Table),
			strings.Compare(a.Name, b.Name),
			strings.Compare(a.CheckExpression, b.CheckExpression),
		)
	})
	return checks
}

// checkConstraintChanged compares CHECK constraint definitions.
//
// A resolved entry answers it outright: the declaration was put through the
// same server that printed the catalog's form, so the two are compared as like
// with like. PostgreSQL stores a parse tree rather than the text it was given,
// and the textual normalizer below folds some of that rewrite and cannot fold
// the rest -- `price >= 0` comes back as `(price >= (0)::numeric)` and
// `score BETWEEN 1 AND 10` as two comparisons, so a check nobody had changed
// was dropped and re-added on every run (stokaro/ptah#2044).
//
// Without a resolver the old rule stands, which is right for the shapes it
// folds and declines the one it cannot.
func checkConstraintChanged(
	genConstraint schemamodel.Constraint,
	dbConstraint catalog.Constraint,
	checks map[string]config.CheckExpression,
	dialect string,
	semantics identifier.Semantics,
) bool {
	// A CHECK the server does not enforce is another constraint from one it
	// does. PostgreSQL 18.6 cannot change it in place (`cannot alter
	// enforceability of constraint`), so a difference is a drop and an add
	// (stokaro/ptah#3853).
	if genConstraint.NotEnforced != dbConstraint.NotEnforced {
		return true
	}
	// So is one the server checks at commit: Oracle fixes a CHECK's
	// deferrability when it creates it, and answers ORA-03049 to MODIFY
	// CONSTRAINT ... DEFERRABLE. A CHECK the server keeps disabled is the
	// same constraint, which needsValidation plans enabled in place.
	if deferralChanged(genConstraint, dbConstraint) {
		return true
	}
	dbClause := getStringValue(dbConstraint.CheckClause)
	if strings.TrimSpace(genConstraint.CheckExpression) == "" || strings.TrimSpace(dbClause) == "" {
		return false
	}
	if resolved, ok := resolvedCheckExpression(checks, genConstraint, semantics); ok {
		return resolved.Differs || !checkExpressionsAlike(resolved.Expression, dbClause, dialect)
	}
	if checkExpressionHasUnsupportedRewrite(genConstraint.CheckExpression, dbClause) {
		// PostgreSQL stores IN over a list as = ANY (ARRAY[...]). Read by the
		// dialect's operator precedence the two are compared, so a changed
		// list is planned. A pair it cannot read stays uncompared, and so does
		// one where a key holds a cast and the two are one list without the
		// casts: on a numeric or char(n) column the server casts each element,
		// (1)::numeric, 'a'::bpchar, which the declaration does not write.
		alike, decides := expressionsGrouped(genConstraint.CheckExpression, dbClause, dialect)
		return decides && !alike
	}
	return !checkExpressionsAlike(genConstraint.CheckExpression, dbClause, dialect)
}

// resolvedCheckExpression looks up the server's spelling of one declared
// check, or the target's decision on it, and reports whether there is one to
// use.
//
// A present key that is not Resolved is a declaration the server refused, and
// it falls back rather than being read as a difference: the refusal says
// nothing about whether the two expressions agree.
func resolvedCheckExpression(
	checks map[string]config.CheckExpression,
	constraint schemamodel.Constraint,
	semantics identifier.Semantics,
) (config.CheckExpression, bool) {
	resolved, ok := checks[exprkey.Check(semantics, constraint.Table, constraint.Name)]
	if !ok || !resolved.Resolved {
		return config.CheckExpression{}, false
	}
	return resolved, true
}

// checkExpressionsOf reads the resolved map out of the options, which may be
// nil on every offline path.
func checkExpressionsOf(opts *config.CompareOptions) map[string]config.CheckExpression {
	if opts == nil {
		return nil
	}
	return opts.CheckExpressions
}

// uniqueConstraintChanged compares UNIQUE constraint definitions. The columns
// compare as the dialect resolves names, for the reason
// primaryKeyConstraintChanged gives.
func uniqueConstraintChanged(
	genConstraint schemamodel.Constraint,
	dbConstraint catalog.Constraint,
	semantics identifier.Semantics,
) bool {
	// Reordering columns changes the leading keys of the backing index.
	return !sameColumnNames(semantics, genConstraint.Columns, dbConstraint.ColumnNamesOrDefault()) ||
		!stringSetsEqual(genConstraint.IncludeColumns, dbConstraint.IncludeColumns) ||
		!nullsDistinctEqual(genConstraint.NullsDistinct, dbConstraint.NullsDistinct) ||
		deferralChanged(genConstraint, dbConstraint) ||
		temporalKeyChanged(genConstraint, dbConstraint, semantics)
}

// temporalKeyChanged reports whether a declared and a database key differ in
// WITHOUT OVERLAPS, or in which column carries it. The server cannot change
// either in place, so a difference is a drop and an add, as it is for a
// deferral (stokaro/ptah#6330). The columns of a key compare as a set, which
// is right for a plain key and not for a temporal one: its last column is the
// period, so the same columns with another one last are another key.
func temporalKeyChanged(
	genConstraint schemamodel.Constraint,
	dbConstraint catalog.Constraint,
	semantics identifier.Semantics,
) bool {
	if genConstraint.WithoutOverlaps != dbConstraint.WithoutOverlaps {
		return true
	}
	if !genConstraint.WithoutOverlaps {
		return false
	}
	return !sameColumnNames(semantics, lastOf(genConstraint.Columns), lastOf(dbConstraint.ColumnNamesOrDefault()))
}

// lastOf answers the last element of columns as a list of its own, or none.
func lastOf(columns []string) []string {
	if len(columns) == 0 {
		return nil
	}
	return columns[len(columns)-1:]
}

// rebuildConstraint keeps the target's observed settings where the
// declaration asks for no change to them.
func rebuildConstraint(desired schemamodel.Constraint, current catalog.Constraint, rules schemacomparison.Constraints) schemamodel.Constraint {
	if rules != nil {
		return rules.Rebuild(desired, current)
	}
	return desired
}
