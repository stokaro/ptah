package schemadiff

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/core/schemaproperties"
	"ptah.run/core/schemavalidation"
	"ptah.run/core/selectext"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/clickhouserbac"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/foreignkeyscope"
	"ptah.run/internal/grantcover"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/membershipplan"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/mssqltypes"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/oraclecollation"
	"ptah.run/internal/pgreservedrole"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/publicgrantee"
	"ptah.run/internal/schemaprep"
	"ptah.run/migration/internal/identifiervalidation"
	"ptah.run/migration/internal/renameprojection"
	"ptah.run/migration/schemadiff/internal/compare"
)

// optionIdentifiers returns the identifier snapshot the options carry, or the
// zero value, which a projection normalizes to the target's static rules.
func optionIdentifiers(opts *config.CompareOptions) identifier.Semantics {
	if opts.IdentifierSemantics == nil {
		return identifier.Semantics{}
	}
	return *opts.IdentifierSemantics
}

// CompareWithOptions compares schema snapshots using the selected services and
// options. A nil options value selects config.DefaultCompareOptions. Inputs are
// not mutated. Invalid identifier snapshots and incomplete knowledge are errors.
// Nil schema inputs return ptaherr.ErrInvalidSchemaDiff; an empty schema must
// be supplied explicitly and retain the source's knowledge limits.
//
// This entry point does not check who a replaced object runs as. It leaves
// [difftypes.SchemaDiff.ConnectedAccount] nil, so neither the routine definer
// rule nor the planner's view definer rule runs, even over a catalog a live
// read produced. To refuse a MySQL-family routine or view whose replacement
// would make the connected account its definer, compare through
// [CompareWithDatabase] or [CompareWithDatabaseInfo].
func CompareWithOptions(ctx context.Context, desired *schemamodel.Database, current *catalog.Database, opts *config.CompareOptions, runtime schemapreparation.Runtime) (*difftypes.SchemaDiff, error) {
	return completeComparison(CompareReportingUndecidedAdditions(ctx, desired, current, opts, runtime))
}

// CompareReportingUndecidedAdditions returns the established changes and all
// undecided common or feature state. Diagnostics are separate from executable
// changes. A caller rendering a partial diff must also report its knowledge
// limits. Service errors and cancellation discard the complete result.
// Nil schemas are missing inputs, not empty declarations or catalogs.
//
// This entry point does not check who a replaced object runs as. It leaves
// [difftypes.SchemaDiff.ConnectedAccount] nil, so neither the routine definer
// rule nor the planner's view definer rule runs, even over a catalog a live
// read produced. To refuse a MySQL-family routine or view whose replacement
// would make the connected account its definer, compare through
// [CompareWithDatabase] or [CompareWithDatabaseInfo].
func CompareReportingUndecidedAdditions(
	ctx context.Context,
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
	runtime schemapreparation.Runtime,
) (*difftypes.SchemaDiff, Diagnostics, error) {
	return CompareReportingUndecidedAdditionsFor(ctx, desired, database, opts, capability.Capabilities{}, runtime)
}

// CompareReportingUndecidedAdditionsFor is [CompareReportingUndecidedAdditions]
// for a target whose capabilities the caller states without a connection, such
// as the server version an offline diff names or the server a dev database
// answers with: what a capability says the target can hold decides what the
// comparison plans, refuses or reports. The
// zero set takes the dialect's default preset, which is what
// CompareReportingUndecidedAdditions plans for. Like that entry point, it
// records no connected account.
func CompareReportingUndecidedAdditionsFor(
	ctx context.Context,
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
	caps capability.Capabilities,
	runtime schemapreparation.Runtime,
) (*difftypes.SchemaDiff, Diagnostics, error) {
	// No connection read how the server compares database and table names,
	// so a name that matches another only without regard to case is refused
	// rather than planned under either answer.
	var dialect, session string
	if opts != nil {
		dialect = opts.Dialect
		if opts.IdentifierSemantics != nil {
			session = opts.IdentifierSemantics.DefaultSchema
		}
	}
	desired, err := foldedNames(desired, database, dialect, session, catalog.NameFoldingUnknown)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	return compareReportingUndecidedAdditions(ctx, desired, database, opts, caps, 0, runtime, nil)
}

// optionSemantics are the identifier rules opts names, or the ones its dialect
// has by itself.
func optionSemantics(opts *config.CompareOptions) identifier.Semantics {
	if opts.IdentifierSemantics != nil {
		return opts.IdentifierSemantics.Normalize(opts.Dialect)
	}
	return identifier.ForDialect(opts.Dialect)
}

func compareDialectDeclarations(diff *difftypes.SchemaDiff, desired *schemamodel.Database, database *catalog.Database, dialect string, semantics identifier.Semantics) error {
	var err error
	defaultSchema := semantics.DefaultSchema
	diff.FullText, err = mssqlindex.Changes(desired, database, dialect, semantics)
	if err != nil {
		return err
	}
	if err := mssqlmode.Check(desired, database, dialect, semantics); err != nil {
		return err
	}
	if len(desired.DefinedTypes)+len(database.DefinedTypes) > 0 {
		if !mssqltypes.Enabled(dialect) {
			return fmt.Errorf("alias and table types are unsupported for %s", dialect)
		}
		diff.DefinedTypes, err = mssqltypes.Changes(desired.DefinedTypes, database, semantics, desired.NotDescribed)
		if err != nil {
			return err
		}
	}
	if len(desired.Dictionaries)+len(database.Dictionaries) > 0 {
		if !chdictionary.Enabled(dialect) {
			return fmt.Errorf("dictionary comparison is unsupported for %s", dialect)
		}
		if err := chdictionary.CheckTableNames(desired, database, defaultSchema); err != nil {
			return err
		}
		diff.Dictionaries, err = chdictionary.Changes(desired.Dictionaries, database, defaultSchema, desired.NotDescribed)
		if err != nil {
			return err
		}
	}
	countEngineMatches(diff, desired)
	return nil
}

func scopedDatabaseDeclarations(desired *schemamodel.Database, database *catalog.Database, opts *config.CompareOptions) *schemamodel.Database {
	if opts.ServerSchemas && comparisons.Get(opts.Dialect).KeepUndeclaredDatabases {
		return keepUndeclaredDatabases(desired, database)
	}
	return desired
}

// compareReportingUndecidedAdditions is [CompareReportingUndecidedAdditions]
// with the target's capabilities, which decide what the comparison can expect
// a read to report. Nil takes the dialect's default preset, which is all an
// offline comparison has; a live one passes what the server's version
// resolved to, because two releases of one engine can answer differently. A
// comparison that names no dialect has no target, so it assumes no target's
// capabilities, as it reads no target's identifier rules, descriptor facts or
// comparison rules.
// defaultIntSize is [catalog.ServerInfo.DefaultIntSize], 0 where no connection
// read it.
func compareReportingUndecidedAdditions(
	ctx context.Context,
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
	caps capability.Capabilities,
	defaultIntSize int,
	runtime schemapreparation.Runtime,
	session schemaext.ProbeSession,
) (*difftypes.SchemaDiff, Diagnostics, error) {
	if err := validateComparisonInputs(ctx, runtime, desired, database); err != nil {
		return nil, Diagnostics{}, err
	}
	opts, selected, err := selectedComparisonOptions(opts, runtime)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	desired = scopedDatabaseDeclarations(desired, database, opts)
	if err := refuseUnreadViews(database, opts.Dialect); err != nil {
		return nil, Diagnostics{}, err
	}
	// Before anything reads a definition: a password the server hides is not a
	// difference.
	database = chsecret.RevealIn(opts.Dialect, desired, database, optionSemantics(opts))
	caps = comparisonCapabilities(opts.Dialect, caps)
	// The rules the target gives the shared comparison; a comparison without
	// a target has none.
	var rules schemacomparison.Rules
	var authored *schemamodel.Database
	if opts.Dialect != "" {
		inputs, err := targetComparisonInputs(ctx, desired, database, opts, selected, caps, runtime, session)
		if err != nil {
			return nil, Diagnostics{}, err
		}
		desired, database, rules, authored = inputs.desired, inputs.current, inputs.rules, inputs.authored
	}

	diff := &difftypes.SchemaDiff{}
	identity, err := comparisonTableIdentities(desired, database, opts, selected)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	desired, database = identity.desired, identity.current
	identifierSemantics := identity.semantics
	diff.KeptTablesDeclared = identity.keptTables
	database, diff.Renames, err = prepareDeclaredRenames(desired, database, opts.Dialect, identifierSemantics, caps)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	if opts.IdentifierSemantics != nil {
		stored := identifierSemantics.Clone()
		diff.IdentifierSemantics = &stored
	}
	desired, database = normalizeInlineEnumsForCompare(desired, database, opts)
	desired, database = normalizeGeneratedColumnsForCompare(desired, database, opts)
	// A materialized view whose storage parameters the source cannot state
	// takes the ones the database holds, before anything reads the
	// declaration.
	desired = compare.HeldMaterializedViewOptions(desired, database, identifierSemantics)
	database, keptTables := compare.WithoutKeptTables(desired, database, opts.Dialect, identifierSemantics)
	// A table whose drop the selection blocks leaves the comparison with all
	// its parts before anything pairs them: the table preparation, the owned
	// features and every comparator below see the database without it.
	database, heldDatabases := compare.WithoutBlockedTables(desired, database, diff, opts.Dialect, identifierSemantics,
		compare.CoverageOf(desired, database).WithDefaultSchema(identifierSemantics.DefaultSchema))
	// A key the desired schema declares into a table an exclude selector left
	// out is compared as the key the server holds, not added again.
	database = compare.WithDeclaredKeysOutOfScope(desired, database, opts.Dialect, identifierSemantics)
	database = compare.WithIndexOwnedUniqueKeys(database, identifierSemantics, rules.Indexes)
	database = compare.WithOwnedSerialDefaults(desired, database, opts.Dialect, identifierSemantics)
	// The feature comparison runs before the index comparison, and reads a
	// renamed index under the name the plan gives it. The renames read the
	// index kinds the tables' preparation states, as the index comparison does.
	prepared, err := prepareComparisonTables(ctx, desired, database,
		func(tables map[objectidentity.Key]schemapreparation.Table) []difftypes.IndexRename {
			return compare.IndexRenames(desired, database, opts.Dialect, identifierSemantics, opts.IndexExpressions, caps, rules, tables)
		},
		opts.Dialect, identifierSemantics, caps, runtime)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	desired, diff.TablePreparation = prepared.desired, prepared.capture

	// What the source itself says about the owners' objects, before the
	// owners make an effective desired state of it: the grant comparison
	// reads it to tell an object the source leaves undescribed.
	authoredFeatures := schemaext.FeatureState{Objects: desired.FeatureObjects, Coverage: desired.FeatureCoverage}
	featureResult, desired, err := compareEffectiveFeatures(ctx, desired, prepared.owners, opts.Dialect, identifierSemantics, caps, prepared.parents, opts, runtime)
	if err != nil {
		return nil, Diagnostics{}, err
	}

	// What each side declined to describe travels with that side rather than
	// with the options, so every caller that builds options from scratch still
	// gets it. Putting it on the options is how an earlier attempt lost it:
	// four surfaces resolve a desired state independently, and one of them
	// built its compare options from a zero value (stokaro/ptah#1276).
	cov := compare.CoverageOf(desired, database).WithDefaultSchema(identifierSemantics.DefaultSchema)

	compareSchemaContainers(diff, desired, database, heldDatabases, cov, opts, identifierSemantics, rules)
	if err := compareDialectDeclarations(diff, desired, database, opts.Dialect, identifierSemantics); err != nil {
		// These declarations are checked locally. A rejected type or table
		// mode is a completed decision, not a provider failure.
		return nil, Diagnostics{}, &RefusalError{cause: err}
	}

	columnFacts, err := compare.ResolveColumnFacts(ctx, desired, database, opts.Dialect, identifierSemantics, caps, prepared.bySubject, rules)
	if err != nil {
		return nil, Diagnostics{}, err
	}

	// Compare tables and their column structures
	compare.TablesAndColumnsWithTableContext(
		desired,
		database,
		diff,
		opts.Dialect,
		identifierSemantics,
		cov,
		compare.TableContext{
			Prepared:             prepared.bySubject,
			Generated:            opts.GeneratedExpressions,
			Columns:              opts.ColumnSpellings,
			DefaultIntSize:       defaultIntSize,
			ColumnRules:          rules.Columns,
			OwnerColumns:         columnFacts,
			GeneratedExpressions: rules.GeneratedExpressions,
		},
		caps,
	)

	if err := attachFeatureChanges(diff, desired, database, comparisonChanges(featureResult), opts.Dialect, identifierSemantics, outlivingKinds(runtime, opts.Dialect),
		plannedChanges(runtime, opts.Dialect)); err != nil {
		return nil, Diagnostics{}, err
	}
	database, err = catalogForPartitionMoves(database, desired, diff, opts.Dialect, identifierSemantics)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	diff.SkippedFeatures = featureResult.Skipped
	diff.UnmanagedFeatures = slices.Concat(keptTables, diff.UnmanagedFeatures, featureResult.Unmanaged)
	slices.SortStableFunc(diff.UnmanagedFeatures, func(a, b schemaext.UnmanagedObject) int { return strings.Compare(a.Note(), b.Note()) })
	diff.FeatureCounts = featureResult.Counts
	compare.RebuiltTypeColumns(database, diff, opts.Dialect, identifierSemantics)

	// Compare enum type definitions and values. The semantics carry the
	// connection's default schema, without which an `enum` block's mandatory
	// `schema = schema.public` and the reader's blanked schema read as two
	// different types (stokaro/ptah#1276).
	compare.EnumsWithSemantics(desired, database, diff, identifierSemantics)
	compare.EnumConversions(desired, database, diff, opts.Dialect, identifierSemantics)

	// Compare database index definitions
	compare.IndexesWithSemantics(
		desired, database, diff, opts.Dialect, identifierSemantics, opts.IndexExpressions, caps, rules, prepared.bySubject,
	)

	// Compare PostgreSQL functions (PostgreSQL-specific feature)
	compare.FunctionsWithSemantics(desired, database, diff, opts.Dialect, identifierSemantics, opts.RoutineArguments, rules.Routines,
		routineCapabilities(caps, opts))
	compare.RoutinesInUse(diff, desired, database, comparisonChanges(featureResult), identifierSemantics)
	if err := attachRoutineChanges(diff, desired, database, comparisonChanges(featureResult), identifierSemantics); err != nil {
		return nil, Diagnostics{}, err
	}

	// Compare PostgreSQL standalone sequences (PostgreSQL-specific feature)
	compare.SequencesWithRules(desired, database, diff, cov, opts.Dialect, identifierSemantics, rules)
	compare.ColumnSequencesLeaving(database, diff, opts.Dialect, identifierSemantics)
	compare.ColumnSequencesArriving(database, diff, identifierSemantics)
	compare.OwnedDefaultSequences(database, diff, identifierSemantics)

	// Compare views, materialized views, and triggers
	compare.Features(desired, database, diff)
	if err := compareViewLikes(ctx, viewLikeComparison{desired: desired, database: database, diff: diff, opts: opts, semantics: identifierSemantics,
		caps: caps, rules: rules, changes: comparisonChanges(featureResult)}); err != nil {
		return nil, Diagnostics{}, err
	}
	// An index of a view whose query changes, where that change drops it.
	compare.IndexesOfChangedViews(desired, database, diff, opts.Dialect, identifierSemantics)
	// What a selector took out of the tables the read kept, for the same
	// target: a part out of scope survives a rewrite only if the plan carries
	// it.
	diff.CurrentTablesOutOfScope = slices.Clone(database.TablesOutOfScope)
	diff.CurrentOutOfScope = database.OutOfScope
	compare.TriggersWithSemanticsAndConditions(desired, database, diff, opts.Dialect, identifierSemantics, opts.TriggerConditions)

	// Compare RLS policies (PostgreSQL-specific feature)
	compare.RLSPoliciesWithSemantics(
		desired, database, diff, identifierSemantics, opts.Dialect, cov,
	)

	// Compare RLS enabled tables (PostgreSQL-specific feature)
	compare.RLSEnabledTablesWithSemantics(desired, database, diff, identifierSemantics, opts.Dialect)

	// Compare roles (PostgreSQL-specific feature)
	compare.Roles(desired, database, diff, identifierSemantics, cov)

	// Compare the membership of each role in another, where a planner plans
	// one.
	compare.RoleMemberships(desired, database, diff, identifierSemantics, caps)

	// Compare role privilege grants. A grant on an object an owner manages,
	// such as a YDB topic, rides the object: the source's silence about the
	// object is silence about its grants, and so is its silence about an
	// object the owner keeps.
	compare.GrantsWithOptions(clickhouserbac.ForComparison(opts.Dialect, desired), database, diff, identifierSemantics, compare.GrantOptions{
		Objects:           compare.OwnedObjects{Names: grantObjectNames(runtime), Desired: authoredFeatures, Effective: desired.FeatureObjects},
		DesiredComplete:   opts.DesiredGrantsComplete,
		DesiredRead:       opts.DesiredReadGrants,
		ReplayedPatterns:  opts.ReplayedGrantPatterns,
		ColumnsBySpelling: platform.ColumnPrivilegeIsBySpelling(opts.Dialect),
		// A revoke on a table the plan creates fails on a target where a
		// REVOKE on a table takes only a grant on that table.
		TableRevokesTakeOnlyTableGrants: platform.TableRevokeTakesOnlyTableGrants(opts.Dialect),
		// So does one on a routine the plan creates, where a REVOKE on a
		// routine takes only a grant on that routine.
		RoutineRevokesTakeOnlyRoutineGrants: platform.RoutineRevokeTakesOnlyRoutineGrants(opts.Dialect),
		AllPrivileges:                       targetAllPrivileges(opts.Dialect),
		Memberships:                         membershipplan.Read(desired, identifierSemantics, caps),
		RoutineNamesFold:                    routineNamesFold(opts.Dialect),
		RoutineKindsApart:                   routineKindsApart(opts.Dialect),
	})

	// Compare common table constraints (CHECK, UNIQUE, PRIMARY KEY, FOREIGN KEY).
	// A target that decides CHECK equivalence answers for the CHECKs of the
	// desired state compared here, which is the one its lowering produced.
	opts, err = withTargetCheckDecisions(ctx, opts, rules.Checks, session, desired, database, caps, identifierSemantics)
	if err != nil {
		return nil, Diagnostics{}, err
	}
	compare.ConstraintsWithRules(desired, database, diff, opts, identifierSemantics, rules.Constraints)
	if err := compare.CheckPrimaryKeyParts(desired, database, diff, opts.Dialect, identifierSemantics); err != nil {
		return nil, Diagnostics{}, err
	}
	compare.ForeignKeyBackingIndexesLeaving(desired, database, diff, rules.ForeignKeyIndexes, opts.Dialect, identifierSemantics)
	compare.ForeignKeyBackingIndexesTakenOver(desired, database, diff, rules.ForeignKeyIndexes, opts.Dialect, identifierSemantics)
	compare.ForeignKeyIndexesStaying(database, diff, opts.Dialect, identifierSemantics)
	compare.ForeignKeysTakingOverIndexes(database, diff, opts.Dialect, identifierSemantics)
	compare.ConstraintComments(desired, database, diff, opts, caps, identifierSemantics, rules.Constraints)

	// The declaration of every table those constraints name, for a target that
	// rebuilds a table to change one. It is filled here rather than beside the
	// other carries because it reads the constraint lists, which the call above
	// is what fills (stokaro/ptah#2315).
	diff.DeclaredConstraintHosts = constraintHostDeclarations(desired, diff, identifierSemantics)
	diff.ObservedConstraintHosts = constraintHostObservations(database, diff.DeclaredConstraintHosts, opts.Dialect, identifierSemantics)
	// What the read of the database declined to describe, for a target that
	// rebuilds a table and must not drop a setting nobody compared.
	diff.CurrentNotDescribed = database.NotDescribed
	// What a DROP of a view takes beside its definition, and what the server
	// gives the view the connected role creates in its place, for a plan that
	// drops a view and creates it again.
	diff.CurrentViewParts = database.ViewParts
	diff.CurrentCreationPrivileges = database.CreationPrivileges
	askForEnumOrder(diff, opts)
	diff.CurrentRemovalBlockers = boundForeignKeyBlockers(database.RemovalBlockers)
	// Where the read happened, for the statements YDB takes only with an
	// absolute path, and every grant and partial revoke it reported, for a
	// plan that recreates an object and must give it its grants back.
	diff.CurrentDatabasePath = database.DatabasePath
	diff.CurrentGrants = compare.CurrentGrants(database)
	diff.CurrentPartialRevokes = compare.CurrentPartialRevokes(database)
	// And what it found granted on routines, which the comparison does not
	// read, for a plan that replaces a routine whose DROP takes them.
	diff.CurrentRoutinePrivileges = database.RoutinePrivileges.Clone()

	// Comments on the objects that take theirs through a statement of its
	// own, compared only where the target stores and reports them.
	compare.ObjectComments(desired, database, diff, opts, caps, identifierSemantics)

	// Every comparator sorts its own lists after filtering them, but the
	// undecided additions arrive from several comparators, and the order inside
	// each one follows the map iteration that produced the planned list. A
	// diagnostic whose line order changes between two runs over the same inputs
	// is one nobody can diff, so they are ordered here.
	undecided := cov.UndecidedAdditions()
	slices.SortFunc(undecided, func(a, b coverage.Object) int {
		return cmp.Or(strings.Compare(string(a.Kind), string(b.Kind)), strings.Compare(a.Name, b.Name))
	})

	restoreAuthored(diff, authored)
	serverRoutineCalls(diff, desired, opts, identifierSemantics)

	if err := refuseComparisonChanges(ctx, runtime, opts.Dialect, identifierSemantics, caps, featureResult.Desired, database, diff); err != nil {
		return nil, Diagnostics{}, err
	}
	compare.RemovalDependencies(diff, database, opts.Dialect, identifierSemantics, cov)
	features := withoutDroppedRelationObjects(featureResult.Undecided, diff, outlivingKinds(runtime, opts.Dialect), identifierSemantics)
	return diff, Diagnostics{Common: undecided, Features: features}, nil
}

// refuseComparisonChanges checks interactions that only the complete diff
// can reveal, including bindings from kept objects to objects being dropped.
func refuseComparisonChanges(ctx context.Context, runtime any, target string, semantics identifier.Semantics, caps capability.Capabilities,
	desired schemaext.FeatureState, current *catalog.Database, diff *difftypes.SchemaDiff,
) error {
	if err := refuseCreatesBesideKeptNamesakes(diff, current, target, semantics); err != nil {
		return err
	}
	if err := refuseReservedChanges(ctx, runtime, target, semantics, desired, current, diff); err != nil {
		return err
	}
	if err := refuseDroppedBindings(ctx, runtime, target, semantics, caps, desired, diff); err != nil {
		return err
	}
	return renameprojection.RefuseRoundedValues(diff, semantics)
}

// boundForeignKeyBlockers carries SQL Server key bindings even when a change
// has no table operand. Providers supply table and column blockers through
// the observed table in their planning contract.
func boundForeignKeyBlockers(blockers []catalog.RemovalBlocker) []catalog.RemovalBlocker {
	var result []catalog.RemovalBlocker
	for _, blocker := range blockers {
		if blocker.Kind == catalog.RemovalBlockerForeignKey && blocker.Key != "" {
			result = append(result, blocker)
		}
	}
	return result
}

func normalizeInlineEnumsForCompare(
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
) (*schemamodel.Database, *catalog.Database) {
	if desired == nil || database == nil || opts == nil || !schemaprep.InlineEnumDialect(opts.Dialect) {
		return desired, database
	}

	normalizedGenerated := *desired
	normalizedGenerated.Enums = nil
	normalizedGenerated.Fields = schemaprep.LowerInlineEnums(desired.Fields, desired.Enums, opts.Dialect)

	normalizedDatabase := *database
	normalizedDatabase.Enums = nil

	return &normalizedGenerated, &normalizedDatabase
}

// normalizeGeneratedColumnsForCompare returns desired and database with each
// generated kind as the target creates it ([createdGeneratedKind]), so a
// declaration that leaves the kind to the target, or names it portably,
// compares equal to the column the target built. A catalog converted from a
// declaration ([catalog.Database.Predicted]) is read the same way, because it
// may state no kind, or STORED where the server reports MATERIALIZED. Without
// it a schema file compared with itself plans a change of kind for each such
// column. A catalog a server reported takes only the target's names for STORED
// and VIRTUAL: an empty kind there is what the read found, and filling it with
// the target's default would hide a column of another kind that the reader
// does not name.
func normalizeGeneratedColumnsForCompare(
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
) (*schemamodel.Database, *catalog.Database) {
	if desired == nil || opts == nil {
		return desired, database
	}

	facts := comparisons.Get(platform.NormalizeDialect(opts.Dialect))
	if facts.DefaultGeneratedKind == "" && facts.StoredGeneratedKind == "" && facts.VirtualGeneratedKind == "" {
		return desired, database
	}
	normalizedGenerated := *desired
	normalizedGenerated.Fields = append([]schemamodel.Field(nil), desired.Fields...)
	for i := range normalizedGenerated.Fields {
		field := &normalizedGenerated.Fields[i]
		field.GeneratedKind = createdGeneratedKind(field.GeneratedKind, field.GeneratedExpression != "", facts)
	}
	if database == nil {
		return &normalizedGenerated, database
	}
	normalizedDatabase := *database
	normalizedDatabase.Tables = slices.Clone(database.Tables)
	for t := range normalizedDatabase.Tables {
		table := &normalizedDatabase.Tables[t]
		table.Columns = slices.Clone(table.Columns)
		for c := range table.Columns {
			column := &table.Columns[c]
			generated := database.Predicted && column.GeneratedExpression != nil && strings.TrimSpace(*column.GeneratedExpression) != ""
			column.GeneratedKind = createdGeneratedKind(column.GeneratedKind, generated, facts)
		}
	}
	return &normalizedGenerated, &normalizedDatabase
}

// createdGeneratedKind is the generated kind the server creates for a column
// stated with kind, as facts state it: the target's default for a generated
// column, one that holds an expression, stated without a kind, and the
// target's own name for STORED or VIRTUAL. Any other kind is the stated one.
func createdGeneratedKind(kind string, generated bool, facts descriptor.Comparison) string {
	switch upper := strings.ToUpper(strings.TrimSpace(kind)); {
	case upper == "" && generated && facts.DefaultGeneratedKind != "":
		return facts.DefaultGeneratedKind
	case upper == "STORED" && facts.StoredGeneratedKind != "":
		return facts.StoredGeneratedKind
	case upper == "VIRTUAL" && facts.VirtualGeneratedKind != "":
		return facts.VirtualGeneratedKind
	default:
		return kind
	}
}

// comparisons holds what each descriptor of the process registry states about
// comparing. A comparison asks it several questions per run, and copying the
// whole descriptor through platform.Lookup for each costs more than the
// questions do. The answers are shared, so a caller must not modify one.
var comparisons = descriptortable.New(func(described descriptor.Dialect) descriptor.Comparison {
	return described.Comparison
})

// validateDeclaredBeforeComparison applies every refusal a declaration must
// meet before anything is compared, and returns nil when there is nothing to
// validate.
func validateDeclaredBeforeComparison(
	desired *schemamodel.Database,
	database *catalog.Database,
	info catalog.ServerInfo,
) error {
	if desired == nil {
		return nil
	}
	if err := validateComparedTables(desired, info); err != nil {
		return err
	}
	if err := pgreservedrole.ValidateDeclared(info.Dialect, desired.Roles); err != nil {
		return err
	}
	if err := validateResolvedRoles(desired, database); err != nil {
		return err
	}
	// An owner declared for an object of a kind the target does not manage
	// the owner of is refused, so it is never compared, planned or dropped.
	if err := objectowner.ValidateDeclared(info.Dialect, desired); err != nil {
		return err
	}
	// On a target where the grant option belongs to the grantee at the whole
	// object, two declarations disagreeing on it for the same role and object
	// would plan a REVOKE and a GRANT that undo each other forever. Refuse the
	// pair here, before anything is compared (stokaro/ptah-operator#481).
	if err := schemamodel.ValidateGrantOptionConsistency(desired, info.Dialect); err != nil {
		return err
	}
	// So would one column granted under two spellings, where the target takes
	// them for one column.
	if err := schemamodel.ValidateGrantColumnSpellings(desired, info.Dialect); err != nil {
		return err
	}
	// The same ClickHouse refusals the renderer applies, at the other entry
	// point a declaration reaches before a server does. The empty default
	// database matches the renderer's, so one set of declarations cannot be
	// accepted by a comparison and refused by a render (stokaro/ptah#1025).
	if err := clickhouserbac.ValidateDeclared(
		info.Dialect, desired.Roles, desired.Grants, "",
	); err != nil {
		return err
	}
	// A live partial revoke narrows a managed role's effective privileges
	// in a way no declaration can express, so the comparison would find
	// nothing to plan and report convergence. Refuse instead, here, where
	// an error can still travel.
	if err := clickhouserbac.ValidateLive(info.Dialect, desired, database); err != nil {
		return err
	}
	// A grant to PUBLIC on a target where PUBLIC names only a role fails once
	// the plan runs, unless such a role exists; refuse it before planning.
	// It goes first: the revoke refusal below reads PUBLIC as every account.
	if err := publicgrantee.Validate(info.Dialect, desired, database); err != nil {
		return err
	}
	// So does a declared revoke on a table that a grant on the table's
	// database or on every table keeps, held by the grantee, by PUBLIC or by a
	// role either holds, where a REVOKE on a table takes only a grant on that
	// table: the plan would find nothing under the table's name to take, or
	// fail on a table it creates. The memberships that pass a grant on are the
	// ones the plan keeps or grants, as the comparison plans them.
	caps := comparisonCapabilities(info.Dialect, info.Capabilities)
	semantics := info.IdentifierSemantics.Normalize(info.Dialect)
	if err := grantcover.Validate(info.Dialect, desired, database, grantcover.Target{
		AllPrivileges: targetAllPrivileges(info.Dialect), Semantics: semantics, Memberships: membershipplan.Read(desired, semantics, caps),
	}); err != nil {
		return err
	}
	if err := pgsystemschema.ValidateDeclaredPostgresSystemSchemas(
		info.Dialect,
		desired.Schemas,
	); err != nil {
		return err
	}
	// Oracle commits each DDL statement, so a collation it refuses partway
	// through a plan leaves the statements before it applied: a name it does
	// not know, or a DESC key part over a collated column.
	if err := oraclecollation.RefuseDeclared(info.Dialect, desired, database, info.CollationNames); err != nil {
		return err
	}
	return validateKeysIntoComparedSchemas(desired, database, info.Dialect, info.Schema)
}

func validateComparedTables(desired *schemamodel.Database, info catalog.ServerInfo) error {
	if err := schemamodel.ValidateFieldHosts(desired); err != nil {
		return err
	}
	if err := schemaprep.ValidateColumnTypes(desired, info.Dialect); err != nil {
		return err
	}
	if err := validateUnqualifiedNames(desired, info); err != nil {
		return err
	}
	// The server's own default schema, where a bare table name lands: a
	// search path set to another schema makes `accounts` and
	// `public.accounts` two tables, and the static default would call them one.
	names := info.IdentifierSemantics.Normalize(info.Dialect)
	if err := schemaprep.ValidateTableSpellings(desired, names.DefaultSchema); err != nil {
		return err
	}
	// Read for the dialect the server answered with, so a MariaDB server
	// keeps a CHECK name per table where a MySQL server keeps it per schema.
	// A plan holding both names fails at the second CHECK, partway through an
	// apply, and a compatibility diff would probe them on its dev database.
	if err := schemaprep.ValidateCheckNamesAs(desired, info.Dialect, names); err != nil {
		return err
	}
	// A primary key name the server's grammar has no place for would be
	// dropped by the plan's CREATE TABLE, whichever source produced the
	// desired state: a schema file, --schema-cmd or an external schema.
	if err := schemaprep.ValidatePrimaryKeyNames(desired, info.Dialect); err != nil {
		return err
	}
	// A constraint naming a table the desired state does not declare would
	// be planned as an ALTER TABLE of that table, which the server refuses
	// partway through an apply, after the statements before it have run. The
	// render refuses the same constraints by the same predicate.
	if err := schemaprep.ValidateConstraintTables(desired); err != nil {
		return err
	}
	// So does a second key over one column list, where the server holds one.
	return schemaprep.ValidateKeyColumnLists(desired, info.Dialect)
}

// validateKeysIntoComparedSchemas refuses a foreign key into a schema the
// desired schema holds nothing of, when the database it is compared with holds
// that schema.
//
// The renderer writes such a key as declared, because a description of one
// schema cannot hold a table of another. A comparison is the exception: when
// the database read covers the other schema, the desired schema saying nothing
// of it asks for everything there to be dropped, the referenced table
// included, and the plan would drop a table while adding a key into it. So the
// key is refused as the renderer refuses a reference to a table the
// description does not hold. Measured on PostgreSQL 18.6: `schema apply` of a
// file declaring only public's tables, against a URL covering every schema,
// planned `ALTER TABLE "crm"."customers" DROP CONSTRAINT IF EXISTS
// "customers_pkey"`, and the server refused it with SQLSTATE 2BP01
// (stokaro/ptah#3906).
//
// A key into current, the schema the connection resolves an unqualified name
// in, names a table of the description however the schema is spelled: on
// Oracle, read as the account APP, `app.t1`, `APP.T1` and `"APP".T1` are each
// the declared T1. Such a key is accepted when the description declares the
// table and refused when it does not, since the plan would drop the table the
// key reads; measured on Oracle 23.26, the plan dropped T1 and the server
// refused the drop with ORA-02449. Schema names compare as the dialect compares
// them, so a key into `CRM.customers` is a key into a held crm on Oracle.
//
// A key into a table an exclude selector took out of the read is accepted
// either way: the table stays on the server and the plan never drops it, so the
// key is planned as declared (stokaro/ptah#6773).
func validateKeysIntoComparedSchemas(desired *schemamodel.Database, database *catalog.Database, dialect, current string) error {
	if database == nil {
		return nil
	}
	semantics := identifier.ForDialect(dialect)
	own := ""
	if current != "" {
		own = foreignkeyscope.StoredSchemaKey(semantics, dialect, current)
	}
	held := make(map[string]bool, len(database.Schemas)+len(database.Tables))
	for _, schema := range database.Schemas {
		held[foreignkeyscope.StoredSchemaKey(semantics, dialect, schema.Name)] = true
	}
	for _, table := range database.Tables {
		held[foreignkeyscope.StoredSchemaKey(semantics, dialect, table.Schema)] = true
	}
	for _, reference := range foreignkeyscope.References(*desired) {
		if foreignkeyscope.IntoTableOf(dialect, reference.Table, current, database.TablesOutOfScope) {
			continue
		}
		into, declared := foreignkeyscope.IntoSchema(*desired, semantics, reference.Table, own)
		if into && !declared {
			return &ptaherr.RenderError{
				Dialect: dialect,
				Err:     ptaherr.ErrInvalidSchemaDiff,
				Message: fmt.Sprintf(
					"invalid foreign key: %s references unknown table %q: %q is the schema of the database compared, "+
						"and the desired schema declares no such table there",
					reference.Declaration, reference.Table, current,
				),
			}
		}
		if into {
			continue
		}
		schema, outside := foreignkeyscope.Outside(*desired, dialect, reference.Table, current)
		if outside && held[foreignkeyscope.ReferencedSchemaKey(semantics, reference.Table)] {
			return &ptaherr.RenderError{
				Dialect: dialect,
				Err:     ptaherr.ErrInvalidSchemaDiff,
				Message: fmt.Sprintf(
					"invalid foreign key: %s references unknown table %q: the database compared holds schema %q "+
						"and the desired schema declares nothing of it",
					reference.Declaration, reference.Table, schema,
				),
			}
		}
	}
	return nil
}

// ValidateDesiredSchema refuses a desired schema this target cannot be planned
// against, before anything is compared.
//
// A target whose engine offers no validation service returns an error
// wrapping [schemavalidation.ErrNoService] once the identifier checks pass.
// A caller that goes on without the engine's check says so; the comparison
// entry points record it in [difftypes.SchemaDiff.UnvalidatedTarget].
//
// Identifier validation and selected target validation need the whole
// declaration rather than a set of changes. Identifier validation checks an
// index name used twice, a foreign key whose referenced columns are not unique,
// two names one collation folds together. The selected validator answers
// whether this target can host what the document declares. A
// plan reads only the diff, so neither can run there: a conflict between two
// unchanged tables is invisible to a change set that names neither
// (stokaro/ptah#2315).
//
// Adapters that compare documents without database-aware comparison can call
// this validation explicitly. It uses the same selected service as comparison.
//
// The built-in validator shares checks with schema rendering. The comparison
// invokes the selected service before the diff reaches the planner, so a target
// refusal prevents planning even when no changed object exposes the conflict.
func ValidateDesiredSchema(ctx context.Context, service schemavalidation.Runtime, desired *schemamodel.Database, info catalog.ServerInfo) error {
	if err := schemaext.RequireRuntime(ctx, service); err != nil {
		return err
	}
	if desired == nil {
		return fmt.Errorf("%w: cannot validate a nil database schema", ptaherr.ErrInvalidSchemaDiff)
	}
	// Both projections are idempotent, so a caller that already applied them
	// gets the same schema back. A declaration this dialect was not given is
	// not part of its desired state, and a foreign key without a name is one
	// the plan would name the same way.
	selected, err := service.ResolveTarget(info.Dialect)
	if err != nil {
		return err
	}
	info.Dialect = selected.Name()
	scoped, err := schemamodel.ScopeToTarget(desired, selected)
	if err != nil {
		return err
	}
	scoped = schemaprep.AssignDefaultConstraintNames(scoped, info.Dialect)
	if err := identifiervalidation.ValidateTarget(
		scoped,
		info.Dialect,
		info.IdentifierSemantics.Normalize(info.Dialect),
	); err != nil {
		return &RefusalError{cause: err}
	}
	caps := comparisonCapabilities(info.Dialect, info.Capabilities)
	// A column does not carry the schema of the user type it names, only the
	// declaration does (stokaro/ptah#1138).
	target := selected.Name()
	result, err := schemavalidation.Validate(ctx, service, schemavalidation.Request{
		Target: target, Capabilities: caps, Identifiers: sessionIdentifiers(info),
		Schema: schemaprep.QualifyDeclaredUserTypes(scoped, info.Dialect),
	})
	if err != nil {
		return err
	}
	return result.Err(target)
}

// sessionIdentifiers is the identifier rules a validation of the desired
// state reads for the session info describes: the rules [identifier.Semantics.Normalize]
// keeps, with the session's default schema, search path and catalog
// collation, which say how the server reads a reference written without a
// schema. Before the comparison asks the server about the names it compares,
// a SQL Server session's rules hold no resolved names, so Normalize takes the
// dialect's offline rules, whose default schema is dbo; a user whose default
// schema is app reads REFERENCES u as app.u where app holds u, and a
// validation by the offline rules refuses it.
func sessionIdentifiers(info catalog.ServerInfo) identifier.Semantics {
	identifiers := info.IdentifierSemantics.Normalize(info.Dialect)
	identifiers.DefaultSchema = cmp.Or(info.IdentifierSemantics.DefaultSchema, identifiers.DefaultSchema)
	identifiers.SearchPath = slices.Clone(info.IdentifierSemantics.SearchPath)
	identifiers.CatalogCollation = cmp.Or(identifiers.CatalogCollation, info.IdentifierSemantics.CatalogCollation)
	return identifiers
}

// comparesServerDatabases reports whether a comparison of a whole server of
// dialect compares the server's databases, as the dialect's descriptor states.
func comparesServerDatabases(dialect string) bool {
	return comparisons.Get(dialect).ServerDatabases
}

// serverRoutineCalls qualifies the routine calls of the views diff creates or
// replaces where the comparison is of a whole server, whose plan runs with no
// database selected; see [compare.ServerRoutineCalls]. It runs after
// [restoreAuthored], which puts back the body as declared.
func serverRoutineCalls(diff *difftypes.SchemaDiff, desired *schemamodel.Database, opts *config.CompareOptions, semantics identifier.Semantics) {
	if opts.ServerSchemas && comparesServerDatabases(opts.Dialect) {
		compare.ServerRoutineCalls(diff, desired, opts.Dialect, semantics)
	}
}

// compareSchemaContainers compares whole-server databases, or the attributes
// of the one database a connection selected, before their contents, then adds declared schemas or namespaces as the target's rules
// require. A database drop that would remove an object the selection left out,
// or a table in heldDatabases, is recorded as blocked rather than planned.
func compareSchemaContainers(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	database *catalog.Database,
	heldDatabases compare.HeldDatabases,
	cov compare.Coverage,
	opts *config.CompareOptions,
	semantics identifier.Semantics,
	rules schemacomparison.Rules,
) {
	switch {
	case !comparesServerDatabases(opts.Dialect):
	case opts.ServerSchemas:
		compare.ServerSchemas(diff, desired, database, opts.Dialect, semantics, cov, heldDatabases)
	default:
		compare.CurrentDatabase(diff, desired, database, opts.Dialect, semantics)
	}
	compare.DatabaseEngines(diff, desired, database, opts.Dialect, semantics)
	if comparisons.Get(opts.Dialect).DeclaredSchemas {
		compare.DeclaredSchemas(diff, desired, database.Schemas, cov, semantics)
		return
	}
	if rules.Namespaces {
		compare.DeclaredNamespaces(diff, desired, database.Schemas, cov, semantics)
	}
}

// targetInputs are what a comparison for a selected target compares: both
// sides scoped to the target, the desired side's source properties decoded,
// its default foreign key names assigned and lowered by the target, and the
// rules the target gives the shared comparison.
type targetInputs struct {
	desired *schemamodel.Database
	current *catalog.Database
	rules   schemacomparison.Rules
	// authored is the desired schema before the target spelled its common
	// objects, which the diff carries; see restoreAuthored.
	authored *schemamodel.Database
}

// desiredSpeller is the runtime of a target that spells the values of the
// desired schema's common objects as its reader reports them, for the
// comparison alone; see [ptah.run/engine.Target.Spelling].
type desiredSpeller interface {
	SpellDesired(context.Context, schemapreparation.LoweringRequest) (*schemamodel.Database, error)
}

// selectionRuntime is a runtime that knows its owners' scope selections,
// which say how a grant names an object an owner manages.
// *ptah.run/engine.Runtime is one.
type selectionRuntime interface {
	Selections() selectext.Set
}

// targetAllPrivileges is what the privilege keyword ALL grants on each object
// kind of dialect, as its descriptor states it. A dialect no descriptor claims,
// such as the empty one of a comparison of two files, states no list.
func targetAllPrivileges(dialect string) descriptor.AllPrivileges {
	return allPrivileges.Get(dialect)
}

var allPrivileges = descriptortable.New(func(described descriptor.Dialect) descriptor.AllPrivileges {
	return described.AllPrivileges
})

// routineNamesFold reports whether dialect compares a routine name without
// case; see [descriptor.Comparison.RoutineNamesFold].
func routineNamesFold(dialect string) bool {
	return comparisons.Get(dialect).RoutineNamesFold
}

// routineKindsApart reports whether dialect holds a function and a procedure
// of one name as two routines, which its grants name by kind and name alone;
// see [descriptor.StatementGrammar.RoutineGrantsByName].
func routineKindsApart(dialect string) bool {
	return routineGrantsByName.Get(dialect)
}

var routineGrantsByName = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Grammar.Statements.RoutineGrantsByName
})

// grantObjectNames reads the owner's object a grant names through the
// selections of runtime, and names none for a runtime without them.
func grantObjectNames(runtime schemapreparation.Runtime) compare.GrantObjects {
	selecting, selects := runtime.(selectionRuntime)
	if !selects {
		return nil
	}
	return selecting.Selections()
}

// targetComparisonInputs prepares the [targetInputs] of a comparison for
// selected. session is the connection's probe session, nil on a comparison
// with no connection.
func targetComparisonInputs(
	ctx context.Context,
	desired *schemamodel.Database,
	database *catalog.Database,
	opts *config.CompareOptions,
	selected schemaext.TargetSelection,
	caps capability.Capabilities,
	runtime schemapreparation.Runtime,
	session schemaext.ProbeSession,
) (targetInputs, error) {
	// The declared scope resolves first, so every later step -- coverage,
	// identifier validation, each per-kind comparison -- sees the desired
	// state this target actually has. An object scoped away from this
	// dialect is absent rather than reported as added, which is what makes
	// a multi-dialect schema converge: before this, `schema apply` created
	// nothing for such an object, exited 0, and the very next comparison
	// asked for it again, forever.
	// Both sides move together. Projecting only the desired state leaves
	// the database still holding a scoped-away object, which reads as
	// present in the target and absent from the declaration -- the shape of
	// a drop. See suppressScopedAway.
	desired, database, err := scopeComparison(desired, database, selected, optionIdentifiers(opts))
	if err != nil {
		return targetInputs{}, err
	}
	desired, err = schemaproperties.Decode(ctx, desired, selected.Name(), runtime)
	if err != nil {
		return targetInputs{}, err
	}
	desired = withComparedFields(desired, database, selected.Name(), loweringSemantics(opts))
	rules, err := runtime.ComparisonRules(selected.Name())
	if err != nil {
		return targetInputs{}, err
	}
	desired, err = heldCheckNames(ctx, desired, database, opts.Dialect, loweringSemantics(opts), caps, rules.Checks, session)
	if err != nil {
		return targetInputs{}, err
	}
	// The target rewrites what its reader reports in another shape, such
	// as a UNIQUE constraint YDB holds as a unique index.
	desired, err = runtime.LowerDesired(ctx, schemapreparation.LoweringRequest{
		Target: selected.Name(), Desired: desired, Current: database, Capabilities: caps,
		Semantics: loweringSemantics(opts),
	})
	if err != nil {
		return targetInputs{}, err
	}
	inputs := targetInputs{desired: desired, current: database, rules: rules}
	if speller, spells := runtime.(desiredSpeller); spells {
		spelled, err := speller.SpellDesired(ctx, schemapreparation.LoweringRequest{
			Target: selected.Name(), Desired: desired, Current: database, Capabilities: caps, Semantics: loweringSemantics(opts),
		})
		if err != nil {
			return targetInputs{}, err
		}
		if spelled != desired {
			inputs.desired, inputs.authored = spelled, desired
		}
	}
	return inputs, nil
}

// withComparedFields returns desired with each field as the catalog reports the
// column it builds ([schemaprep.ComparedFields]), by the character sets a read
// of database reports. Every part of a comparison reads the one answer: a type
// read apart in the comparison of a column alone left the CHECK of a JSON NOT
// NULL column and the UNIQUE key of a SERIAL one to be dropped. An index key
// whose source holds its text is read apart too ([indexkey.ReadTexts]).
//
// A column the server stores in parts, such as a ClickHouse Nested column, is
// those parts where database holds them ([heldInParts]).
func withComparedFields(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) *schemamodel.Database {
	if desired == nil {
		return nil
	}
	var aliases, defaults map[string]string
	if database != nil {
		aliases, defaults = database.CharsetAliases, database.CharsetDefaultCollations
	}
	effective := *desired
	effective.Fields = schemaprep.ComparedFields(desired.Fields, dialect, aliases, defaults)
	// Read apart before the server is asked how it spells an expression: it
	// takes a COLLATE out of the expression of a key and answers without it.
	effective.Indexes = indexkey.ReadTexts(desired.Indexes, dialect)
	return schemaprep.NestedColumnsApart(&effective, dialect, heldInParts(desired, database, semantics))
}

// heldInParts returns the parts database holds of the column of a field of
// desired: the columns named <field>.<part> of a table that has no column of the
// field's name, and none otherwise. ClickHouse keeps a Nested column whole or
// splits it by a setting of the session that creates it, so only the table that
// is there can tell. A column of a table that is not there, or one the table
// lacks in either shape, has no parts: the plan creates it as it is declared,
// and the server decides.
func heldInParts(desired *schemamodel.Database, database *catalog.Database, semantics identifier.Semantics) func(schemamodel.Field) []string {
	names := objectidentity.NewBuilder(semantics)
	structs := make(map[objectidentity.Key][]string, len(desired.Tables))
	for _, table := range desired.Tables {
		key := names.TableParts(table.Schema, table.Name).Key()
		structs[key] = append(structs[key], table.StructName)
	}
	held := make(map[string][]catalog.Column, len(desired.Tables))
	if database != nil {
		for _, table := range database.Tables {
			for _, structName := range structs[names.TableParts(table.Schema, table.Name).Key()] {
				held[structName] = table.Columns
			}
		}
	}
	return func(field schemamodel.Field) []string {
		var parts []string
		for _, column := range held[field.StructName] {
			if column.Name == field.Name {
				return nil
			}
			if strings.HasPrefix(column.Name, schemaprep.NestedColumnName(field.Name, "")) {
				parts = append(parts, column.Name)
			}
		}
		return parts
	}
}

// restoreAuthored puts the declared values of views, materialized views,
// sequences and roles back into the changes of diff, in place of the spelling
// the target gave them for the comparison, so a plan creates and changes each
// object as it was declared. Only the values the target spells return; what
// the comparison added to an entry, such as settings adopted from the read,
// stays. A grant keeps the target's spelling of its privileges: its diff
// entries are per privilege, which the spelling may change in number. Nil
// authored means the target spelled nothing.
func restoreAuthored(diff *difftypes.SchemaDiff, authored *schemamodel.Database) {
	if authored == nil {
		return
	}
	views := make(map[string]schemamodel.View, len(authored.Views))
	for _, view := range authored.Views {
		views[view.Name] = view
	}
	matviews := make(map[string]schemamodel.MaterializedView, len(authored.MaterializedViews))
	for _, view := range authored.MaterializedViews {
		matviews[view.Name] = view
	}
	sequences := make(map[string]schemamodel.Sequence, len(authored.Sequences))
	for _, sequence := range authored.Sequences {
		sequences[sequence.QualifiedName()] = sequence
	}
	roles := make(map[string]schemamodel.Role, len(authored.Roles))
	for _, role := range authored.Roles {
		roles[role.Name] = role
	}
	restoreView := func(view *schemamodel.View) {
		if declared, found := views[view.Name]; found {
			view.Body, view.WithCheck, view.LocalCheck, view.Attributes = declared.Body, declared.WithCheck, declared.LocalCheck, slices.Clone(declared.Attributes)
		}
	}
	restoreMatview := func(view *schemamodel.MaterializedView) {
		if declared, found := matviews[view.Name]; found {
			view.Body = declared.Body
		}
	}
	restoreSequence := func(sequence *schemamodel.Sequence) {
		if declared, found := sequences[sequence.QualifiedName()]; found {
			sequence.AsType, sequence.Start, sequence.Increment, sequence.MinValue = declared.AsType, declared.Start, declared.Increment, declared.MinValue
			sequence.MaxValue, sequence.Cache, sequence.Cycle, sequence.OwnedBy = declared.MaxValue, declared.Cache, declared.Cycle, declared.OwnedBy
		}
	}
	restoreRole := func(role *schemamodel.Role) {
		if declared, found := roles[role.Name]; found {
			role.Login, role.Superuser, role.CreateDB, role.CreateRole = declared.Login, declared.Superuser, declared.CreateDB, declared.CreateRole
			role.Inherit, role.Replication, role.MemberOf = declared.Inherit, declared.Replication, slices.Clone(declared.MemberOf)
			role.MemberOfStated = declared.MemberOfStated
		}
	}
	for i := range diff.ViewsAdded {
		restoreView(&diff.ViewsAdded[i])
	}
	for i := range diff.ViewsModified {
		restoreView(&diff.ViewsModified[i].Desired)
	}
	for i := range diff.MaterializedViewsAdded {
		restoreMatview(&diff.MaterializedViewsAdded[i])
	}
	for i := range diff.MaterializedViewsModified {
		restoreMatview(&diff.MaterializedViewsModified[i].Desired)
	}
	for i := range diff.SequencesAdded {
		restoreSequence(&diff.SequencesAdded[i])
	}
	for i := range diff.SequencesModified {
		restoreSequence(&diff.SequencesModified[i].Desired)
	}
	for i := range diff.RolesAdded {
		restoreRole(&diff.RolesAdded[i])
	}
	for i := range diff.RolesModified {
		restoreRole(&diff.RolesModified[i].Desired)
	}
}

// loweringSemantics are the identifier rules a target's lowering pairs names
// by: the snapshot the comparison holds, or the dialect's own.
func loweringSemantics(opts *config.CompareOptions) identifier.Semantics {
	if opts.IdentifierSemantics == nil {
		return identifier.ForDialect(opts.Dialect)
	}
	return opts.IdentifierSemantics.Normalize(opts.Dialect)
}

func comparisonCapabilities(dialect string, caps capability.Capabilities) capability.Capabilities {
	if caps.Len() == 0 {
		return capability.ForDialect(dialect)
	}
	return caps
}

// routineCapabilities is caps for the routine comparison. A plan written for
// later is written for a server nobody knows yet, so the comparison drops what
// only the connected server accepts, as the renderer of such a plan does; see
// [config.CompareOptions.PlansForConnectedServer].
func routineCapabilities(caps capability.Capabilities, opts *config.CompareOptions) capability.Capabilities {
	if opts.PlansForConnectedServer {
		return caps
	}
	return caps.With(capability.UncheckedFunctionDataAccess, false)
}

// askForEnumOrder has the plan of diff change the order of an enum's values
// where opts ask for it, and name how to ask where they do not; see
// [config.CompareOptions.RebuildReorderedEnums].
func askForEnumOrder(diff *difftypes.SchemaDiff, opts *config.CompareOptions) {
	for i := range diff.EnumsModified {
		diff.EnumsModified[i].RebuildForOrder, diff.EnumsModified[i].ReorderRequest = opts.RebuildReorderedEnums, opts.ReorderRequest
	}
}

func validateComparisonInputs(ctx context.Context, runtime schemapreparation.Runtime, desired *schemamodel.Database, database *catalog.Database) error {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return err
	}
	if desired == nil || database == nil {
		return fmt.Errorf("%w: comparison requires desired and observed schemas", ptaherr.ErrInvalidSchemaDiff)
	}
	return nil
}

// Each declared object that the planner does not add already has a counterpart.
// Full-text index replacements appear in both lists, so a rebuild counts once
// on each side without a separate match.
func countEngineMatches(diff *difftypes.SchemaDiff, desired *schemamodel.Database) {
	diff.Matched.FullTextIndexes = len(desired.FullTextIndexes)
	diff.Matched.FullTextCatalogs = len(desired.FullTextCatalogs)
	if full := diff.FullText; full != nil {
		diff.Matched.FullTextIndexes -= len(full.IndexesAdded)
		diff.Matched.FullTextCatalogs -= len(full.CatalogsAdded)
	}
	diff.Matched.DefinedTypes = len(desired.DefinedTypes)
	for _, change := range diff.DefinedTypes {
		if change.Before.Name == "" {
			diff.Matched.DefinedTypes--
		}
	}
	diff.Matched.Dictionaries = len(desired.Dictionaries)
	for _, change := range diff.Dictionaries {
		if change.Before.Name == "" {
			diff.Matched.Dictionaries--
		}
	}
}
