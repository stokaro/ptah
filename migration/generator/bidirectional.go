package generator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/catalogspelling"
	"ptah.run/internal/concurrentindex"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/migration/internal/identifiervalidation"
	"ptah.run/migration/internal/renameprojection"
	"ptah.run/migration/planner"
)

// ConcurrentIndexMode selects which index changes one direction plans with
// PostgreSQL's CONCURRENTLY modifier.
type ConcurrentIndexMode uint8

const (
	// ConcurrentIndexAutomatic selects concurrent index builds on populated
	// tables and ordinary index drops. It is the native generator's default.
	ConcurrentIndexAutomatic ConcurrentIndexMode = iota
	// ConcurrentIndexDisabled selects no concurrent index operations.
	ConcurrentIndexDisabled
	// ConcurrentIndexAll selects every eligible index operation concurrently.
	// The target must expose the matching capability, and a partitioned parent
	// is refused rather than silently downgraded to a blocking operation.
	ConcurrentIndexAll
)

// BidirectionalPlanPolicy selects concurrent-index behavior for the forward
// migration. The reverse keeps the exact table-qualified index identities but
// selects each concurrent modifier independently from the capability available
// for that reverse operation. A valid rollback therefore falls back to an
// ordinary statement when only the counterpart concurrent operation is absent.
type BidirectionalPlanPolicy struct {
	Create ConcurrentIndexMode
	Drop   ConcurrentIndexMode
	// OnlineAlter asks the planner for the online form of every ALTER TABLE
	// the plan emits. It travels with the concurrency modes because the three
	// answer the same question about one plan: what the server is asked to do
	// while the tables stay open to writers.
	OnlineAlter bool

	// NotNullLockSafe stages PostgreSQL SET NOT NULL through a validated
	// check. It can be requested independently of OnlineAlter.
	NotNullLockSafe bool

	// MaterializedLockSafe builds a replacement PostgreSQL materialized
	// view alongside the live one and swaps them in one transaction.
	MaterializedLockSafe bool

	// Clauses controls optional clauses in generated diff statements.
	Clauses planext.StatementClauses

	// OmitNullBackfill plans both directions' SET NOT NULL without filling
	// the column's NULL rows from its declared default first. See
	// [planext.Options.OmitNullBackfill].
	OmitNullBackfill bool
	// AllowTableRebuild plans both directions' changes the target cannot make
	// in place as table rebuilds. See [planext.Options.AllowTableRebuild].
	AllowTableRebuild bool
	// TableRebuildRequest is how the caller asks for AllowTableRebuild. See
	// [planext.Options.TableRebuildRequest].
	TableRebuildRequest string
	// RecreateMovedTables plans both directions' moved tables as a drop and a
	// create. See [planext.Options.RecreateMovedTables].
	RecreateMovedTables bool
	// MovedTablesRequest is how the caller asks for RecreateMovedTables. See
	// [planext.Options.MovedTablesRequest].
	MovedTablesRequest string
	// SkipCheckScan plans both directions' added CHECK constraints without
	// the scans of the rows their tables hold. See
	// [planext.Options.SkipCheckScan].
	SkipCheckScan bool
	// Statements selects the statement style of both directions. See
	// [planext.Options.Statements].
	Statements planext.StatementStyle
	// Shape selects the statement shape of both directions. See
	// [planext.Options.Shape].
	Shape planext.StatementShape
}

// SchemaDirectionPlan is one half of a bidirectional schema migration plan.
// Its slices and diff are planning inputs and must be treated as read-only.
type SchemaDirectionPlan struct {
	// Recovery retains each feature owner's reverse strategy and data limits.
	Recovery                []schemaext.Reversal
	Diff                    *difftypes.SchemaDiff
	Nodes                   []ast.Node
	ConcurrentIndexRefs     []difftypes.IndexRef
	ConcurrentIndexDropRefs []difftypes.IndexRef
	RequiresNoTransaction   bool
}

// BidirectionalSchemaPlan is one validated forward and reverse schema plan.
//
// DesiredSchema and CurrentSchema retain the two comparison inputs so adapters
// can apply the same qualifier or rendering policy. CurrentSchema includes
// removed tables restored from their captured operands. Treat the schemas and
// direction plans as read-only.
type BidirectionalSchemaPlan struct {
	// PriorSchema is the captured rollback target in declaration form. Its
	// names reflect forward renames until the inverse renames run.
	PriorSchema   *schemamodel.Database
	Dialect       string
	Capabilities  capability.Capabilities
	DesiredSchema *schemamodel.Database
	CurrentSchema *catalog.Database
	Policy        BidirectionalPlanPolicy
	Forward       SchemaDirectionPlan
	Reverse       SchemaDirectionPlan
	// notRestored names the changes that need a manual rollback.
	notRestored []string
}

// BidirectionalSchemaPlanOptions contains the complete state needed to plan a
// schema change and the rollback that restores its pre-change state.
type BidirectionalSchemaPlanOptions struct {
	// Runtime is required and selects services for both directions.
	Runtime       Runtime
	Diff          *difftypes.SchemaDiff
	DesiredSchema *schemamodel.Database
	CurrentSchema *catalog.Database
	// Dialect names the target: a built-in dialect or one of its aliases, or
	// an engine Runtime serves under that name, such as one an executable
	// provider serves.
	Dialect      string
	Capabilities capability.Capabilities
	Policy       BidirectionalPlanPolicy
}

// PlanBidirectionalSchemaDiff plans a forward schema diff and its exact
// rollback through the same dialect, capabilities, and concurrent-index
// policy.
//
// The reverse direction restores captured table removals and the surrounding
// CurrentSchema. Captured removals take precedence over later catalog edits.
// This preserves prior column and
// constraint definitions, removes MySQL/MariaDB foreign-key backing indexes
// created by the forward migration, and keeps any prior or same-run index whose
// leading key columns cover the foreign key.
// Concurrent index references are table-qualified and correlated exactly
// between directions. A concurrent forward create selects the matching reverse
// drop concurrently when the target supports it and otherwise leaves that
// reverse statement blocking; the same rule applies to a reverse create after
// a concurrent forward drop.
//
// Planning fails before a caller can publish artifacts when an explicitly
// requested concurrent operation is unsupported, targets a PostgreSQL
// partitioned parent, would remove every MySQL/MariaDB foreign-key covering
// index, or cannot be expressed safely by the reverse direction. A removed or
// changed routine that CurrentSchema does not hold, under the name, kind and
// signature the diff records, fails with
// [ptah.run/core/ptaherr.ErrInvalidSchemaDiff]: the rollback would have no
// definition to create it again from. A removed materialized view with an
// explicitly unread setting fails with [ptah.run/core/ptaherr.ErrUnsupportedFeature]:
// its rollback could not restore the view's storage or other attached setting. A
// view whose query ClickHouse returns with a part hidden stays out of the
// rollback, which says so, and the run's diagnostics say it too.
func PlanBidirectionalSchemaDiff(
	ctx context.Context,
	opts BidirectionalSchemaPlanOptions,
) (*BidirectionalSchemaPlan, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return nil, err
	}
	if opts.Diff == nil {
		return nil, fmt.Errorf("schema diff is required")
	}
	if opts.DesiredSchema == nil {
		return nil, fmt.Errorf("desired schema is required")
	}
	if opts.CurrentSchema == nil {
		return nil, fmt.Errorf("current schema is required")
	}
	dialect := platform.NormalizeDialect(opts.Dialect)
	if selected, err := opts.Runtime.ResolveTarget(opts.Dialect); dialect == "" && err == nil {
		// An engine an executable provider serves is named by the runtime
		// that holds it, not by the built-in dialect table.
		dialect = selected.Name()
	}
	if dialect == "" {
		return nil, fmt.Errorf("dialect is required")
	}
	caps := opts.Capabilities
	if caps.Len() == 0 {
		caps = capability.ForDialect(dialect)
	}
	// A migration file is run later, by a session nobody knows yet, so its
	// literals are written for the default sql_mode whatever the session that
	// planned it reads. Without this a session whose sql_mode names
	// NO_BACKSLASH_ESCAPES writes a file that stores no backslash where the
	// declaration holds one, once it runs under the default sql_mode.
	caps = backslashmode.ForLater(caps)
	if err := caps.Validate(); err != nil {
		return nil, fmt.Errorf("invalid capabilities for %s: %w", dialect, err)
	}

	vocabulary, _ := opts.Runtime.(featureplan.ParentVocabulary)
	current, err := restoreTableSource(opts.Diff, opts.CurrentSchema, dialect, vocabulary)
	if err != nil {
		return nil, err
	}
	// The ordinary delta was compared in the namespace the forward renames
	// establish. Down DDL uses the same names until the last inverse rename.
	opts.CurrentSchema = renameprojection.Project(current, opts.Diff.Renames, opts.Diff.EffectiveIdentifierSemantics(dialect))

	createRefs, err := concurrentIndexCreateRefs(
		opts.Diff,
		opts.DesiredSchema,
		opts.CurrentSchema,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps},
		opts.Policy.Create,
	)
	if err != nil {
		return nil, err
	}
	dropRefs, err := concurrentIndexRemovalRefs(
		opts.Diff,
		opts.CurrentSchema,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps},
		opts.Policy.Drop,
	)
	if err != nil {
		return nil, err
	}

	plan, err := planBidirectionalSchemaDiffWithRefs(ctx, opts, dialect, caps, createRefs, dropRefs)
	if err != nil {
		return nil, err
	}
	plan.CurrentSchema = current
	reportNotRestored(rundiag.Stream(ctx), plan.notRestored)
	return plan, nil
}

func checkRollbackDefinitions(opts BidirectionalSchemaPlanOptions, prior *schemamodel.Database, dialect string) error {
	if err := refuseUnrestorableRoutines(opts.Diff, opts.CurrentSchema, prior); err != nil {
		return err
	}
	if err := refuseUnrestorableUniqueIndexes(opts.Diff, opts.CurrentSchema, dialect); err != nil {
		return err
	}
	return refuseUnrestorableViews(opts.Diff, opts.CurrentSchema, dialect, opts.Runtime)
}

func planBidirectionalSchemaDiffWithRefs(
	ctx context.Context,
	opts BidirectionalSchemaPlanOptions,
	dialect string,
	caps capability.Capabilities,
	forwardCreateRefs,
	forwardDropRefs []difftypes.IndexRef,
) (*BidirectionalSchemaPlan, error) {
	if err := concurrentindex.RequireCapabilities(dialect, caps, forwardCreateRefs, forwardDropRefs); err != nil {
		return nil, err
	}
	// The rollback writes the names it takes from the read into statements, so
	// they are spelled as SQL: the stored name b of a column created as "b" is
	// B to Oracle without its quotes.
	held := catalogspelling.Spell(*opts.CurrentSchema, dialect)
	opts.CurrentSchema = &held
	prior, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, opts.CurrentSchema, dialect, opts.Runtime)
	if err != nil {
		return nil, fmt.Errorf("capture rollback target: %w", err)
	}
	if err := checkRollbackDefinitions(opts, prior, dialect); err != nil {
		return nil, err
	}
	enums, err := withRollbackConversions(opts.Diff, enumrebuild.Target{Semantics: opts.Diff.EffectiveIdentifierSemantics(dialect), Capabilities: caps})
	if err != nil {
		return nil, fmt.Errorf("reverse enum changes: %w", err)
	}
	reversible := enums.reversible
	if err := mssqlmode.ValidateRollback(reversible.TablesAdded); err != nil {
		return nil, fmt.Errorf("error planning reverse migration: %w", err)
	}
	reverseDiff := reverseSchemaDiffWithPrior(reversible, opts.DesiredSchema, opts.CurrentSchema, prior, dialect, caps)
	recovery, err := reverseFeatureChanges(ctx, reversible, reverseDiff, dialect, caps, opts.Policy.Statements, opts.Runtime)
	if err != nil {
		return nil, fmt.Errorf("reverse feature changes: %w", err)
	}
	if err := reverseTablePreparation(ctx, reversible, reverseDiff, prior, dialect, opts.Runtime); err != nil {
		return nil, fmt.Errorf("reverse table preparation: %w", err)
	}
	notRestored := withoutHiddenViews(reverseDiff, dialect)
	if err := refuseIncompleteViewRollback(reverseDiff, opts.CurrentSchema, dialect); err != nil {
		return nil, err
	}

	forwardOpts := opts.Policy.forwardOptions(caps, forwardCreateRefs, forwardDropRefs)
	forwardNodes, err := planner.GenerateSchemaDiffASTWithOptions(
		ctx, opts.Runtime,
		enums.forward, dialect, forwardOpts,
	)
	if err != nil {
		return nil, fmt.Errorf("error planning forward migration: %w", err)
	}
	reverseCreatedSchemas(reversible, reverseDiff, forwardNodes, dialect)
	notRestored = append(notRestored, withoutDroppedExpressions(reverseDiff, forwardNodes)...)
	if err := addMySQLFamilyForeignKeyBackingIndexRemovals(
		reverseDiff,
		opts.Diff,
		opts.CurrentSchema,
		dialect,
		forwardNodes,
	); err != nil {
		return nil, err
	}

	// Re-materialize the sets through the directional diff so duplicate
	// occurrences and deterministic diff order survive the swap. A plain map
	// would collapse equal refs and a bare-name set would cross-match indexes on
	// different MySQL/MariaDB tables. The reverse modifier is capability-selected
	// independently: lack of a counterpart concurrent operation does not make
	// the ordinary reverse statement invalid.
	var reverseCreate, reverseDrop []difftypes.IndexRef
	if caps.Has(capability.CreateIndexConcurrently) {
		reverseCreate = selectIndexRefOccurrences(
			reverseDiff.IndexAdditions(),
			indexRefSet(forwardDropRefs),
		)
	}
	if caps.Has(capability.DropIndexConcurrently) {
		reverseDrop = selectIndexRefOccurrences(
			reverseDiff.IndexRemovals(),
			indexRefSet(forwardCreateRefs),
		)
	}
	// The rollback half of the SQLite virtual-table guard, asked here because
	// this is where the reverse diff exists and is final. The forward direction
	// was gated by sqlitevirtual.ValidatePlannedChanges inside the comparison,
	// and that gate deliberately exempts a table whose only change is added
	// columns -- SQLite performs those in place. Reversal is what breaks the
	// exemption: an added column comes back as a removed one, which SQLite
	// converges by rebuilding the table, and on a database holding a module this
	// build cannot load that rebuild is aimed at storage Ptah cannot tell from
	// an ordinary table (stokaro/ptah#1028).
	//
	// It is asked of both production callers at once. `ptah migrations generate`
	// and ptah-compat `migrate diff` both reach a reverse plan only through this
	// function, and both hand it a diff their diff policy has already filtered.
	if err := sqlitevirtual.ValidatePlannedRollback(
		dialect, opts.CurrentSchema, opts.Diff, reverseDiff,
	); err != nil {
		return nil, err
	}

	reverseOpts := planext.Options{
		Capabilities:            caps,
		ConcurrentIndexRefs:     reverseCreate,
		ConcurrentIndexDropRefs: reverseDrop,
		OnlineAlter:             opts.Policy.OnlineAlter,
		NotNullLockSafe:         opts.Policy.NotNullLockSafe,
		MaterializedLockSafe:    opts.Policy.MaterializedLockSafe,
		Clauses:                 opts.Policy.Clauses,

		OmitNullBackfill:    opts.Policy.OmitNullBackfill,
		AllowTableRebuild:   opts.Policy.AllowTableRebuild,
		TableRebuildRequest: opts.Policy.TableRebuildRequest,
		RecreateMovedTables: opts.Policy.RecreateMovedTables,
		MovedTablesRequest:  opts.Policy.MovedTablesRequest,
		SkipCheckScan:       opts.Policy.SkipCheckScan,
		Statements:          opts.Policy.Statements,
	}
	// The rollback's target is the schema the database currently holds, and it
	// is validated here because this is where that schema exists. The forward
	// direction's target is validated by the comparison that produced the
	// forward diff; a reversal has no comparison of its own, so the assertion
	// would otherwise be made for one direction only (stokaro/ptah#2315).
	if err := validateRollbackTarget(
		ctx, opts.Runtime, prior, reverseDiff, dialect, caps,
	); err != nil {
		return nil, fmt.Errorf("error planning reverse migration: %w", err)
	}
	reverseNodes, err := planner.GenerateSchemaDiffASTWithOptions(
		ctx, opts.Runtime,
		reverseDiff, dialect, reverseOpts,
	)
	// A rollback that cannot create an object ahead of its reader is the
	// rollback of a change that removes the object, and the refusal says so:
	// worded for a forward plan, it named the creation of what the user's
	// change drops.
	if refusal := (*featurehost.NameOrderError)(nil); errors.As(err, &refusal) {
		err = refusal.Rollback()
	}
	if err != nil {
		return nil, fmt.Errorf("error planning reverse migration: %w", err)
	}
	reverseNodes, masked, err := withoutMaskedNodes(ctx, opts.Runtime, reverseNodes, reverseDiff, opts.CurrentSchema, dialect, caps)
	if err != nil {
		return nil, fmt.Errorf("error planning reverse migration: %w", err)
	}
	notRestored = append(notRestored, masked...)
	if opts.Policy.Shape == planext.StatementShapeCatalog {
		// Here rather than in the planner, because what makes a rollback's statements free
		// to move is what the forward plan wrote.
		reverseNodes = alignRollbackWithRenames(dialect, forwardNodes, reverseNodes, reverseDiff)
	}
	reverseNodes = slices.Concat(recoveryNotes(opts.Runtime, recovery, opts.Policy.Statements), enums.notes, enumDropLimits(opts.Diff, forwardNodes), warningNotes(notRestored), reverseNodes)

	return &BidirectionalSchemaPlan{
		notRestored:   notRestored,
		PriorSchema:   prior,
		Dialect:       dialect,
		Capabilities:  caps,
		DesiredSchema: opts.DesiredSchema,
		CurrentSchema: opts.CurrentSchema,
		Policy:        opts.Policy,
		Forward: SchemaDirectionPlan{
			Diff:                    opts.Diff,
			Nodes:                   forwardNodes,
			ConcurrentIndexRefs:     append([]difftypes.IndexRef(nil), forwardCreateRefs...),
			ConcurrentIndexDropRefs: append([]difftypes.IndexRef(nil), forwardDropRefs...),
			RequiresNoTransaction:   planner.RequiresNoTransaction(dialect, forwardNodes),
		},
		Reverse: SchemaDirectionPlan{
			Recovery:                recovery,
			Diff:                    reverseDiff,
			Nodes:                   reverseNodes,
			ConcurrentIndexRefs:     reverseCreate,
			ConcurrentIndexDropRefs: reverseDrop,
			RequiresNoTransaction:   planner.RequiresNoTransaction(dialect, reverseNodes),
		},
	}, nil
}

func concurrentIndexCreateRefs(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	info catalog.ServerInfo,
	mode ConcurrentIndexMode,
) ([]difftypes.IndexRef, error) {
	switch mode {
	case ConcurrentIndexAutomatic:
		automatic, _ := concurrentindex.OrderedBuilds(diff, desired, info.Dialect,
			concurrentIndexRefsForPopulatedTables(diff, current, info), concurrentindex.Automatic)
		declared, err := concurrentindex.OrderedBuilds(diff, desired, info.Dialect,
			concurrentindex.DeclaredRefs(diff, desired, current, info), concurrentindex.Requested)
		if err != nil {
			return nil, err
		}
		return concurrentindex.MergeRefs(automatic, declared), nil
	case ConcurrentIndexDisabled:
		return nil, nil
	case ConcurrentIndexAll:
		refs := diff.IndexAdditions()
		if err := concurrentindex.RequireCapabilities(info.Dialect, info.Capabilities, refs, nil); err != nil {
			return nil, err
		}
		if err := concurrentindex.CheckCreates(diff, desired, current, info.Dialect); err != nil {
			return nil, err
		}
		return refs, nil
	default:
		return nil, fmt.Errorf("unknown concurrent index create mode %d", mode)
	}
}

func concurrentIndexRemovalRefs(
	diff *difftypes.SchemaDiff,
	current *catalog.Database,
	info catalog.ServerInfo,
	mode ConcurrentIndexMode,
) ([]difftypes.IndexRef, error) {
	switch mode {
	case ConcurrentIndexAutomatic, ConcurrentIndexDisabled:
		return nil, nil
	case ConcurrentIndexAll:
		refs := concurrentindex.StandaloneDrops(diff, current, info.Dialect)
		if err := concurrentindex.RequireCapabilities(info.Dialect, info.Capabilities, nil, refs); err != nil {
			return nil, err
		}
		return refs, concurrentindex.CheckDrops(refs, diff, current, info.Dialect)
	default:
		return nil, fmt.Errorf("unknown concurrent index drop mode %d", mode)
	}
}

func selectIndexRefOccurrences(
	refs []difftypes.IndexRef,
	selected map[difftypes.IndexRef]struct{},
) []difftypes.IndexRef {
	out := make([]difftypes.IndexRef, 0, len(selected))
	for _, ref := range refs {
		if _, ok := selected[ref]; ok {
			out = append(out, ref)
		}
	}
	return out
}

// validateRollbackTarget refuses a prior schema a rollback could not be written
// against, such as one whose constraint namespace holds a name twice.
//
// prior is the database's own schema in declaration form, which is what a
// rollback restores. Both halves of the target validation are asked, for the
// reason the duplicate-name case shows: a name collision the renderer reports
// is not an identifier question, and asking only the identifier half let a
// rollback be written against a schema that cannot be rendered.
//
// An engine that offers no validation service has only the identifier half.
// The forward comparison has already reported that nothing checks the
// declaration as a whole, which covers the rollback too; see
// [difftypes.SchemaDiff.UnvalidatedTarget].
func validateRollbackTarget(
	ctx context.Context,
	service schemavalidation.Service,
	prior *schemamodel.Database,
	reverseDiff *difftypes.SchemaDiff,
	dialect string,
	caps capability.Capabilities,
) error {
	prepared := schemaprep.QualifyDeclaredUserTypes(
		schemaprep.AssignDefaultConstraintNames(prior, dialect),
		dialect,
	)
	if prepared == nil {
		return nil
	}
	// Whole-schema validation treats named features as creations. A rollback
	// does not recreate untouched siblings: the reverse owner and the selected
	// planner validate changed subjects and rebuild captures in their actual
	// direction. Only children of tables this direction creates belong here.
	copyOfPrepared := *prepared
	copyOfPrepared.FeatureObjects = schemaext.Objects{}
	for _, creation := range reverseDiff.TablesAdded {
		objects, err := copyOfPrepared.FeatureObjects.Merge(creation.OwnedObjects)
		if err != nil {
			return err
		}
		copyOfPrepared.FeatureObjects = objects
	}
	prepared = &copyOfPrepared
	if err := identifiervalidation.ValidateTarget(
		prepared,
		dialect,
		reverseDiff.EffectiveIdentifierSemantics(dialect),
	); err != nil {
		return err
	}
	result, err := schemavalidation.Validate(ctx, service, schemavalidation.Request{
		Target: dialect, Capabilities: caps, Schema: prepared, Identifiers: reverseDiff.EffectiveIdentifierSemantics(dialect),
	})
	if errors.Is(err, schemavalidation.ErrNoService) {
		return nil
	}
	if err != nil {
		return err
	}
	return result.Err(dialect)
}

func (p BidirectionalPlanPolicy) forwardOptions(caps capability.Capabilities, forwardCreateRefs, forwardDropRefs []difftypes.IndexRef) planext.Options {
	return planext.Options{
		Capabilities:            caps,
		ConcurrentIndexRefs:     forwardCreateRefs,
		ConcurrentIndexDropRefs: forwardDropRefs,
		OnlineAlter:             p.OnlineAlter,
		NotNullLockSafe:         p.NotNullLockSafe,
		MaterializedLockSafe:    p.MaterializedLockSafe,
		Clauses:                 p.Clauses,

		OmitNullBackfill:    p.OmitNullBackfill,
		AllowTableRebuild:   p.AllowTableRebuild,
		TableRebuildRequest: p.TableRebuildRequest,
		RecreateMovedTables: p.RecreateMovedTables,
		MovedTablesRequest:  p.MovedTablesRequest,
		SkipCheckScan:       p.SkipCheckScan,
		Statements:          p.Statements,
		Shape:               p.Shape,
	}
}

// PreviewOptions resolves the forward statement options for a migration
// preview without requiring a rollback. Pass the filtered diff and the
// desired and current states that produced it. It refuses an unsupported
// concurrent operation before rendering any statements.
func (cfg DiffPolicy) PreviewOptions(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, info catalog.ServerInfo) (planext.Options, error) {
	p := bidirectionalPlanPolicy(cfg)
	current = renameprojection.Project(current, diff.Renames, diff.EffectiveIdentifierSemantics(info.Dialect))
	create, err := concurrentIndexCreateRefs(diff, desired, current, info, p.Create)
	if err != nil {
		return planext.Options{}, err
	}
	drop, err := concurrentIndexRemovalRefs(diff, current, info, p.Drop)
	if err != nil {
		return planext.Options{}, err
	}
	return p.forwardOptions(info.Capabilities, create, drop), nil
}
