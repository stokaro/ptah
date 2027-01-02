package embedpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// RetireGenerationObjects destroys one generation and records that outcome in
// the registry and every run in the same PostgreSQL transaction.
//
// expectedPointer is the pointer snapshot against which the retirement was
// approved. Its active and previous identities are re-read while the
// generation lifecycle lock is held. A concurrent cutover therefore either
// commits first and makes this operation refuse before DDL, or follows this
// operation and sees a retired destination. The active generation is never a
// valid retirement target.
//
// Storage that was dropped outside Ptah is no reason to refuse. The generation
// then holds no row, and what is left to end is its registry row, its runs and
// its claim on the source's change capture. [CountGenerationRows] looks for that
// storage under another name, and destruction.Missing is what it found missing.
// Only that is read again here, because the search can take minutes and every
// writer of the source waits behind this transaction.
//
// Every run is fenced and completed because its generation no longer exists.
// A phase that directly leads to PhaseRetired records that phase; an earlier
// run keeps its truthful high-water phase while becoming terminal.
func (s *Store) RetireGenerationObjects(
	ctx context.Context,
	identity string,
	expectedPointer embedstore.Pointer,
	expectedRows int,
	destruction embedbackend.RetirementDestruction,
) (OutboxRelease, error) {
	if err := destruction.Validate(); err != nil {
		return OutboxRelease{}, err
	}
	initial, err := s.Generation(ctx, identity)
	if err != nil {
		return OutboxRelease{}, err
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return OutboxRelease{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if err := lifecycleLock(ctx, tx, "source",
		SourceIdentity(initial.SourceSchema, initial.SourceTable)); err != nil {
		return OutboxRelease{}, err
	}
	if err := lockGenerations(ctx, tx, identity); err != nil {
		return OutboxRelease{}, err
	}
	generation, retiredAt, err := validateRetirementEligibility(
		ctx, tx, initial, expectedPointer)
	if err != nil {
		return OutboxRelease{}, err
	}
	completed, err := terminalizeGenerationRuns(ctx, tx, identity, retiredAt)
	if err != nil {
		return OutboxRelease{}, err
	}
	if err := lockGenerationRelations(ctx, tx, generation); err != nil {
		return OutboxRelease{}, err
	}
	facts := retirementFacts{rows: expectedRows, missing: destruction.Missing, indexExists: destruction.IndexExists}
	if err := validateRetirementArtifacts(ctx, tx, generation, facts); err != nil {
		return OutboxRelease{}, err
	}
	release, err := releaseOutboxForRetirement(ctx, tx, s.db, generation)
	if err != nil {
		return OutboxRelease{}, err
	}
	if err := RetireIndex(ctx, tx, generation); err != nil {
		return OutboxRelease{}, err
	}
	if destruction.DropTable {
		if err := RetireTable(ctx, tx, generation); err != nil {
			return OutboxRelease{}, err
		}
	}
	if destruction.DropColumns {
		if err := RetireColumns(ctx, tx, generation); err != nil {
			return OutboxRelease{}, err
		}
	}
	if err := markGenerationRetired(ctx, tx, identity, retiredAt); err != nil {
		return OutboxRelease{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxRelease{}, fmt.Errorf("retire generation %s: %w", identity, err)
	}
	release.RetiredAt, release.Runs = retiredAt, completed
	release.StorageGone = destruction.Missing.Both()
	return release, nil
}

func validateRetirementEligibility(
	ctx context.Context,
	tx *sql.Tx,
	initial embedstore.Generation,
	expectedPointer embedstore.Pointer,
) (embedstore.Generation, time.Time, error) {
	identity := initial.Identity
	generation, err := readGeneration(ctx, tx, identity)
	if err != nil {
		return embedstore.Generation{}, time.Time{}, err
	}
	if generation.Retired() {
		return embedstore.Generation{}, time.Time{}, fmt.Errorf(
			"%w: generation %s was retired at %s",
			embedstore.ErrRetired, identity,
			generation.RetiredAt.UTC().Format(time.RFC3339))
	}
	if generation.SourceSchema != initial.SourceSchema ||
		generation.SourceTable != initial.SourceTable ||
		generation.ConsistencyMode != initial.ConsistencyMode {
		return embedstore.Generation{}, time.Time{}, fmt.Errorf(
			"%w: generation %s source changed while retirement acquired its lifecycle locks",
			embedstore.ErrConflict, identity)
	}
	if err := revalidateRetirementPointer(ctx, tx, generation, expectedPointer); err != nil {
		return embedstore.Generation{}, time.Time{}, err
	}
	var retiredAt time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&retiredAt); err != nil {
		return embedstore.Generation{}, time.Time{}, fmt.Errorf(
			"sample retirement time for generation %s: %w", identity, err)
	}
	retiredAt = retiredAt.UTC()
	if generation.Maintained(retiredAt) {
		return embedstore.Generation{}, time.Time{}, fmt.Errorf(
			"%w: generation %s is maintained until %s",
			embedstore.ErrConflict, identity,
			generation.MaintainedUntil.UTC().Format(time.RFC3339))
	}
	return generation, retiredAt, nil
}

type retirementFacts struct {
	rows        int
	missing     embedbackend.MissingColumns
	indexExists bool
}

func validateRetirementArtifacts(
	ctx context.Context,
	tx *sql.Tx,
	generation embedstore.Generation,
	expected retirementFacts,
) error {
	missing, err := missingColumns(ctx, tx, generation)
	if err != nil {
		return err
	}
	if missing != expected.missing {
		return fmt.Errorf("%w: the plan to retire generation %s found that %s missing, and now %s missing; plan the retirement again",
			embedstore.ErrConflict, generation.Identity, columnsNamed(generation, expected.missing), columnsNamed(generation, missing))
	}
	rows, err := recordedRows(ctx, tx, generation, missing)
	if err != nil {
		return err
	}
	if rows != expected.rows {
		return fmt.Errorf(
			"%w: generation %s row count changed from approved %d to %d",
			embedstore.ErrConflict, generation.Identity, expected.rows, rows)
	}
	indexExists, err := GenerationIndexExists(ctx, tx, generation)
	if err != nil {
		return err
	}
	if indexExists != expected.indexExists {
		return fmt.Errorf(
			"%w: generation %s index state changed from approved %t to %t",
			embedstore.ErrConflict, generation.Identity, expected.indexExists, indexExists)
	}
	return nil
}

func markGenerationRetired(
	ctx context.Context, tx *sql.Tx, identity string, retiredAt time.Time,
) error {
	const retire = `UPDATE ` + embedstore.GenerationTable + `
		SET retired_at = $2 WHERE identity = $1 AND retired_at IS NULL`
	result, err := tx.ExecContext(ctx, retire, identity, retiredAt)
	if err != nil {
		return fmt.Errorf("retire generation %s: %w", identity, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("retire generation %s: %w", identity, err)
	}
	if changed != 1 {
		return fmt.Errorf("retire generation %s: %w", identity, embedstore.ErrConflict)
	}
	return nil
}

// lockGenerationRelations makes the approved row count, index state, and
// shared source capture stable through the destructive DDL. Relations are
// locked in physical-OID order because crossed specifications can use each
// other's source as their target. Resolving first is essential: an authored
// empty schema and an explicit `public` schema can name the same relation, and
// sorting the authored strings would give different orders for the same pair.
//
// A relation that does not resolve has nothing to lock. What its absence means
// for the retirement is decided by the count that follows, which an approval
// over rows that were there refuses.
func lockGenerationRelations(
	ctx context.Context, tx *sql.Tx, generation embedstore.Generation,
) error {
	type authoredRelation struct {
		schema string
		table  string
	}
	authored := []authoredRelation{{generation.TargetSchema, generation.TargetTable}}
	if generation.ConsistencyMode == string(embedcatchup.ModeOutbox) &&
		generation.SourceTable != "" &&
		(generation.SourceSchema != generation.TargetSchema ||
			generation.SourceTable != generation.TargetTable) {
		authored = append(authored,
			authoredRelation{generation.SourceSchema, generation.SourceTable})
	}
	type relation struct {
		oid    uint32
		schema string
		table  string
	}
	const resolve = `SELECT c.oid, n.nspname, c.relname
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = to_regclass($1)`
	byOID := make(map[uint32]relation, len(authored))
	for _, name := range authored {
		var resolved relation
		authoredName := qualify(name.schema, name.table)
		if err := tx.QueryRowContext(ctx, resolve, authoredName).Scan(
			&resolved.oid, &resolved.schema, &resolved.table); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return fmt.Errorf("resolve relation %s of generation %s for retirement: %w",
				authoredName, generation.Identity, err)
		}
		byOID[resolved.oid] = resolved
	}
	relations := make([]relation, 0, len(byOID))
	for _, relation := range byOID {
		relations = append(relations, relation)
	}
	slices.SortFunc(relations, func(a, b relation) int {
		if a.oid < b.oid {
			return -1
		}
		if a.oid > b.oid {
			return 1
		}
		return 0
	})
	for _, relation := range relations {
		// #nosec G201 -- both identifiers come from the generation registry and
		// go through qualify/quoteIdentifier.
		statement := fmt.Sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE",
			qualify(relation.schema, relation.table))
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("lock relation %s of generation %s for retirement: %w",
				embedstore.QualifiedName(relation.schema, relation.table),
				generation.Identity, err)
		}
	}
	return nil
}

// revalidateRetirementPointer locks the target pointer row and compares the
// two identities that decide whether a generation is active or a rollback
// dependency. A zero snapshot means the approval observed no pointer row.
func revalidateRetirementPointer(
	ctx context.Context,
	tx *sql.Tx,
	generation embedstore.Generation,
	expected embedstore.Pointer,
) error {
	target := embedstore.QualifiedName(generation.TargetSchema, generation.TargetTable)
	if (expected.TargetSchema != "" || expected.TargetTable != "") &&
		(expected.TargetSchema != generation.TargetSchema ||
			expected.TargetTable != generation.TargetTable) {
		return fmt.Errorf("%w: retirement approval names pointer %s, generation %s targets %s",
			embedstore.ErrConflict,
			embedstore.QualifiedName(expected.TargetSchema, expected.TargetTable),
			generation.Identity, target)
	}

	// A generation identity is global, while the pointer table is keyed by
	// target. Reject every active reference rather than only the row the
	// generation says it belongs to. This keeps a malformed historical pointer
	// from authorizing destruction of objects it still serves.
	const activeQuery = `SELECT target_schema, target_table
		FROM ` + embedstore.PointerTable + `
		WHERE active_generation = $1
		ORDER BY target_schema, target_table
		LIMIT 1 FOR UPDATE`
	var activeSchema, activeTable string
	err := tx.QueryRowContext(ctx, activeQuery, generation.Identity).Scan(
		&activeSchema, &activeTable)
	if err == nil {
		return fmt.Errorf("%w: generation %s is active for %s",
			embedstore.ErrConflict, generation.Identity,
			embedstore.QualifiedName(activeSchema, activeTable))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read active pointers for retirement of generation %s: %w",
			generation.Identity, err)
	}

	const query = `SELECT active_generation, COALESCE(previous_generation, '')
		FROM ` + embedstore.PointerTable + `
		WHERE target_schema = $1 AND target_table = $2
		FOR UPDATE`
	var active, previous string
	err = tx.QueryRowContext(
		ctx, query, generation.TargetSchema, generation.TargetTable,
	).Scan(&active, &previous)
	if errors.Is(err, sql.ErrNoRows) {
		if expected.Active == "" && expected.Previous == "" {
			return nil
		}
		return fmt.Errorf("%w: %s has no pointer; approval expected active %s and previous %s",
			embedstore.ErrConflict, target, expected.Active, expected.Previous)
	}
	if err != nil {
		return fmt.Errorf("read pointer for retirement of generation %s: %w",
			generation.Identity, err)
	}
	if active != expected.Active || previous != expected.Previous {
		return fmt.Errorf("%w: %s pointer changed from active %s, previous %s to active %s, previous %s",
			embedstore.ErrConflict, target,
			expected.Active, expected.Previous, active, previous)
	}
	return nil
}

func releaseOutboxForRetirement(
	ctx context.Context,
	tx *sql.Tx,
	db *sql.DB,
	generation embedstore.Generation,
) (OutboxRelease, error) {
	release, outbox, err := planOutboxRelease(ctx, tx, db, generation)
	if err != nil || outbox == nil {
		return release, err
	}
	statements := append([]string(nil), outbox.dropTriggers()...)
	statements = append(statements,
		fmt.Sprintf("DROP FUNCTION IF EXISTS %s()", quoteIdentifier(outbox.FunctionName())),
		fmt.Sprintf("DROP TABLE IF EXISTS %s", quoteIdentifier(outbox.TableName())))
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return OutboxRelease{}, fmt.Errorf("remove the outbox on %s: %w", release.Source, err)
		}
	}
	release.Removed = true
	return release, nil
}

// planOutboxRelease decides what retiring generation does about the change
// capture on its source. The outbox is the one the retirement removes, and nil
// when it removes none. It changes nothing, so a plan asks it before anybody
// approves a retirement that cannot finish.
func planOutboxRelease(
	ctx context.Context, reader queryRower, db *sql.DB, generation embedstore.Generation,
) (OutboxRelease, *Outbox, error) {
	source := embedstore.QualifiedName(generation.SourceSchema, generation.SourceTable)
	if generation.ConsistencyMode != string(embedcatchup.ModeOutbox) {
		return OutboxRelease{Source: source}, nil, nil
	}
	const countRegistered = `SELECT count(*) FROM ` + embedstore.GenerationTable + `
		WHERE source_schema = $1 AND source_table = $2 AND consistency_mode = $3
			AND identity <> $4 AND retired_at IS NULL`
	var remaining int
	if err := reader.QueryRowContext(ctx, countRegistered,
		generation.SourceSchema, generation.SourceTable,
		string(embedcatchup.ModeOutbox), generation.Identity).Scan(&remaining); err != nil {
		return OutboxRelease{}, nil, fmt.Errorf("count live outbox readers of %s: %w", source, err)
	}
	// A missing generation row is a supported conservative history: pruning
	// deliberately keeps its events. It must also keep the shared outbox here,
	// or retirement can remove the capture mechanism while that same live run
	// still owes events. Count identities rather than runs so retries over one
	// orphan generation have the same unit as the registry count above.
	const countOrphans = `SELECT count(DISTINCT r.generation_identity)
		FROM ` + embedstore.RunTable + ` r
		WHERE (r.source = $1 OR r.source = $2)
		  AND r.generation_identity <> $3
		  AND r.status NOT IN ($4, $5)
		  AND (NULLIF(r.catch_up_watermark, '') IS NOT NULL
		       OR NULLIF(r.snapshot_watermark, '') IS NOT NULL)
		  AND NOT EXISTS (
		        SELECT 1 FROM ` + embedstore.GenerationTable + ` g
		        WHERE g.identity = r.generation_identity)`
	var orphanReaders int
	if err := reader.QueryRowContext(ctx, countOrphans,
		SourceIdentity(generation.SourceSchema, generation.SourceTable),
		generation.SourceTable, generation.Identity,
		string(embedrun.StatusComplete), string(embedrun.StatusAbandoned)).Scan(&orphanReaders); err != nil {
		return OutboxRelease{}, nil, fmt.Errorf("count orphan outbox readers of %s: %w", source, err)
	}
	remaining += orphanReaders
	release := OutboxRelease{Watched: true, Source: source, Remaining: remaining}
	if remaining > 0 {
		return release, nil, nil
	}
	recorded, err := embedbackend.RecordedSpec(generation,
		"watched by an outbox this retirement would have to remove")
	if err != nil {
		return OutboxRelease{}, nil, err
	}
	physical := recorded.Spec
	resolved, found, err := ResolveRelation(ctx, reader, physical.Source.Schema, physical.Source.Table)
	if err != nil {
		return OutboxRelease{}, nil, err
	}
	if !found {
		// The source itself is gone and took its triggers along. The capture
		// function and the event table are named after the relation the
		// registry recorded, and nothing else would ever drop them.
		resolved = embedbackend.Relation{Schema: generation.SourceSchema, Table: generation.SourceTable}
	}
	physical.Source.Schema, physical.Source.Table = resolved.Schema, resolved.Table
	outbox, err := NewOutbox(db, physical)
	if err != nil {
		return OutboxRelease{}, nil, err
	}
	if err := refuseMovedCapture(ctx, reader, outbox, generation); err != nil {
		return OutboxRelease{}, nil, err
	}
	return release, outbox, nil
}

// refuseMovedCapture refuses to remove an outbox whose triggers are on another
// table than the recorded source. A trigger goes with its table through a rename
// or a move to another schema, and the server then refuses to drop the capture
// function under it. A partition and a child table have copies of their
// parent's triggers and are no sources of their own.
func refuseMovedCapture(
	ctx context.Context, reader queryRower, outbox *Outbox, generation embedstore.Generation,
) error {
	const query = `SELECT COALESCE(min(t.tgrelid::regclass::text), '') FROM pg_catalog.pg_trigger t
		WHERE t.tgfoid = to_regproc($1) AND t.tgrelid IS DISTINCT FROM to_regclass($2)
			AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = t.tgrelid)`
	source := outbox.qualifiedSourceTable()
	var table string
	if err := reader.QueryRowContext(ctx, query, quoteIdentifier(outbox.FunctionName()), source).Scan(&table); err != nil {
		return fmt.Errorf("read the change capture of generation %s: %w", generation.Identity, err)
	}
	if table == "" {
		return nil
	}
	return fmt.Errorf("%w: generation %s reads %s, and the triggers that capture its changes are on %s; "+
		"give the source table its recorded name and schema back",
		embedstore.ErrConflict, generation.Identity, source, table)
}

// terminalizeGenerationRuns completes every run of a generation and returns each
// with the phase it came from.
func terminalizeGenerationRuns(
	ctx context.Context, tx *sql.Tx, identity string, at time.Time,
) ([]embedrun.Transition, error) {
	rows, err := tx.QueryContext(ctx, selectRunsForGenerationForUpdateSQL, identity)
	if err != nil {
		return nil, fmt.Errorf("read runs for retirement of generation %s: %w", identity, err)
	}
	runs := make([]embedrun.Run, 0)
	for rows.Next() {
		run, scanErr := scanRun(rows, identity)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("read runs for retirement of generation %s: %w", identity, err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("read runs for retirement of generation %s: %w", identity, err)
	}

	completed := make([]embedrun.Transition, 0, len(runs))
	for _, run := range runs {
		before := run.Phase
		run.FencingToken++
		if run.Phase.LeadsTo(embedrun.PhaseRetired) {
			run.Phase = embedrun.PhaseRetired
		}
		run.Status = embedrun.StatusComplete
		run.LeaseOwner = ""
		run.LeaseExpires = time.Time{}
		run.RollbackEligible = false
		run.UpdatedAt = at.UTC()
		cursor, err := encodeCursor(run.Cursor)
		if err != nil {
			return nil, err
		}
		result, err := tx.ExecContext(ctx, retireGenerationRunSQL, runArguments(run, cursor)...)
		if err != nil {
			return nil, fmt.Errorf("complete run %s while retiring generation %s: %w",
				run.ID, identity, err)
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("complete run %s while retiring generation %s: %w",
				run.ID, identity, err)
		}
		if changed != 1 {
			return nil, fmt.Errorf("complete run %s while retiring generation %s: %w",
				run.ID, identity, embedstore.ErrConflict)
		}
		completed = append(completed, embedrun.Transition{From: before, Run: run})
	}
	return completed, nil
}
