package postgres

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/internal/migratorext"
)

// addedBackGuard reads a constraint by the oid of its table.
//
// The queries run in the session the migration body ran in, where the body
// may have moved search_path, so every catalog name, type and operator is
// qualified with pg_catalog: a schema earlier on the path cannot shadow
// them. The definition is pg_get_constraintdef, which also states NOT VALID
// and DEFERRABLE, with the kind and, for a foreign key, the oid of the table
// it references. Both reads deparse under the same search path.
type addedBackGuard struct{}

// addedBackColumns are the table oid and the definition of a constraint k,
// in the shape both reads compare.
const addedBackColumns = `k.conrelid::pg_catalog.text,
	k.contype::pg_catalog.text OPERATOR(pg_catalog.||) ' ' OPERATOR(pg_catalog.||)
	k.confrelid::pg_catalog.text OPERATOR(pg_catalog.||) ' ' OPERATOR(pg_catalog.||)
	pg_catalog.pg_get_constraintdef(k.oid)`

// Before implements [migratorext.AddedBackGuard].
func (addedBackGuard) Before(
	ctx context.Context,
	q migratorext.RowsQueryer,
	refs []migratorext.AddedBackRef,
) (_ []migratorext.AddedBackState, err error) {
	restore, err := canonicalConstraintSearchPath(ctx, q)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, restore()) }()
	const query = `SELECT ` + addedBackColumns + `
FROM pg_catalog.pg_constraint k
JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) k.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2
  AND k.conname OPERATOR(pg_catalog.=) $3`
	states := make([]migratorext.AddedBackState, 0, len(refs))
	for _, ref := range refs {
		state := migratorext.AddedBackState{Ref: ref}
		found, err := scanOne(ctx, q, query, []any{ref.Schema, ref.Table, ref.Name}, &state.Table, &state.Definition)
		if err != nil {
			return nil, fmt.Errorf("failed to read constraint %s on %s.%s: %w", ref.Name, ref.Schema, ref.Table, err)
		}
		if !found {
			return nil, fmt.Errorf("constraint %s is not on %s.%s", ref.Name, ref.Schema, ref.Table)
		}
		states = append(states, state)
	}
	return states, nil
}

// After implements [migratorext.AddedBackGuard].
func (addedBackGuard) After(
	ctx context.Context,
	q migratorext.RowsQueryer,
	state migratorext.AddedBackState,
) (_ migratorext.AddedBackOutcome, err error) {
	restore, err := canonicalConstraintSearchPath(ctx, q)
	if err != nil {
		return migratorext.AddedBackOutcome{}, err
	}
	defer func() { err = errors.Join(err, restore()) }()
	const originQuery = `SELECT n.nspname::pg_catalog.text OPERATOR(pg_catalog.||) '.' OPERATOR(pg_catalog.||) c.relname::pg_catalog.text
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE c.oid OPERATOR(pg_catalog.=) $1::pg_catalog.oid`
	const query = `SELECT ` + addedBackColumns + `, k.conname::pg_catalog.text,
	n.nspname::pg_catalog.text OPERATOR(pg_catalog.||) '.' OPERATOR(pg_catalog.||) c.relname::pg_catalog.text
FROM pg_catalog.pg_constraint k
JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) k.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE k.conrelid OPERATOR(pg_catalog.=) $1::pg_catalog.oid OR k.conname OPERATOR(pg_catalog.=) $2
ORDER BY 4`
	var origin string
	if _, err := scanOne(ctx, q, originQuery, []any{state.Table}, &origin); err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read the table of constraint %s after the migration: %w", state.Ref.Name, err)
	}
	rows, err := q.QueryContext(ctx, query, state.Table, state.Ref.Name)
	if err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read constraint %s after the migration: %w", state.Ref.Name, err)
	}
	defer rows.Close()
	var candidates []migratorext.AddedBackCandidate
	for rows.Next() {
		var candidate migratorext.AddedBackCandidate
		if err := rows.Scan(&candidate.Table, &candidate.Definition, &candidate.Name, &candidate.Qualified); err != nil {
			return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read constraint %s after the migration: %w", state.Ref.Name, err)
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read constraint %s after the migration: %w", state.Ref.Name, err)
	}
	return migratorext.JudgeAddedBack(state, origin, candidates), nil
}

// canonicalConstraintSearchPath sets a transaction-local path for deparsing
// constraint definitions. PostgreSQL qualifies a referenced table when it
// is invisible on search_path, so the same key can render differently after
// an ordinary path change. Restore the caller's path after each read.
func canonicalConstraintSearchPath(ctx context.Context, q migratorext.RowsQueryer) (func() error, error) {
	const readPath = `SELECT pg_catalog.current_setting('search_path')`
	const setPath = `SELECT pg_catalog.set_config('search_path', $1, true)`
	var prior, applied string
	if _, err := scanOne(ctx, q, readPath, nil, &prior); err != nil {
		return nil, fmt.Errorf("read search path for constraint verification: %w", err)
	}
	if _, err := scanOne(ctx, q, setPath, []any{"pg_catalog, pg_temp"}, &applied); err != nil {
		return nil, fmt.Errorf("set search path for constraint verification: %w", err)
	}
	return func() error {
		if _, err := scanOne(ctx, q, setPath, []any{prior}, &applied); err != nil {
			return fmt.Errorf("restore search path after constraint verification: %w", err)
		}
		return nil
	}, nil
}

// scanOne scans the single row query returns into dest, and reports whether
// there was one.
func scanOne(ctx context.Context, q migratorext.RowsQueryer, query string, args []any, dest ...any) (bool, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	if err := rows.Scan(dest...); err != nil {
		return false, err
	}
	return true, rows.Err()
}
