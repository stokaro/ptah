package sqlserver

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/internal/migratorext"
)

// addedBackGuard reads a constraint by the object_id of its table. A database
// DDL trigger may rename the table and create another under its name, so the
// name of the table does not identify it; the object_id does.
//
// The definition is the kind and what the catalog holds for it: a CHECK's
// text and whether it is disabled or untrusted, a DEFAULT's column and text,
// a foreign key's column pairs, the object_id of the table it references,
// its actions and whether it is disabled or untrusted, and a key's index type
// and columns in key order. STRING_AGG ... WITHIN GROUP needs SQL Server 2017,
// below every line Ptah declares.
type addedBackGuard struct{}

// addedBackSelect reads the table object_id, the definition, the name and the
// table as schema.table of each constraint o of a table t.
const addedBackSelect = `SELECT CONVERT(nvarchar(20), o.parent_object_id),
	CONVERT(nvarchar(max), o.type) COLLATE DATABASE_DEFAULT + N' ' + COALESCE(
		(SELECT CONVERT(nvarchar(max), cc.definition) COLLATE DATABASE_DEFAULT + N' ' +
				CONVERT(nvarchar(1), cc.is_disabled) + CONVERT(nvarchar(1), cc.is_not_trusted)
			FROM sys.check_constraints AS cc WHERE cc.object_id = o.object_id),
		(SELECT CONVERT(nvarchar(max), COL_NAME(dc.parent_object_id, dc.parent_column_id)) COLLATE DATABASE_DEFAULT + N' ' +
				CONVERT(nvarchar(max), dc.definition) COLLATE DATABASE_DEFAULT
			FROM sys.default_constraints AS dc WHERE dc.object_id = o.object_id),
		(SELECT CONVERT(nvarchar(20), fk.referenced_object_id) + N' ' +
				CONVERT(nvarchar(max), fk.delete_referential_action_desc) COLLATE DATABASE_DEFAULT + N' ' +
				CONVERT(nvarchar(max), fk.update_referential_action_desc) COLLATE DATABASE_DEFAULT + N' ' +
				CONVERT(nvarchar(1), fk.is_disabled) + CONVERT(nvarchar(1), fk.is_not_trusted) + N' ' +
				(SELECT STRING_AGG(CONVERT(nvarchar(max), COL_NAME(fkc.parent_object_id, fkc.parent_column_id) + N'>' +
						COL_NAME(fkc.referenced_object_id, fkc.referenced_column_id)) COLLATE DATABASE_DEFAULT, N',')
					WITHIN GROUP (ORDER BY fkc.constraint_column_id)
					FROM sys.foreign_key_columns AS fkc WHERE fkc.constraint_object_id = fk.object_id)
			FROM sys.foreign_keys AS fk WHERE fk.object_id = o.object_id),
		(SELECT CONVERT(nvarchar(max), i.type_desc) COLLATE DATABASE_DEFAULT + N' ' +
				(SELECT STRING_AGG(CONVERT(nvarchar(max), COL_NAME(ic.object_id, ic.column_id) +
						CASE WHEN ic.is_descending_key = 1 THEN N' DESC' ELSE N'' END) COLLATE DATABASE_DEFAULT, N',')
					WITHIN GROUP (ORDER BY ic.key_ordinal)
					FROM sys.index_columns AS ic
					WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0)
			FROM sys.key_constraints AS kc
			JOIN sys.indexes AS i ON i.object_id = kc.parent_object_id AND i.index_id = kc.unique_index_id
			WHERE kc.object_id = o.object_id),
		N''),
	CONVERT(nvarchar(max), o.name) COLLATE DATABASE_DEFAULT,
	CONVERT(nvarchar(max), SCHEMA_NAME(t.schema_id)) COLLATE DATABASE_DEFAULT + N'.' + CONVERT(nvarchar(max), t.name) COLLATE DATABASE_DEFAULT
FROM sys.objects AS o
JOIN sys.tables AS t ON t.object_id = o.parent_object_id
WHERE o.type IN ('C', 'D', 'F', 'PK', 'UQ')`

// Before implements [migratorext.AddedBackGuard].
func (addedBackGuard) Before(
	ctx context.Context,
	q migratorext.RowsQueryer,
	refs []migratorext.AddedBackRef,
) ([]migratorext.AddedBackState, error) {
	const query = addedBackSelect + ` AND SCHEMA_NAME(t.schema_id) = @p1 AND t.name = @p2`
	states := make([]migratorext.AddedBackState, 0, len(refs))
	for _, ref := range refs {
		candidates, err := readCandidates(ctx, q, query, ref.Schema, ref.Table)
		if err != nil {
			return nil, fmt.Errorf("failed to read constraint %s on %s.%s: %w", ref.Name, ref.Schema, ref.Table, err)
		}
		index := slices.IndexFunc(candidates, func(candidate migratorext.AddedBackCandidate) bool {
			return candidate.Name == ref.Name
		})
		if index < 0 {
			return nil, fmt.Errorf("constraint %s is not on %s.%s", ref.Name, ref.Schema, ref.Table)
		}
		held := candidates[index]
		state := migratorext.AddedBackState{Ref: ref, Table: held.Table, Definition: held.Definition}
		if ref.GeneratedName {
			for _, candidate := range candidates {
				if candidate.Definition == state.Definition {
					state.Equivalent++
				}
			}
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
) (migratorext.AddedBackOutcome, error) {
	const originQuery = `SELECT CONVERT(nvarchar(max), SCHEMA_NAME(t.schema_id)) COLLATE DATABASE_DEFAULT + N'.' +
		CONVERT(nvarchar(max), t.name) COLLATE DATABASE_DEFAULT FROM sys.tables AS t WHERE t.object_id = CONVERT(int, @p1)`
	const query = addedBackSelect + ` AND (o.parent_object_id = CONVERT(int, @p1) OR o.name = @p2) ORDER BY 4`
	var origin string
	rows, err := q.QueryContext(ctx, originQuery, state.Table)
	if err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read the table of constraint %s after the migration: %w", state.Ref.Name, err)
	}
	if rows.Next() {
		err = rows.Scan(&origin)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read the table of constraint %s after the migration: %w", state.Ref.Name, err)
	}
	candidates, err := readCandidates(ctx, q, query, state.Table, state.Ref.Name)
	if err != nil {
		return migratorext.AddedBackOutcome{}, fmt.Errorf("failed to read constraint %s after the migration: %w", state.Ref.Name, err)
	}
	return migratorext.JudgeAddedBack(state, origin, candidates), nil
}

func readCandidates(ctx context.Context, q migratorext.RowsQueryer, query string, args ...any) ([]migratorext.AddedBackCandidate, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []migratorext.AddedBackCandidate
	for rows.Next() {
		var c migratorext.AddedBackCandidate
		if err := rows.Scan(&c.Table, &c.Definition, &c.Name, &c.Qualified); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}
