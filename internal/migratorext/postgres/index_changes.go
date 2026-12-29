package postgres

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
)

// freedByChange identifies a name a later conditional create can reuse.
// A column drop frees only indexes that depend on the column.
func freedByChange(tokens []lexer.Token) (migratorext.IndexRef, bool) {
	var zero migratorext.IndexRef
	if len(tokens) < 3 {
		return zero, false
	}
	drop := tokens[0].MatchIdentifierValue("DROP")
	if !drop && !tokens[0].MatchIdentifierValue("ALTER") {
		return zero, false
	}
	table := tokens[1].MatchIdentifierValue("TABLE")
	if !table && (drop || !tokens[1].MatchIdentifierValue("INDEX")) {
		return zero, false
	}
	rest := skipIfExists(tokens[2:])
	rest = skipKeywordToken(rest, "ONLY")
	ref, tail, ok := postgresAttachmentTarget(rest)
	if !ok {
		return zero, false
	}
	if !table {
		if len(tail) < 3 || !tail[0].MatchIdentifierValue("RENAME") || !tail[1].MatchIdentifierValue("TO") {
			return zero, false
		}
		ref.Name, ref.Table, ref.Renamed = ref.Table, "", true
		return ref, true
	}
	if drop {
		return ref, true
	}
	if len(tail) < 2 || !tail[0].MatchIdentifierValue("DROP") || tail[1].MatchIdentifierValue("CONSTRAINT") {
		return zero, false
	}
	column := skipIfExists(skipKeywordToken(tail[1:], "COLUMN"))
	if len(column) == 0 {
		return zero, false
	}
	ref.DroppedColumn, ok = postgresIdentifierValue(column[0])
	return ref, ok
}

func skipIfExists(tokens []lexer.Token) []lexer.Token {
	if len(tokens) >= 2 && tokens[0].MatchIdentifierValue("IF") && tokens[1].MatchIdentifierValue("EXISTS") {
		return tokens[2:]
	}
	return tokens
}

func indexesOnDroppedTarget(ctx context.Context, q migratorext.RowsQueryer, ref migratorext.IndexRef) ([]migratorext.IndexName, error) {
	target, err := postgresIndexGuard.ResolveTarget(ctx, q, ref)
	if err != nil || !target.TargetFound {
		return nil, err
	}
	query := sqlutil.Rebind(platform.Postgres, `
		SELECT i.relname
		FROM pg_catalog.pg_class t
		JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
		JOIN pg_catalog.pg_index x ON x.indrelid=t.oid
		JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
		WHERE n.nspname=? AND t.relname=? AND (?::text='' OR EXISTS (
			SELECT 1 FROM pg_catalog.pg_attribute a
			WHERE a.attrelid=t.oid AND a.attname=? AND a.attnum=ANY(x.indkey)
		))`)
	rows, err := q.QueryContext(ctx, query, target.TargetSchema, target.TargetTable, ref.DroppedColumn, ref.DroppedColumn)
	if err != nil {
		return nil, fmt.Errorf("inspect indexes on dropped target: %w", err)
	}
	defer rows.Close()
	var names []migratorext.IndexName
	for rows.Next() {
		name := migratorext.IndexName{Schema: target.TargetSchema}
		if err := rows.Scan(&name.Name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// Refresh resolves a usable index by its catalog identity. Renaming a table,
// moving it to a new schema and renaming an index all preserve that identity.
func (indexGuard) Refresh(ctx context.Context, q migratorext.RowsQueryer, identity migratorext.IndexState) (migratorext.IndexState, error) {
	ref := migratorext.IndexRef{Schema: identity.TargetSchema, Table: identity.TargetTable, Name: identity.Name}
	if identity.RelationID == "" {
		return indexState(ctx, q, ref)
	}
	query := sqlutil.Rebind(platform.Postgres, `
		SELECT n.nspname, t.relname, i.relname
		FROM pg_catalog.pg_index x
		JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
		JOIN pg_catalog.pg_class t ON t.oid=x.indrelid
		JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
		WHERE x.indexrelid=?::oid`)
	rows, err := q.QueryContext(ctx, query, identity.RelationID)
	if err != nil {
		return migratorext.IndexState{}, fmt.Errorf("resolve observed index: %w", err)
	}
	observed := rows.Next()
	if observed {
		if err := rows.Scan(&ref.Schema, &ref.Table, &ref.Name); err != nil {
			_ = rows.Close()
			return migratorext.IndexState{}, err
		}
	}
	if err := rows.Err(); err != nil {
		return migratorext.IndexState{}, err
	}
	if err := rows.Close(); err != nil {
		return migratorext.IndexState{}, err
	}
	// When the OID disappears, look up the original name so the error
	// can still tell the operator which non-index relation occupies it.
	state, err := indexState(ctx, q, ref)
	if err != nil || state.RelationID == identity.RelationID || (state.RelationExists && !isIndex(state)) {
		return state, err
	}
	// A replacement may have the original name and a different definition.
	// Never let its state stand in for the index the statement observed.
	return migratorext.IndexState{
		TargetFound:  identity.TargetFound,
		TargetSchema: identity.TargetSchema,
		TargetTable:  identity.TargetTable,
		RelationID:   identity.RelationID,
		Name:         identity.Name,
	}, nil
}
