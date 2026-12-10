package clickhouse

import (
	"context"
	"fmt"

	"ptah.run/internal/dbreset"
)

// CleanupCatalog returns what ClickHouse's catalog answers a cleanup plan: the
// objects DropAllTables drops and the schema reader does not describe.
func (w *Writer) CleanupCatalog() dbreset.CleanupCatalog {
	return clickHouseCleanupCatalog{}
}

// clickHouseCleanupCatalog reads system.tables for a cleanup plan.
type clickHouseCleanupCatalog struct{}

// unreadCleanupObjectsQuery lists the persistent objects of a database that
// the schema reader leaves out and DropAllTables drops: a table whose engine
// keeps no rows the reader reads ([readTableEnginesPredicate]), such as Merge,
// Buffer, Null or Distributed, a dictionary, a table of the Dictionary engine,
// a live view and a window view. The views and materialized views the reader
// reads are left out here, and so is the storage of a materialized view, whose
// MergeTree engine the reader's predicate takes. An empty database parameter
// stands for the connection's current database, which DropAllTables cleans.
const unreadCleanupObjectsQuery = `
	SELECT database, name, engine, create_table_query
	FROM system.tables
	WHERE database = if(? = '', currentDatabase(), ?)
	  AND is_temporary = 0
	  AND NOT (` + readTableEnginesPredicate + `)
	  AND engine NOT IN ('View', 'MaterializedView')
	ORDER BY name
`

// Objects lists, through q, the objects of schema DropAllTables drops and the
// reader does not describe, each with the statement that drops it: DROP VIEW
// for a live or a window view, DROP DICTIONARY for a dictionary and DROP TABLE
// for every other object.
func (clickHouseCleanupCatalog) Objects(ctx context.Context, q dbreset.Querier, schema string) ([]dbreset.CleanupObject, error) {
	rows, err := q.QueryContext(ctx, unreadCleanupObjectsQuery, schema, schema)
	if err != nil {
		return nil, fmt.Errorf("inspect cleanup objects the reader does not describe: %w", err)
	}
	defer rows.Close()
	var objects []dbreset.CleanupObject
	for rows.Next() {
		var database, name, engine, createSQL string
		if err := rows.Scan(&database, &name, &engine, &createSQL); err != nil {
			return nil, fmt.Errorf("scan cleanup object: %w", err)
		}
		dropKind, _ := cleanupDropKind(engine, createSQL)
		kind := map[string]string{"VIEW": "view", "DICTIONARY": "dictionary", "TABLE": "table"}[dropKind]
		objects = append(objects, dbreset.CleanupObject{
			Kind:      kind,
			Schema:    database,
			Name:      name,
			Statement: "DROP " + dropKind + " IF EXISTS " + quoteQualifiedIdent(database, name) + " SYNC",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate cleanup objects: %w", err)
	}
	return objects, nil
}

// ViewDepths answers nothing: DropAllTables drops every view before the
// tables, and a ClickHouse view holds nothing it reads.
func (clickHouseCleanupCatalog) ViewDepths(context.Context, dbreset.Querier, string) ([]dbreset.ViewDepth, error) {
	return nil, nil
}

// LockRelations takes no lock: ClickHouse runs no cleanup in a transaction.
func (clickHouseCleanupCatalog) LockRelations(context.Context, dbreset.Executor, []dbreset.Relation) error {
	return nil
}
