package clickhouse

import (
	"context"
	"fmt"
	"slices"
	"strings"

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
// for every other object. The storage table of a materialized view is listed
// too, as an implicit table its view owns: the plan drops it before the view,
// in the order DropAllTables drops in ([storagePriority]), and a selection
// keeps or drops it with its view.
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
			Statement: "DROP " + dropKind + " IF EXISTS " + quoteQualifiedIdent(database, name) + cleanupDropTail(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate cleanup objects: %w", err)
	}
	inventory, err := readCleanupObjects(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	for _, object := range inventory {
		if object.owner == "" {
			continue
		}
		objects = append(objects, dbreset.CleanupObject{
			Kind:      "table",
			Schema:    object.database,
			Table:     object.owner,
			Name:      object.name,
			Implicit:  true,
			Statement: object.statement,
		})
	}
	return objects, nil
}

// ViewDepths answers a depth for every object of schema, views, dictionaries
// and tables alike, in the order DropAllTables drops them ([cleanupDropOrder]):
// the first it drops has the greatest depth. The plan then executes, and
// db drop-all prints, the order the reset runs: a Dictionary-engine table
// before the dictionary it reads, and a dictionary before the table it reads,
// as the server's loading dependencies require (code 630).
func (clickHouseCleanupCatalog) ViewDepths(ctx context.Context, q dbreset.Querier, schema string) ([]dbreset.ViewDepth, error) {
	objects, err := readCleanupObjects(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	ordered := cleanupDropOrder(objects)
	depths := make([]dbreset.ViewDepth, 0, len(ordered))
	for index, object := range ordered {
		depths = append(depths, dbreset.ViewDepth{Kind: object.kind, Name: object.name, Depth: len(ordered) - index})
	}
	return depths, nil
}

// CleanupCollateral lists, through q, the tables of database that the server
// drops with a materialized view named in views when a cleanup drops the
// view, each with the view: on 24.10, a table under the former name of a
// storage moved to another database ([formerStorageTables]). A cleanup that
// keeps such a table is refused before it drops anything. An empty database
// is the connection's current one.
//
// The refusal holds on every line, 26.11 included, where DROP VIEW leaves the
// table: the cleanup does not read which line it runs on, and only a storage
// moved out of its database by hand meets it.
func (w *Writer) CleanupCollateral(ctx context.Context, q dbreset.Querier, database string, views []string) ([]dbreset.Dependent, error) {
	read, err := readViewStorageObjects(ctx, q, database)
	if err != nil {
		return nil, err
	}
	var collateral []dbreset.Dependent
	for table, view := range formerStorageTables(read.objects) {
		if slices.Contains(views, view) {
			collateral = append(collateral, dbreset.Dependent{Source: view, Name: table, Kind: "table"})
		}
	}
	slices.SortFunc(collateral, func(a, b dbreset.Dependent) int { return strings.Compare(a.Name, b.Name) })
	return collateral, nil
}

// LockRelations takes no lock: ClickHouse runs no cleanup in a transaction.
func (clickHouseCleanupCatalog) LockRelations(context.Context, dbreset.Executor, []dbreset.Relation) error {
	return nil
}
