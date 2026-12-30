package mssql

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/readscope"
)

// temporalQuery reads the tables system versioning covers: a table that is
// versioned, with its history table, the table that keeps the history, with the
// table it belongs to, and a table that has a period and no versioning.
const temporalQuery = `
		SELECT s.name, t.name, t.temporal_type, COALESCE(os.name, hs.name), COALESCE(owner.name, h.name)
		FROM sys.tables AS t
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		LEFT JOIN sys.tables AS owner ON owner.history_table_id = t.object_id
		LEFT JOIN sys.schemas AS os ON os.schema_id = owner.schema_id
		LEFT JOIN sys.tables AS h ON h.object_id = t.history_table_id
		LEFT JOIN sys.schemas AS hs ON hs.schema_id = h.schema_id
		WHERE t.is_ms_shipped = 0
		  AND (t.temporal_type <> 0 OR EXISTS (SELECT 1 FROM sys.periods AS p WHERE p.object_id = t.object_id))
		  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY s.name, t.name`

// The values of sys.tables.temporal_type.
const (
	temporalHistory   = 1
	temporalVersioned = 2
)

// recordTemporalTables refuses a read that keeps a system-versioned table or its
// history table, naming the table, and records a table that has a period and no
// versioning among the objects Ptah does not model.
//
// No declaration can state system versioning. SQL written from a read would
// create the table without its history, and a schema that declares the table
// alone would drop the history table. Both tables are read like any other, so a
// run whose selectors leave both out ([readscope.Keeps]) drops them with their
// keys after the read, and the rest of the database reads. The refusal is the
// one the MySQL reader gives a MariaDB table created WITH SYSTEM VERSIONING. A
// read that only reports ([readscope.Report]) names both tables and refuses
// nothing, and neither does a cleanup: the writer turns versioning off and drops
// both.
func (r *Reader) recordTemporalTables(ctx context.Context, schema *catalog.Database) error {
	if !readscope.Needs(ctx, readscope.Tables) {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(temporalQuery), r.schemaArgs()...)
	if err != nil {
		return fmt.Errorf("sqlserver: read temporal tables: %w", err)
	}
	defer rows.Close()

	var partials []readscope.Partial
	for rows.Next() {
		var schemaName, tableName string
		var temporal int
		var ownerSchema, ownerName sql.NullString
		if err := rows.Scan(&schemaName, &tableName, &temporal, &ownerSchema, &ownerName); err != nil {
			return fmt.Errorf("sqlserver: read temporal tables: %w", err)
		}
		if r.hasPeriod(schema, schemaName, tableName, temporal == temporalHistory) {
			continue
		}
		table := readscope.Object{Kind: readscope.Tables, Schema: schemaName, Name: tableName}
		partial := readscope.Partial{
			Object: table, Subject: fmt.Sprintf("table %q", schemaName+"."+tableName), Selectors: []string{schemaName + "." + tableName},
		}
		// The row names the other table of the pair: the history table of a
		// versioned one, and the versioned table a history table belongs to.
		if ownerName.Valid {
			partial.Selectors = append(partial.Selectors, cmp.Or(ownerSchema.String, schemaName)+"."+ownerName.String)
		}
		switch temporal {
		case temporalVersioned:
			partial.States = "is system-versioned (SYSTEM_VERSIONING = ON), but its period or history metadata is incomplete"
		case temporalHistory:
			partial.States = fmt.Sprintf("holds the history of the system-versioned table %q, whose period metadata is incomplete",
				cmp.Or(ownerSchema.String, schemaName)+"."+ownerName.String)
		default:
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
				Kind: "system-time period", Schema: r.outputSchema(schemaName), Name: tableName, Table: tableName,
				Reason: "the catalog does not identify both PERIOD FOR SYSTEM_TIME columns",
			})
			continue
		}
		partials = append(partials, partial)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sqlserver: read temporal tables: %w", err)
	}
	noted, err := readscope.Settle(ctx, r.selectable(schema), partials)
	if err != nil {
		return err
	}
	for _, partial := range noted {
		schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
			Kind: "system versioning", Schema: r.outputSchema(partial.Object.Schema), Name: partial.Object.Name, Table: partial.Object.Name,
			Reason: "the table " + partial.States,
		})
	}
	return nil
}

// defaultSchema is the schema whose name [Reader.outputSchema] leaves out.
const defaultSchema = "dbo"

// selectable is what the run's selectors are asked about beside an object the
// read may refuse: every table and view read so far, since a trigger leaves with
// its table and an include selector names the tables it keeps.
func (r *Reader) selectable(schema *catalog.Database) readscope.Read {
	read := readscope.Read{Dialect: platform.SQLServer, Current: r.schema, DevNamesMatch: true}
	for _, table := range schema.Tables {
		read.Objects = append(read.Objects, readscope.Object{Kind: readscope.Tables, Schema: cmp.Or(table.Schema, defaultSchema), Name: table.Name})
	}
	for _, view := range schema.Views {
		read.Objects = append(read.Objects, readscope.Object{Kind: readscope.Views, Schema: cmp.Or(view.Schema, defaultSchema), Name: view.Name})
	}
	return read
}
