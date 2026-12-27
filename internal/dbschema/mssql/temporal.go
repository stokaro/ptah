package mssql

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/readscope"
)

// temporalQuery reads the tables system versioning covers: a table that is
// versioned, the table that keeps its history, with the table it belongs to, and
// a table that has a period and no versioning.
const temporalQuery = `
		SELECT s.name, t.name, t.temporal_type, os.name, owner.name
		FROM sys.tables AS t
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		LEFT JOIN sys.tables AS owner ON owner.history_table_id = t.object_id
		LEFT JOIN sys.schemas AS os ON os.schema_id = owner.schema_id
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
// read that only reports ([readscope.Report]) refuses nothing, and neither does
// a cleanup: the writer turns versioning off and drops both.
func (r *Reader) recordTemporalTables(ctx context.Context, schema *catalog.Database) error {
	if !readscope.Needs(ctx, readscope.Tables) || readscope.IsReport(ctx) {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(temporalQuery), r.schemaArgs()...)
	if err != nil {
		return fmt.Errorf("sqlserver: read temporal tables: %w", err)
	}
	defer rows.Close()

	scope := readscope.Read{Dialect: platform.SQLServer, Current: r.schema, DevNamesMatch: true}
	var refusals []error
	for rows.Next() {
		var schemaName, tableName string
		var temporal int
		var ownerSchema, ownerName sql.NullString
		if err := rows.Scan(&schemaName, &tableName, &temporal, &ownerSchema, &ownerName); err != nil {
			return fmt.Errorf("sqlserver: read temporal tables: %w", err)
		}
		table := schemaName + "." + tableName
		var why string
		switch temporal {
		case temporalVersioned:
			why = fmt.Sprintf("table %q is system-versioned (SYSTEM_VERSIONING = ON)", table)
		case temporalHistory:
			why = fmt.Sprintf("table %q holds the history of the system-versioned table %q",
				table, cmp.Or(ownerSchema.String, schemaName)+"."+ownerName.String)
		default:
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
				Kind: "system-time period", Schema: r.outputSchema(schemaName), Name: tableName, Table: tableName,
				Reason: "Ptah does not model PERIOD FOR SYSTEM_TIME, so SQL written from this read creates its columns as ordinary ones",
			})
			continue
		}
		scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: schemaName, Name: tableName})
		refusals = append(refusals, fmt.Errorf("%w: %s, which Ptah does not model; "+
			"leave the table and its history table out of the run with --exclude", ptaherr.ErrUnsupportedFeature, why))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sqlserver: read temporal tables: %w", err)
	}
	for position, kept := range readscope.Keeps(ctx, scope) {
		if kept {
			return refusals[position]
		}
	}
	return nil
}
