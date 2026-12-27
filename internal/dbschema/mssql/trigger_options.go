package mssql

import (
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/readscope"
)

// triggerOptionsQuery reads the triggers whose header or state holds more than
// the timing, the events and the body: one that runs as a principal, one
// created NOT FOR REPLICATION, one whose definition the server does not answer,
// and one that is disabled. Measured on SQL Server 2022,
// execute_as_principal_id is NULL for EXECUTE AS CALLER, which every trigger
// that states no principal has, -2 for OWNER, and the id of the principal for
// SELF and for a name.
const triggerOptionsQuery = `
		SELECT s.name, t.name, tr.name, tr.is_disabled, tr.is_not_for_replication,
			   ISNULL(OBJECTPROPERTY(tr.object_id, 'IsEncrypted'), 0),
			   CASE WHEN m.definition IS NULL THEN 1 ELSE 0 END,
			   m.execute_as_principal_id,
			   CASE WHEN m.execute_as_principal_id > 0 THEN USER_NAME(m.execute_as_principal_id) END
		FROM sys.triggers AS tr
		JOIN sys.objects AS t ON t.object_id = tr.parent_id AND t.type IN ('U', 'V')
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		LEFT JOIN sys.sql_modules AS m ON m.object_id = tr.object_id
		WHERE tr.is_ms_shipped = 0
		  AND (tr.is_disabled = 1 OR tr.is_not_for_replication = 1 OR m.definition IS NULL OR m.execute_as_principal_id IS NOT NULL)
		  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY s.name, t.name, tr.name`

// triggerOptions is one row [triggerOptionsQuery] reads.
type triggerOptions struct {
	schema, table, name         string
	disabled, notForReplication bool
	encrypted, hidden           bool
	principalID                 sql.NullInt64
	principal                   sql.NullString
}

// refusal says what the trigger states that Ptah cannot write back. The query
// answers no trigger that states none of it.
func (o triggerOptions) refusal() string {
	switch {
	case o.encrypted:
		return "is created WITH ENCRYPTION, and SQL Server answers no definition of it"
	case o.principalID.Valid && o.principalID.Int64 == executeAsOwner:
		return "is created WITH EXECUTE AS OWNER, and Ptah does not model the principal a trigger runs as"
	case o.principalID.Valid:
		return fmt.Sprintf("is created WITH EXECUTE AS '%s', and Ptah does not model the principal a trigger runs as", o.principal.String)
	case o.notForReplication:
		return "is created NOT FOR REPLICATION, which Ptah does not model"
	case o.disabled:
		return "is disabled, and Ptah does not write the status of a trigger on SQL Server"
	}
	return ""
}

// executeAsOwner is the principal id of EXECUTE AS OWNER.
const executeAsOwner = -2

// refuseTriggerOptions refuses a read that keeps a trigger with an option or a
// state Ptah cannot write back, naming the trigger and what it states. Read
// without it, a trigger created WITH EXECUTE AS OWNER equals a declaration that
// leaves the clause out, and the next change of its body creates one that runs
// as the caller; a disabled one is described as a trigger that fires. The SQL
// parser refuses the same options in a schema file. A trigger the run's
// selectors leave out, alone or with its table ([readscope.Settle]), stops
// nothing. A read that only reports ([readscope.Report]) names each trigger and
// refuses none.
//
// A trigger whose definition the connection may not see is no refusal, since it
// says nothing about what the trigger states. It is read without a body, and
// named among the objects Ptah does not model.
func (r *Reader) refuseTriggerOptions(ctx context.Context, schema *catalog.Database) error {
	if !readscope.Needs(ctx, readscope.Triggers) {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(triggerOptionsQuery), r.schemaArgs()...)
	if err != nil {
		return fmt.Errorf("sqlserver: read trigger options: %w", err)
	}
	defer rows.Close()

	var partials []readscope.Partial
	for rows.Next() {
		var options triggerOptions
		if err := rows.Scan(&options.schema, &options.table, &options.name, &options.disabled, &options.notForReplication,
			&options.encrypted, &options.hidden, &options.principalID, &options.principal); err != nil {
			return fmt.Errorf("sqlserver: read trigger options: %w", err)
		}
		if options.hidden && !options.encrypted {
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
				Kind: "trigger body", Schema: r.outputSchema(options.schema), Name: options.table + "." + options.name, Table: options.table,
				Reason: "the connection lacks VIEW DEFINITION on the trigger, so it is read without its body",
			})
			continue
		}
		partials = append(partials, readscope.Partial{
			Object:  readscope.Object{Kind: readscope.Triggers, Schema: options.schema, Table: options.table, Name: options.name},
			Subject: fmt.Sprintf("trigger %q on table %q", options.schema+"."+options.name, options.schema+"."+options.table),
			States:  options.refusal(),
			// A selector counts a trigger's parts from its table, and is refused
			// with a schema in front.
			Selectors: []string{options.table + "." + options.name},
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sqlserver: read trigger options: %w", err)
	}
	noted, err := readscope.Settle(ctx, r.selectable(schema), partials)
	if err != nil {
		return err
	}
	for _, partial := range noted {
		schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
			Kind: "trigger option", Schema: r.outputSchema(partial.Object.Schema), Name: partial.Object.Table + "." + partial.Object.Name,
			Table: partial.Object.Table, Reason: "the trigger " + partial.States,
		})
	}
	return nil
}
