package oracle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/oracletrigger"
	"ptah.run/internal/sqlident"
)

// triggerQuery reads the triggers the schema owns.
//
// A trigger Oracle created for a constraint, which ALL_OBJECTS marks GENERATED
// Y, goes with its table and is not one a schema declares, so it is left out,
// as the dev cleanup leaves it out. A trigger in the recycle bin, named BIN$,
// is already dropped. ordered counts the FOLLOWS and PRECEDES clauses the
// trigger states, which the model does not hold.
//
// TRIGGER_BODY is a LONG, so it is selected bare and last: NVL over it answers
// ORA-00932, as over DATA_DEFAULT in columnQuery. The driver reads it whole: a
// 47 KB body reads back as written on Oracle 21.3 and 23.26.4.
//
// WHEN_CLAUSE and DESCRIPTION are VARCHAR2(4000), and each holds the whole
// value. Measured on 21.3 and 23.26.4, CREATE TRIGGER refuses a WHEN condition
// longer than 4000 bytes with ORA-04096 and a header whose description would
// be longer with ORA-04086, both counted in bytes, so no trigger has a value
// these columns cut. A value of exactly 4000 bytes is complete.
const triggerQuery = `
SELECT t.trigger_name, t.trigger_type, t.triggering_event, t.base_object_type,
       NVL(t.table_owner, ' '), NVL(t.table_name, ' '), t.referencing_names, t.when_clause,
       t.status, t.action_type, t.crossedition, t.description,
       (SELECT COUNT(*) FROM all_trigger_ordering g
        WHERE g.trigger_owner = t.owner AND g.trigger_name = t.trigger_name) AS ordered,
       t.trigger_body
FROM all_triggers t
JOIN all_objects o ON o.owner = t.owner AND o.object_name = t.trigger_name
                  AND o.object_type = 'TRIGGER' AND o.generated = 'N'
WHERE t.owner = :1
  AND t.trigger_name NOT LIKE 'BIN$%'
ORDER BY t.trigger_name`

// triggerColumnQuery reads the columns of each trigger's UPDATE OF list.
// ALL_TRIGGER_COLS also lists every column the body reads or writes, with
// COLUMN_LIST NO.
const triggerColumnQuery = `
SELECT c.trigger_name, c.column_name
FROM all_trigger_cols c
WHERE c.trigger_owner = :1
  AND c.column_list = 'YES'
ORDER BY c.trigger_name, c.column_name`

// triggerRow is one row of triggerQuery.
type triggerRow struct {
	name, kind, event, base           string
	tableOwner, table                 string
	referencing, when                 sql.NullString
	status, action, edition, describe sql.NullString
	ordered                           int
	body                              sql.NullString
}

// readTriggers reads the schema's triggers into schema.Triggers, and records
// each trigger the model cannot hold as one it does not describe: a compound
// trigger, a trigger on the schema, the database or a nested table column, one
// whose body is a CALL, a crossedition trigger, one that states FOLLOWS or
// PRECEDES, and one on a table of another schema. Each such record names the
// trigger and why, so a report of no differences does not read as one that
// compared it. A target without the triggers capability reads none.
func (r *Reader) readTriggers(ctx context.Context, schema *catalog.Database) error {
	if !r.caps.Has(capability.Triggers) {
		return nil
	}
	columns, err := r.readTriggerColumns(ctx)
	if err != nil {
		return err
	}
	rows, err := r.readTriggerRows(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		trigger, refusal := r.triggerFromRow(row, columns[row.name])
		if refusal != nil {
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, *refusal)
			continue
		}
		schema.Triggers = append(schema.Triggers, trigger)
	}
	return nil
}

// readTriggerRows runs triggerQuery and reads every row before it returns,
// since go-ora answers a second query with EOF while a result set has rows
// left to read.
func (r *Reader) readTriggerRows(ctx context.Context) ([]triggerRow, error) {
	result, err := r.db.QueryContext(ctx, triggerQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer result.Close()
	var rows []triggerRow
	for result.Next() {
		var row triggerRow
		if err := result.Scan(&row.name, &row.kind, &row.event, &row.base, &row.tableOwner, &row.table,
			&row.referencing, &row.when, &row.status, &row.action, &row.edition, &row.describe,
			&row.ordered, &row.body); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, result.Err()
}

// readTriggerColumns returns the columns of each trigger's UPDATE OF list,
// keyed by the trigger's stored name.
func (r *Reader) readTriggerColumns(ctx context.Context) (map[string][]string, error) {
	rows, err := r.db.QueryContext(ctx, triggerColumnQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := make(map[string][]string)
	for rows.Next() {
		var trigger, column string
		if err := rows.Scan(&trigger, &column); err != nil {
			return nil, err
		}
		columns[trigger] = append(columns[trigger], column)
	}
	return columns, rows.Err()
}

// triggerFromRow is the trigger row describes, or the record of a trigger the
// model cannot hold. updateColumns are the stored names of its UPDATE OF list.
func (r *Reader) triggerFromRow(row triggerRow, updateColumns []string) (catalog.Trigger, *catalog.UnmodeledObject) {
	spell := func(name string) string { return sqlident.CatalogName(platform.Oracle, name) }
	unmodeled := func(kind, reason string) *catalog.UnmodeledObject {
		object := catalog.UnmodeledObject{Kind: kind, Name: spell(row.name), Reason: reason}
		if strings.TrimSpace(row.table) != "" && r.local(row.tableOwner) == "" {
			object.Table = spell(row.table)
		}
		return &object
	}
	shape, err := oracletrigger.Classify(oracletrigger.Catalog{
		Type: row.kind, BaseObject: row.base, Action: row.action.String, Crossedition: row.edition.String,
		Ordered: row.ordered > 0, Referencing: row.referencing.String,
	})
	if err != nil {
		if refusal, ok := errors.AsType[*oracletrigger.NotModeled](err); ok {
			return catalog.Trigger{}, unmodeled(refusal.Kind, refusal.Reason)
		}
		return catalog.Trigger{}, unmodeled("trigger", err.Error())
	}
	if r.local(row.tableOwner) != "" {
		return catalog.Trigger{}, unmodeled("trigger",
			fmt.Sprintf("it fires on %s.%s, a table of another schema, which a declaration in this schema does not name", row.tableOwner, row.table))
	}
	spelled := make([]string, 0, len(updateColumns))
	for _, column := range oracletrigger.UpdateColumnsInOrder(row.describe.String, updateColumns) {
		spelled = append(spelled, spell(column))
	}
	return catalog.Trigger{
		Name:     row.name,
		Table:    row.table,
		Timing:   shape.Timing,
		Event:    oracletrigger.Events(row.event, spelled),
		ForEach:  shape.ForEach,
		Body:     strings.TrimSpace(row.body.String),
		When:     strings.TrimSpace(row.when.String),
		OldAlias: shape.OldAlias,
		NewAlias: shape.NewAlias,
		Disabled: strings.EqualFold(strings.TrimSpace(row.status.String), "DISABLED"),
	}, nil
}
