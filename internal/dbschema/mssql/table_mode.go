package mssql

import (
	"context"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
)

// A separate read makes a missing period visible. The temporal-pair query
// refuses such a pair instead of treating its history as a separate table.
const tableModes = `
 SELECT s.name,q.name,q.is_memory_optimized,q.is_node,q.is_edge,
 ISNULL(a.name,''),ISNULL(b.name,''),ISNULL(a.is_hidden,0),ISNULL(b.is_hidden,0),
 ISNULL(hs.name,''),ISNULL(h.name,''),ISNULL(q.history_retention_period,-1),ISNULL(q.history_retention_period_unit_desc,'')
 FROM sys.tables AS q
 JOIN sys.schemas AS s ON q.schema_id=s.schema_id
 LEFT JOIN sys.periods AS period ON period.object_id=q.object_id
 LEFT JOIN sys.columns AS a ON a.object_id=q.object_id AND a.column_id=period.start_column_id
 LEFT JOIN sys.columns AS b ON b.object_id=q.object_id AND b.column_id=period.end_column_id
 LEFT JOIN sys.tables AS h ON h.object_id=q.history_table_id
 LEFT JOIN sys.schemas AS hs ON hs.schema_id=h.schema_id
 WHERE q.is_ms_shipped=0 AND (q.is_memory_optimized=1 OR q.is_node=1 OR q.is_edge=1 OR period.object_id IS NOT NULL)
 AND (` + schemaPredicatePlaceholder + `)
 ORDER BY s.name,q.name`

func (r *Reader) readTableModes(ctx context.Context, schema *catalog.Database) error {
	if len(schema.Tables) == 0 {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(tableModes), r.schemaArgs()...)
	if err != nil {
		return err
	}
	defer rows.Close()
	lookup := make(map[catalogTableKey]*catalog.Table)
	for i := range schema.Tables {
		table := &schema.Tables[i]
		lookup[catalogTableKey{schema: table.Schema, table: table.Name}] = table
	}
	history := make(map[catalogTableKey]bool)
	for rows.Next() {
		var owner, name string
		var node, edge bool
		var m schemaext.TableMode
		var p schemaext.SystemPeriod
		if err := rows.Scan(&owner, &name, &m.MemoryOptimized, &node, &edge, &p.Start, &p.End, &p.HiddenStart, &p.HiddenEnd, &p.HistorySchema, &p.HistoryTable, &p.Retention, &p.Unit); err != nil {
			return err
		}
		table := lookup[catalogTableKey{schema: r.outputSchema(owner), table: name}]
		if table == nil {
			continue
		}
		if node {
			m.Graph = "NODE"
		} else if edge {
			m.Graph = "EDGE"
		}
		if p.Start != "" && p.End != "" {
			p.Versioned = p.HistoryTable != ""
			if p.Retention <= 0 {
				p.Retention = 0
				p.Unit = ""
			} else {
				p.Unit = strings.TrimSuffix(strings.ToUpper(p.Unit), "S")
			}
			if p.Versioned {
				history[catalogTableKey{schema: r.outputSchema(p.HistorySchema), table: p.HistoryTable}] = true
			}
			m.Period = &p
		}
		table.Mode = &m
	}
	if err := rows.Err(); err != nil {
		return err
	}
	schema.Tables = slices.DeleteFunc(schema.Tables, func(t catalog.Table) bool { return history[catalogTableKey{schema: t.Schema, table: t.Name}] })
	return nil
}
func (r *Reader) hasPeriod(schema *catalog.Database, owner, name string, temporal int) bool {
	history := temporal == temporalHistory
	for _, table := range schema.Tables {
		if table.Mode == nil || table.Mode.Period == nil {
			continue
		}
		p := table.Mode.Period
		if history && p.HistorySchema == owner && p.HistoryTable == name {
			return true
		}
		if !history && table.Schema == r.outputSchema(owner) && table.Name == name {
			return true
		}
	}
	return false
}
