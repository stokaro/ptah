package mssql

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

func modeKey(t *ast.CreateTableNode, line string, primary bool) string {
	if t.Mode == nil || !t.Mode.MemoryOptimized || !primary || strings.Contains(line, "PRIMARY KEY NONCLUSTERED") {
		return line
	}
	return strings.Replace(line, "PRIMARY KEY", "PRIMARY KEY NONCLUSTERED", 1)
}
func rowBoundary(p *schemaext.SystemPeriod, column *ast.ColumnNode) (string, bool, error) {
	var kind string
	var hidden bool
	switch column.Name {
	case p.Start:
		kind, hidden = "START", p.HiddenStart
	case p.End:
		kind, hidden = "END", p.HiddenEnd
	default:
		return "", false, nil
	}
	if column.Nullable || column.Primary || column.Unique || column.GeneratedExpression != "" || column.AutoInc {
		return "", true, fmt.Errorf("invalid PERIOD FOR SYSTEM_TIME column %s", column.Name)
	}
	parts := []string{"  " + escapeIdentifier(column.Name), columnTypeFor(column), "GENERATED ALWAYS AS ROW", kind}
	if hidden {
		parts = append(parts, "HIDDEN")
	}
	parts = append(parts, "NOT NULL")
	appendDefault(&parts, column)
	line, err := withColumnRules(parts, column)
	return line, true, err
}
func modeSQL(t *ast.CreateTableNode) string {
	m := t.Mode
	if m == nil {
		return ""
	}
	if m.Graph != "" {
		return " AS " + m.Graph
	}
	var options []string
	if m.MemoryOptimized {
		options = append(options, "MEMORY_OPTIMIZED = ON")
	}
	if p := m.Period; p != nil && p.Versioned {
		var history []string
		if p.HistoryTable != "" {
			ref, _ := tableref.Parse(t.Name)
			schema := cmp.Or(p.HistorySchema, ref.Schema, "dbo")
			history = append(history, "HISTORY_TABLE = "+escapeIdentifier(schema)+"."+escapeIdentifier(p.HistoryTable))
		}
		if p.Retention > 0 {
			history = append(history, fmt.Sprintf("HISTORY_RETENTION_PERIOD = %d %s", p.Retention, p.Unit))
		}
		clause := "SYSTEM_VERSIONING = ON"
		if len(history) > 0 {
			clause += " (" + strings.Join(history, ", ") + ")"
		}
		options = append(options, clause)
	}
	if len(options) == 0 {
		return ""
	}
	return " WITH (" + strings.Join(options, ", ") + ")"
}
