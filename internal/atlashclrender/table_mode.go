package atlashclrender

import (
	"strconv"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

func (r *renderer) renderTableMode(t schemamodel.Table) {
	m := t.Mode
	if m == nil {
		return
	}
	if m.MemoryOptimized {
		r.rawAttr(1, "memory_optimized", "true")
	}
	if m.Graph != "" {
		r.rawAttr(1, "graph", m.Graph)
	}
	p := m.Period
	if p == nil {
		return
	}
	r.line("  period \"system_time\" {")
	r.rawAttr(2, "type", "SYSTEM_TIME")
	r.rawAttr(2, "start", columnRef(p.Start))
	r.rawAttr(2, "end", columnRef(p.End))
	r.line("  }")
	if !p.Versioned {
		return
	}
	r.line("  system_versioned {")
	if p.HistoryTable != "" {
		r.stringAttr(2, "history_table", tableref.Canonical(p.HistorySchema, p.HistoryTable))
	}
	if p.Retention > 0 {
		r.rawAttr(2, "retention", strconv.Itoa(p.Retention))
		r.rawAttr(2, "retention_unit", p.Unit)
	}
	r.line("  }")
}
func (r *renderer) renderBoundary(m *schemaext.TableMode, column string) {
	if m == nil || m.Period == nil {
		return
	}
	p := m.Period
	switch column {
	case p.Start:
		r.boundary("ROW_START", p)
	case p.End:
		r.boundary("ROW_END", p)
	}
}
func (r *renderer) boundary(kind string, p *schemaext.SystemPeriod) {
	hidden := kind == "ROW_START" && p.HiddenStart || kind == "ROW_END" && p.HiddenEnd
	r.line("    generated_always {")
	r.rawAttr(3, "as", kind)
	if hidden {
		r.rawAttr(3, "hidden", "true")
	}
	r.line("    }")
}
