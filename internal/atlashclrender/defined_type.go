package atlashclrender

func (r *renderer) renderDefinedTypes() {
	for _, d := range r.db.DefinedTypes {
		kind := "type_alias"
		if len(d.Columns) > 0 {
			kind = "type_table"
		}
		r.linef("%s %s {", kind, quote(d.Name))
		if schema := r.schemaFor(d.Schema); schema != "" {
			r.rawAttr(1, "schema", r.schemaRef(schema))
		}
		if d.Base != "" {
			r.rawAttr(1, "type", sqlCall(d.Base))
		}
		if d.Nullable {
			r.rawAttr(1, "null", "true")
		}
		if d.MemoryOptimized {
			r.rawAttr(1, "memory_optimized", "true")
		}
		for _, col := range d.Columns {
			r.linef("  column %s {", quote(col.Name))
			r.rawAttr(2, "type", sqlCall(col.Type))
			if col.Nullable {
				r.rawAttr(2, "null", "true")
			}
			r.line("  }")
		}
		if len(d.PrimaryKey) > 0 {
			r.line("  primary_key {")
			r.rawAttr(2, "columns", columnRefs(d.PrimaryKey))
			r.line("  }")
		}
		r.line("}")
		r.line("")
	}
}
