package atlashclrender

import "ptah.run/core/schemamodel"

func (r *renderer) renderFullTextCatalogs() {
	for _, c := range r.db.FullTextCatalogs {
		r.linef("fulltext_catalog %s {", quote(c.Name))
		if c.Default {
			r.rawAttr(1, "default", "true")
		}
		r.line("}")
		r.line("")
	}
}
func (r *renderer) renderFullText(table schemamodel.Table) {
	for _, i := range r.db.FullTextIndexes {
		if i.Schema != table.Schema || i.Table != table.Name {
			continue
		}
		r.line("  fulltext {")
		r.rawAttr(2, "columns", columnRefs(i.Columns))
		if i.Catalog != "" {
			r.stringAttr(2, "catalog", i.Catalog)
		}
		if i.Primary {
			r.rawAttr(2, "primary_key", "true")
		} else {
			r.rawAttr(2, "unique_key", "index."+i.Key)
		}
		r.line("  }")
	}
}
