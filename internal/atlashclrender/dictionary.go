package atlashclrender

import "ptah.run/internal/chdictionary"

func (r *renderer) renderDictionaries() {
	for _, d := range r.db.Dictionaries {
		if _, err := chdictionary.Statement(d, false); err != nil {
			r.warn("dictionaries."+d.Name, err.Error())
			continue
		}
		r.linef("dictionary %s {", quote(d.Name))
		if schema := r.schemaFor(d.Schema); schema != "" {
			r.rawAttr(1, "schema", r.schemaRef(schema))
		}
		r.stringAttr(1, "attributes", d.Attributes)
		r.stringAttr(1, "primary_key", d.Key)
		r.stringAttr(1, "source", d.Source)
		r.stringAttr(1, "layout", d.Layout)
		r.stringAttr(1, "lifetime", d.Lifetime)
		r.line("}")
		r.line("")
	}
}
