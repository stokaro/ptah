package atlashclrender

import (
	"strings"

	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlmode"
)

func (r *renderer) clusteredColumnstore(method string) bool {
	return mssqlindex.WholeTable(r.dialect, method)
}
func (r *renderer) renderSpecialIndex(method string) bool {
	if !mssqlmode.Enabled(r.dialect) {
		return false
	}
	switch method {
	case mssqlindex.Columnstore, mssqlindex.Secondary:
		r.rawAttr(2, "type", "COLUMNSTORE")
		if method == mssqlindex.Secondary {
			r.rawAttr(2, "nonclustered", "true")
		}
	case "PRIMARY XML":
		r.rawAttr(2, "type", "XML")
	default:
		if !strings.HasPrefix(method, "SPATIAL") {
			return false
		}
		r.rawAttr(2, "type", "SPATIAL")
		if scheme, ok := strings.CutPrefix(method, "SPATIAL "); ok {
			r.rawAttr(2, "tessellation_scheme", scheme)
		}
	}
	return true
}
