package mysqlindex

import (
	"ptah.run/catalog"
	"ptah.run/core/platform/descriptor"
)

// ForeignKeyColumns reports the columns in their key positions, leaving a
// position empty when an expression, prefix, or unsupported direction cannot
// serve a foreign key. known is false when the read omitted a key position.
func ForeignKeyColumns(index catalog.Index, naming descriptor.IndexNaming) (columns []string, known bool) {
	if KindOf(index.Method) != Plain {
		return nil, true
	}
	if len(index.Parts) == 0 {
		return index.Columns, !index.KeyPartsIncomplete
	}
	columns = make([]string, len(index.Parts))
	for i, part := range index.Parts {
		columns[i] = ForeignKeyColumn(part, naming)
	}
	return columns, true
}

// ForeignKeyColumn returns a whole column with a direction the server uses
// to support a foreign key, or the empty name for an ineligible key part.
func ForeignKeyColumn(part catalog.IndexPart, naming descriptor.IndexNaming) string {
	if part.Expr != "" || part.Prefix != "" || (part.Desc && !naming.DescendingCovers) {
		return ""
	}
	return part.Name
}
