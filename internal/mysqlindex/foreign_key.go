package mysqlindex

import "ptah.run/catalog"

// ForeignKeyColumns reports the columns in their key positions, leaving a
// position empty when an expression, prefix, or unsupported direction cannot
// serve a foreign key. known is false when the read omitted a key position.
func ForeignKeyColumns(index catalog.Index, descendingCovers bool) (columns []string, known bool) {
	if KindOf(index.Method) != Plain {
		return nil, true
	}
	if len(index.Parts) == 0 {
		return index.Columns, !index.KeyPartsIncomplete
	}
	columns = make([]string, len(index.Parts))
	for i, part := range index.Parts {
		columns[i] = ForeignKeyColumn(part.Name, part.Expr, part.Prefix, part.Desc, descendingCovers)
	}
	return columns, true
}

// ForeignKeyColumn returns a whole column with a direction the server uses
// to support a foreign key, or the empty name for an ineligible key part.
func ForeignKeyColumn(name, expression, prefix string, descending, descendingCovers bool) string {
	if expression != "" || prefix != "" || (descending && !descendingCovers) {
		return ""
	}
	return name
}
