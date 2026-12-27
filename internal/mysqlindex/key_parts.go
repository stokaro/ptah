package mysqlindex

import (
	"slices"

	"ptah.run/catalog"
)

// HasKeyPartOptions reports whether an index has an expression, prefix
// length or direction that a catalog constraint's column list cannot carry.
func HasKeyPartOptions(index catalog.Index) bool {
	return slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool {
		return part.Expr != "" || part.Prefix != "" || part.Desc
	})
}
