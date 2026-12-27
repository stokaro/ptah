package viewcolumns

import (
	"fmt"

	"ptah.run/catalog"
)

// Unnamed is what a read records of a view whose column names it cannot write
// into the view's query, for the reason err gives. The view stays in the read
// with its query as stored: left out, one such view would stop every
// comparison of its database.
func Unnamed(schema, view string, err error) catalog.UnmodeledObject {
	return catalog.UnmodeledObject{
		Kind: "view column list", Schema: schema, Name: view, PropertyOf: "view",
		Reason: fmt.Sprintf("Ptah cannot write the names of its column list into its query (%v), so SQL written from this read gives its columns other names", err),
	}
}
