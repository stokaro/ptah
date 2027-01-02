package pgaggregate

import (
	"ptah.run/core/selectext"
)

// Selections is how a command's scope names an aggregate: by its name in the
// schema that holds it, under the type "aggregate".
func Selections() selectext.Extension {
	return selectext.Extension{Owner: Owner, Selections: []selectext.Selection{
		{Kind: Kind, Type: "aggregate", Naming: selectext.InSchema},
	}}
}
