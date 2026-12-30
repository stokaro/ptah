package generator

import "ptah.run/core/difftypes"

func reverseFullText(changes *difftypes.FullTextChanges) *difftypes.FullTextChanges {
	if changes == nil {
		return nil
	}
	return &difftypes.FullTextChanges{CatalogsAdded: changes.CatalogsRemoved, CatalogsRemoved: changes.CatalogsAdded, IndexesAdded: changes.IndexesRemoved, IndexesRemoved: changes.IndexesAdded}
}
