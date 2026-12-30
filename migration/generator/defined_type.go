package generator

import "ptah.run/core/difftypes"

func reverseDefinedTypes(changes []difftypes.DefinedTypeChange) []difftypes.DefinedTypeChange {
	var result []difftypes.DefinedTypeChange
	for _, change := range changes {
		result = append(result, difftypes.DefinedTypeChange{Before: change.After, After: change.Before})
	}
	return result
}
