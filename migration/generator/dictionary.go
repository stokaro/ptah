package generator

import "ptah.run/core/difftypes"

func reverseDictionaries(changes []difftypes.DictionaryChange) []difftypes.DictionaryChange {
	var result []difftypes.DictionaryChange
	for _, change := range changes {
		result = append(result, difftypes.DictionaryChange{Before: change.After, After: change.Before})
	}
	return result
}
