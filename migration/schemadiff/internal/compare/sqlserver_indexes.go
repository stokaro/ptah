package compare

import (
	"ptah.run/core/difftypes"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlmode"
)

// An ordinary index declaration alone does not manage a table's special
// indexes. Existing schema files can then keep a columnstore, primary XML
// or spatial index without naming it. A same-name change remains explicit.
func specialIndexesByTable(dialect string, desired map[difftypes.IndexRef]generatedIndexEntry) map[string]bool {
	if !mssqlmode.Enabled(dialect) {
		return nil
	}
	result := make(map[string]bool)
	for ref, index := range desired {
		if mssqlindex.Special(index.index.Type) {
			result[ref.TableName] = true
		}
	}
	return result
}
