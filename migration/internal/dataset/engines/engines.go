// Package engines lists the engines the dataset loader can load into, for
// migration/dbtest to look up by dialect. The package holds no rule: each
// engine lives in its own package and states the dialect it serves.
package engines

import (
	"ptah.run/core/platform"
	"ptah.run/migration/internal/dataset"
	"ptah.run/migration/internal/dataset/pgdataset"
)

// Lookup returns the engine serving dialect, which may be spelled any way
// platform.NormalizeDialect accepts.
func Lookup(dialect string) (dataset.Engine, bool) {
	name := platform.NormalizeDialect(dialect)
	if name != "" && name == pgdataset.Dialect {
		return pgdataset.Engine{}, true
	}
	return nil, false
}
