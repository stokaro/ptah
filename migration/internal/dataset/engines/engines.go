// Package engines lists the engines the dataset loader can load into, for
// migration/dbtest to look up by dialect. The package holds no rule: each
// engine lives in its own package and states the dialect it serves.
package engines

import (
	"ptah.run/core/platform"
	"ptah.run/migration/internal/dataset"
	"ptah.run/migration/internal/dataset/pgdataset"
)

// registration pairs an engine with the canonical dialect its package states.
type registration struct {
	dialect string
	engine  dataset.Engine
}

// registered holds one entry per engine package. A new engine adds its entry
// here and names no dialect anywhere else.
var registered = []registration{
	{dialect: pgdataset.Dialect, engine: pgdataset.Engine{}},
}

// Lookup returns the engine serving dialect, which may be spelled any way
// platform.NormalizeDialect accepts.
func Lookup(dialect string) (dataset.Engine, bool) {
	name := platform.NormalizeDialect(dialect)
	for _, entry := range registered {
		if name != "" && entry.dialect == name {
			return entry.engine, true
		}
	}
	return nil, false
}
