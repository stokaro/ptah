// Package pgindexstorage owns which PostgreSQL index storage parameters an
// Atlas-compatible HCL document has an attribute for, and the one switch that
// lets a document hold the others.
//
// The reader of a database records every parameter, and SQL spells every one.
// The Atlas-compatible HCL surface has a slot for `pages_per_range` alone, which
// the pinned community binary spells `page_per_range`. Measured on PostgreSQL
// 17.10, `fillfactor`, `deduplicate_items`, `buffering`, `fastupdate`,
// `gin_pending_list_limit` and `autosummarize` have no slot there, and that
// binary drops all of them too: `CREATE INDEX i ON t (name) WITH (fillfactor = 70)`
// comes back from it as `CREATE INDEX "i" ON "t" ("name")`.
//
// So by default the HCL writer names the parameters it leaves out, and an index
// read from HCL says that its source cannot state them
// ([ptah.run/core/schemamodel.IndexUnstated]). With the switch on, the document
// carries every parameter in storage_params, and it is a Ptah document rather
// than one the community binary also reads (stokaro/ptah#2183).
package pgindexstorage

import (
	"slices"

	"ptah.run/internal/envbool"
)

// EnvVar lets an HCL document hold every storage parameter of an index.
//
// Gated rather than Retained: it moves the HCL surface off the shape the pinned
// community binary reads, which is exactly what [envbool.Gated] marks. Default
// false, like every other toggle in this tree, so a typo lands on the parity
// behavior rather than silently producing documents that binary cannot parse.
const EnvVar = "PTAH_POSTGRES_INDEX_STORAGE_PARAMS"

var carryAll = envbool.New(EnvVar, false, envbool.Gated)

// compatibleParams are the parameters the Atlas-compatible document has an
// attribute for.
var compatibleParams = []string{"pages_per_range"}

// CarryAll reports whether an HCL document holds every storage parameter.
func CarryAll() (bool, error) {
	return carryAll.Resolve()
}

// HasCompatibleSlot reports whether a parameter has an attribute on the
// Atlas-compatible HCL surface, whatever the switch says. The HCL writer uses
// it to decide what to name as left out, and the comparison to decide which
// parameters every source can state.
func HasCompatibleSlot(name string) bool {
	return slices.Contains(compatibleParams, name)
}
