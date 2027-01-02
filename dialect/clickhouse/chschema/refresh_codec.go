package chschema

import (
	_ "embed" // Embed the exact definition bound to refresh schedules.
	"encoding/json"
	"slices"

	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

//go:embed refresh-codecs.json
var refreshDefinition []byte

// refreshShape is the wire object of a schedule in both representations.
var refreshShape = schemaext.ObjectShape{Name: "ClickHouse refresh",
	Allowed: []string{"mode", "interval", "offset", "randomize", "depends_on", "append"}, Required: []string{"mode", "interval"}}

// RefreshWireDefinition returns an independent description of both refresh
// models.
func RefreshWireDefinition() json.RawMessage { return slices.Clone(refreshDefinition) }

// RefreshCodecs returns strict versioned codecs for desired and observed
// refresh schedules. Every refusal is a [schemaext.InvalidModelError].
// Registration understands the model but grants no target or server support.
func RefreshCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredRefresh]{
			Prototype: &DesiredRefresh{}, Representation: schemaext.Desired, Version: 1, Definition: RefreshWireDefinition(),
			Shape: wireshape.Object(refreshShape), Validate: ValidateDesiredRefresh,
		}.Codec(),
		schemaext.ModelCodec[*ObservedRefresh]{
			Prototype: &ObservedRefresh{}, Representation: schemaext.Observed, Version: 1, Definition: RefreshWireDefinition(),
			Shape: wireshape.Object(refreshShape), Validate: ValidateObservedRefresh,
		}.Codec(),
	}
}

// Owner is the provider identity under which the bundled runtime registers
// the ClickHouse codecs. Coverage built here names it, so a runtime that
// registers the codecs under another identity must build its own coverage.
const Owner = "ptah.run/clickhouse"

var refreshCoverageSource = schemaext.OwnedCoverageSource(Owner, RefreshCodecs)

// RefreshCoverage records knowledge of refresh schedules for one
// representation: the whole kind, and any subject that departs from it.
func RefreshCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return refreshCoverageSource(RefreshKind, representation, knowledge, subjects)
}
