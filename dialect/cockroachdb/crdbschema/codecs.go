package crdbschema

import (
	_ "embed" // Embed the definition that identifies this wire format.
	"encoding/json"
	"slices"

	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

//go:embed row-ttl-codecs.json
var rowTTLDefinition []byte

// WireDefinition returns an independent description of the row-level TTL wire
// model. The definition covers both representations and their omission rules.
func WireDefinition() json.RawMessage { return slices.Clone(rowTTLDefinition) }

// Codecs returns the versioned row-level TTL codecs. Each call returns
// independent definitions. The codecs validate representation invariants; they
// do not read intervals as values or claim server support. Every refusal is a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredRowTTL]{
			Prototype: &DesiredRowTTL{}, Representation: schemaext.Desired, Version: 1, Definition: WireDefinition(),
			Shape: wireshape.Object(policyShape()), Validate: ValidateDesired,
		}.Codec(),
		schemaext.ModelCodec[*ObservedRowTTL]{
			Prototype: &ObservedRowTTL{}, Representation: schemaext.Observed, Version: 1, Definition: WireDefinition(),
			Shape: wireshape.Object(policyShape()), Validate: ValidateObserved,
		}.Codec(),
	}
}

// policyShape is the wire object of a policy. A null, an empty text and a false
// flag are refused, because each has one spelling, which is omission. A count
// has no empty value.
func policyShape() schemaext.ObjectShape {
	shape := schemaext.ObjectShape{Name: "CockroachDB row-level TTL", Allowed: ManagedParameters()}
	var policy Policy
	for _, text := range policy.texts() {
		shape.NonEmpty = append(shape.NonEmpty, text.name)
	}
	for _, flag := range policy.flags() {
		shape.NonEmpty = append(shape.NonEmpty, flag.name)
	}
	return shape
}

// Owner is the provider identity under which the bundled runtime registers
// these codecs. Coverage built here names it, so a runtime that registers the
// codecs under another identity must build its own coverage.
const Owner = "ptah.run/cockroachdb"

var rowTTLCoverageSource = schemaext.OwnedCoverageSource(Owner, Codecs)

// RowTTLCoverage records what one source knows about row-level TTL. knowledge
// is the claim for every table the source describes; subjects override it for
// individual tables. A desired source that can declare the policy records
// complete knowledge, which makes a table without a value a request for no TTL.
// A read records complete knowledge only for the tables it returned.
func RowTTLCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return rowTTLCoverageSource(RowTTLKind, representation, knowledge, subjects)
}
