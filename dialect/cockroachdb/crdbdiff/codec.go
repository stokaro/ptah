package crdbdiff

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/internal/wireshape"
)

// Codecs returns the row-level TTL change codec. Each operand uses the exact
// desired or observed wire model. An omitted operand is a known absence; null
// is refused, and a change must carry at least one operand. Every refusal is a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{schemaext.ModelCodec[*RowTTL]{
		Prototype: &RowTTL{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,"before":"optional observed row-level TTL; omitted when the table had none",`+
			`"after":"optional desired row-level TTL; omitted to remove the policy","constraint":"at least one operand is present"}`,
			crdbschema.WireDefinition())),
		Shape: wireshape.Change(schemaext.ObjectShape{Name: "CockroachDB row-level TTL change", Allowed: []string{"before", "after"}},
			crdbschema.Codecs()),
		Validate: Validate,
		Clone:    wireshape.CloneChange[*RowTTL],
	}.Codec()}
}
