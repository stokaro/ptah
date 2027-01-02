package crdbast

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbdiff"
	"ptah.run/dialect/cockroachdb/internal/ttlsql"
	"ptah.run/internal/wireshape"
)

// Codecs returns fresh version-one operation descriptors. The wire shape is the
// owner's change operand, never a serialized common Go AST. A transition with
// invalid or equivalent operands fails before encoding and after decoding, as a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	change := crdbdiff.Codecs()[0]
	keys := []string{"change"}
	return []schemaext.Codec{schemaext.ModelCodec[*AlterRowTTL]{
		Prototype: &AlterRowTTL{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"change":%s}`, change.Definition)),
		Shape: wireshape.Operation(schemaext.ObjectShape{Name: "CockroachDB row-level TTL operation", Allowed: keys, Required: keys},
			"change", change),
		Validate: validateOperation,
		Clone:    wireshape.CloneOperation[*AlterRowTTL],
	}.Codec()}
}

func validateOperation(v *AlterRowTTL) error {
	if v == nil {
		return fmt.Errorf("%w: expected CockroachDB row-level TTL operation", schemaext.ErrInvalidValue)
	}
	return ttlsql.ValidateChange(&v.Change)
}
