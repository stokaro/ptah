package chast

import (
	"encoding/json"
	"errors"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/internal/wireshape"
)

// Codecs returns fresh version-one operation descriptors. The wire shape is an
// explicit owner-defined operand, never a serialized common Go AST. Invalid or
// unsupported transitions fail before encoding and after decoding, each as a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		storageCodec(), indexCodec(), dropIndexCodec(), refreshCodec(), viewSecurityCodec(), viewSecurityProbeCodec(),
		columnStorageCodec(), rowPolicyCodec(), rowPolicyCommandCodec(), workloadEntityCodec(),
	}
}

// operationCodec describes the codec of an operation that checks itself.
func operationCodec[T interface {
	ast.ExtensionPayload
	Validate() error
}](prototype T, definition string, shape func(json.RawMessage) error) schemaext.Codec {
	return schemaext.ModelCodec[T]{
		Prototype: prototype, Representation: schemaext.Operation, Version: 1, Definition: json.RawMessage(definition),
		Shape: shape, Clone: wireshape.CloneOperation[T],
		Validate: func(operation T) error {
			err := operation.Validate()
			if errors.Is(err, ptaherr.ErrUnsupportedFeature) {
				return impossible{refused: &schemaext.InvalidModelError{Kind: prototype.Kind(), Representation: schemaext.Operation, Message: err.Error()}, cause: err}
			}
			return err
		},
	}.Codec()
}

// impossible refuses an operation ClickHouse has no statement for. It is the
// codec's refusal, as for any operand that is invalid, and keeps the cause,
// whose ptaherr.ErrUnsupportedFeature tells a caller to replace the object.
type impossible struct {
	refused *schemaext.InvalidModelError
	cause   error
}

func (e impossible) Error() string   { return e.refused.Error() }
func (e impossible) Unwrap() []error { return []error{e.refused, e.cause} }

func storageCodec() schemaext.Codec {
	change := chdiff.Codecs()[0]
	return operationCodec(&AlterStorage{},
		fmt.Sprintf(`{"change":%s,"columns":{"type":"array","items":{"type":"object","required":["name","type"],`+
			`"additionalProperties":false,"properties":{"name":{"type":"string","minLength":1},"type":{"type":"string","minLength":1},`+
			`"value":{"enum":["DEFAULT","MATERIALIZED","ALIAS","EPHEMERAL"]},"expression":{"type":"string"},"comment":{"type":"string"},`+
			`"codec":{"type":"string"},"ttl":{"type":"string"}}}}}`, change.Definition),
		wireshape.Operation(schemaext.ObjectShape{Name: "ClickHouse storage operation",
			Allowed: []string{"change", "columns"}, Required: []string{"change"}, NonEmpty: []string{"columns"}}, "change", change))
}
