package chast

import (
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
)

// ModifyColumnStorageKind identifies an in-place change to a column's CODEC
// or TTL.
const ModifyColumnStorageKind schemaext.Kind = "ptah.run/clickhouse/modify-column-storage"

// ModifyColumnStorage sets or removes the CODEC and the TTL of one column,
// keeping its type, default, comment and rows. Use it inside
// ast.ExtensionAlterOperation with an ast.AlterTableNode naming the table.
//
// Each clause that changes is one statement. A codec is set with `MODIFY
// COLUMN c CODEC(...)` and removed with `MODIFY COLUMN c REMOVE CODEC`; a TTL
// is set with `MODIFY COLUMN c <type> TTL ...` and removed with `MODIFY COLUMN
// c REMOVE TTL`. Measured on 24.10 and 26.11, each keeps the clauses it does
// not name. A TTL needs the type: 24.10 answers `MODIFY COLUMN c TTL ...`
// with a syntax error. A removal of a clause the column does not hold is
// refused by the server with code 36, which is why Change carries both sides.
type ModifyColumnStorage struct {
	// Column is the column's name.
	Column string `json:"column"`
	// Type is the column's type as the server prints it. It is required
	// exactly when the change sets a TTL.
	Type string `json:"type,omitempty"`
	// Change is the transition, as the comparison found it.
	Change chdiff.Column `json:"change"`
}

// Kind returns the stable operation identity.
func (*ModifyColumnStorage) Kind() schemaext.Kind { return ModifyColumnStorageKind }

// CloneExtension returns an independent operation; a nil receiver remains
// typed nil.
func (v *ModifyColumnStorage) CloneExtension() ast.ExtensionPayload {
	if v == nil {
		return (*ModifyColumnStorage)(nil)
	}
	return new(*v)
}

// SetsTTL reports whether the operation gives the column a TTL expression.
func (v *ModifyColumnStorage) SetsTTL() bool {
	return v.Change.TTLChanges() && v.Change.After.TTL != ""
}

// Effect reports what the change does to the column's values.
func (v *ModifyColumnStorage) Effect() schemaext.Effect { return v.Change.Effect() }

// Validate requires a column, a valid change, and a type exactly when the
// change sets a TTL.
func (v *ModifyColumnStorage) Validate() error {
	if v == nil || strings.TrimSpace(v.Column) == "" {
		return fmt.Errorf("%w: ClickHouse column storage operation requires a column", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateColumn(&v.Change); err != nil {
		return err
	}
	if v.SetsTTL() != (strings.TrimSpace(v.Type) != "") {
		return fmt.Errorf("%w: ClickHouse column storage operation names the column's type exactly when it sets a TTL", schemaext.ErrInvalidValue)
	}
	return nil
}

func columnStorageCodec() schemaext.Codec {
	change := chdiff.ColumnCodecs()[0]
	value := func(payload schemaext.Payload) (*ModifyColumnStorage, error) {
		v, ok := payload.(*ModifyColumnStorage)
		if !ok {
			return nil, fmt.Errorf("%w: expected ClickHouse column storage operation, got %T", schemaext.ErrInvalidValue, payload)
		}
		if err := v.Validate(); err != nil {
			return nil, err
		}
		return v, nil
	}
	encode := func(payload schemaext.Payload) (json.RawMessage, error) {
		v, err := value(payload)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	}
	shape := schemaext.ObjectShape{
		Name: "ClickHouse column storage operation", Allowed: []string{"column", "type", "change"},
		Required: []string{"column", "change"}, NonEmpty: []string{"type"},
	}
	return schemaext.Codec{
		Prototype: &ModifyColumnStorage{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"column":"the column's name","type":"the column's type, present exactly when a TTL is set","change":%s}`, change.Definition)),
		Clone: func(payload schemaext.Payload) (schemaext.Payload, error) {
			v, err := value(payload)
			if err != nil {
				return nil, err
			}
			return v.CloneExtension(), nil
		},
		Encode: encode, Canonical: encode,
		Decode: func(data json.RawMessage) (schemaext.Payload, error) {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return nil, err
			}
			decoded, err := change.Decode(fields["change"])
			if err != nil {
				return nil, err
			}
			result := &ModifyColumnStorage{Change: *decoded.(*chdiff.Column)}
			if result.Column, err = schemaext.DecodeJSON[string](fields["column"]); err != nil {
				return nil, err
			}
			if raw, found := fields["type"]; found {
				if result.Type, err = schemaext.DecodeJSON[string](raw); err != nil {
					return nil, err
				}
			}
			return value(result)
		},
	}
}
