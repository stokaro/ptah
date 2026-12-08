package chdiff

import (
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ColumnKind identifies a change to a column's CODEC or TTL.
const ColumnKind schemaext.Kind = "ptah.run/clickhouse/column-change"

// ColumnClauses are a column's CODEC list and TTL expression on one side of a
// change. An empty field is a clause the column does not have.
type ColumnClauses struct {
	Codec string `json:"codec,omitempty"`
	TTL   string `json:"ttl,omitempty"`
}

// Column captures a column's storage clause transition: Before is what the
// server holds, as it prints it, and After what the declaration states. The
// column's identity, type and value belong to the common column.
type Column struct {
	Before ColumnClauses `json:"before"`
	After  ColumnClauses `json:"after"`
}

// Kind returns the owned change identity.
func (*Column) Kind() schemaext.Kind { return ColumnKind }

// CodecChanges reports whether the codec differs between the sides.
func (v *Column) CodecChanges() bool { return v.Before.Codec != v.After.Codec }

// TTLChanges reports whether the TTL differs between the sides.
func (v *Column) TTLChanges() bool { return v.Before.TTL != v.After.TTL }

// Reasons a column change gives for each clause, in the order the renderer
// writes the clauses' statements.
const (
	codecReason      = "a codec changes how the column's values are compressed and keeps every value"
	setTTLReason     = "a column TTL resets the values already past their time to the column's default as soon as the statement runs, and nothing recovers them"
	removedTTLReason = "without a column TTL every value is kept, including the values already past their time, and nothing resets them"
)

// Effect reports the strongest consequence of the clauses the change makes,
// with a reason for each. A codec change is behavioral: it keeps every value.
// A TTL that is set or changed is destructive. With the server's default
// materialize_ttl_after_modify, the statement starts a mutation that resets
// every value already past its time to the column's default, and two TTL
// expressions cannot be ranked as shorter or longer in general, so a changed
// TTL can reset values the old one kept. A removed TTL is behavioral: it keeps
// every value.
func (v *Column) Effect() schemaext.Effect {
	effect := schemaext.Effect{Impact: schemaext.Behavioral}
	var reasons []string
	if v.CodecChanges() {
		reasons = append(reasons, codecReason)
	}
	switch {
	case !v.TTLChanges():
	case v.After.TTL == "":
		reasons = append(reasons, removedTTLReason)
	default:
		effect.Impact = schemaext.Destructive
		reasons = append(reasons, setTTLReason)
	}
	effect.Reason = strings.Join(reasons, "; ")
	return effect
}

// String describes the transition, such as `codec ZSTD(1) -> LZ4`, with
// `none` for an absent clause.
func (v *Column) String() string {
	var parts []string
	describe := func(name, before, after string) {
		parts = append(parts, name+" "+orNone(before)+" -> "+orNone(after))
	}
	if v.CodecChanges() {
		describe("codec", v.Before.Codec, v.After.Codec)
	}
	if v.TTLChanges() {
		describe("TTL", v.Before.TTL, v.After.TTL)
	}
	return strings.Join(parts, ", ")
}

func orNone(clause string) string {
	if clause == "" {
		return "none"
	}
	return clause
}

// CloneChange returns an independent change. A nil receiver remains typed nil.
func (v *Column) CloneChange() schemaext.ChangeValue {
	if v == nil {
		return (*Column)(nil)
	}
	return new(*v)
}

// ValidateColumn requires a change of at least one clause and trimmed
// clauses. Invalid changes wrap schemaext.ErrInvalidValue.
func ValidateColumn(v *Column) error {
	if v == nil || !v.CodecChanges() && !v.TTLChanges() {
		return fmt.Errorf("%w: ClickHouse column change requires a codec or a TTL that changes", schemaext.ErrInvalidValue)
	}
	for _, clause := range []string{v.Before.Codec, v.Before.TTL, v.After.Codec, v.After.TTL} {
		if clause != strings.TrimSpace(clause) || strings.ContainsRune(clause, 0) {
			return fmt.Errorf("%w: ClickHouse column clause %q must be trimmed text", schemaext.ErrInvalidValue, clause)
		}
	}
	return nil
}

var columnChangeShape = schemaext.ObjectShape{Name: "ClickHouse column change", Allowed: []string{"before", "after"}, Required: []string{"before", "after"}}

var columnClausesShape = schemaext.ObjectShape{Name: "ClickHouse column clauses", Allowed: []string{"codec", "ttl"}, NonEmpty: []string{"codec", "ttl"}}

// ColumnCodecs returns the versioned column-change codec. A decoder accepts
// only the spelling the encoder writes.
func ColumnCodecs() []schemaext.Codec {
	value := func(payload schemaext.Payload) (*Column, error) {
		v, ok := payload.(*Column)
		if !ok {
			return nil, fmt.Errorf("%w: expected ClickHouse column change, got %T", schemaext.ErrInvalidValue, payload)
		}
		if err := ValidateColumn(v); err != nil {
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
	return []schemaext.Codec{{
		Prototype: &Column{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,`+
			`"before":"the codec and TTL the server holds, an absent key for an absent clause",`+
			`"after":"the codec and TTL the declaration states, an absent key for an absent clause"}`, chschema.ColumnWireDefinition())),
		Clone: func(payload schemaext.Payload) (schemaext.Payload, error) {
			v, err := value(payload)
			if err != nil {
				return nil, err
			}
			return v.CloneChange(), nil
		},
		Encode: encode, Canonical: encode,
		Decode: func(data json.RawMessage) (schemaext.Payload, error) {
			fields, err := schemaext.DecodeObject(data, columnChangeShape)
			if err != nil {
				return nil, err
			}
			for _, side := range []string{"before", "after"} {
				if _, err := schemaext.DecodeObject(fields[side], columnClausesShape); err != nil {
					return nil, err
				}
			}
			result, err := schemaext.DecodeJSON[Column](data)
			if err != nil {
				return nil, err
			}
			return value(&result)
		},
	}}
}
