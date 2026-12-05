package chschema

import (
	_ "embed" // Embed the definition that identifies the column wire format.
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"ptah.run/core/schemaext"
)

// ColumnKind identifies the storage clauses of one ClickHouse column: its
// codec, `CODEC(ZSTD(1))`, and its TTL, `TTL d + INTERVAL 1 DAY`, after which
// the server resets the column's values to their default.
//
// A column without the value holds neither clause. The comparison reads it
// that way on both sides, so a codec or a TTL the server holds and the
// declaration leaves out is planned as a removal, as a column comment is.
const ColumnKind schemaext.Kind = "ptah.run/clickhouse/column"

//go:embed column-codecs.json
var columnDefinition []byte

// ColumnWireDefinition returns an independent description of the column wire
// model. The definition covers both representations.
func ColumnWireDefinition() json.RawMessage { return slices.Clone(columnDefinition) }

// ColumnStorage is the content both representations carry. A field left
// empty is a clause the column does not have.
type ColumnStorage struct {
	// Codec is the list inside CODEC(...), such as `Delta(8), ZSTD(1)`, as
	// written or as the server prints it.
	Codec string
	// TTL is the expression after TTL, as written or as the server prints
	// it, such as `d + toIntervalDay(1)`.
	TTL string
}

// DesiredColumn is what a declaration states for one column.
type DesiredColumn struct {
	Codec string `json:"codec,omitempty"`
	TTL   string `json:"ttl,omitempty"`
}

// ObservedColumn is what a read found for one column, as
// system.tables.create_table_query prints it.
type ObservedColumn struct {
	Codec string `json:"codec,omitempty"`
	TTL   string `json:"ttl,omitempty"`
}

// Kind returns the owned column identity.
func (*DesiredColumn) Kind() schemaext.Kind { return ColumnKind }

// Kind returns the owned column identity.
func (*ObservedColumn) Kind() schemaext.Kind { return ColumnKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredColumn) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredColumn)(nil)
	}
	return new(*v)
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedColumn) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedColumn)(nil)
	}
	return new(*v)
}

// Equal compares the clauses as written, byte for byte.
func (v *DesiredColumn) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredColumn)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal compares the clauses as read, byte for byte.
func (v *ObservedColumn) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedColumn)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Desired returns the declaration that writes the observed clauses exactly.
// A nil receiver remains nil.
func (v *ObservedColumn) Desired() *DesiredColumn {
	if v == nil {
		return nil
	}
	return &DesiredColumn{Codec: v.Codec, TTL: v.TTL}
}

// Observed returns the declared clauses as an observation, without resolving
// how the server would print them. A nil receiver remains nil.
func (v *DesiredColumn) Observed() *ObservedColumn {
	if v == nil {
		return nil
	}
	return &ObservedColumn{Codec: v.Codec, TTL: v.TTL}
}

// ValidateDesiredColumn refuses nil, a value that states no clause, and a
// clause that is not trimmed UTF-8 text without NUL. Every refusal wraps
// [schemaext.ErrInvalidValue].
func ValidateDesiredColumn(v *DesiredColumn) error {
	if v == nil {
		return fmt.Errorf("%w: nil ClickHouse column storage", schemaext.ErrInvalidValue)
	}
	return validateColumn(ColumnStorage{Codec: v.Codec, TTL: v.TTL})
}

// ValidateObservedColumn refuses what [ValidateDesiredColumn] refuses.
func ValidateObservedColumn(v *ObservedColumn) error {
	if v == nil {
		return fmt.Errorf("%w: nil ClickHouse column storage", schemaext.ErrInvalidValue)
	}
	return validateColumn(ColumnStorage{Codec: v.Codec, TTL: v.TTL})
}

func validateColumn(storage ColumnStorage) error {
	if storage == (ColumnStorage{}) {
		return fmt.Errorf("%w: ClickHouse column storage states no clause; omit the value instead", schemaext.ErrInvalidValue)
	}
	for _, clause := range []struct{ name, value string }{{"codec", storage.Codec}, {"ttl", storage.TTL}} {
		if !utf8.ValidString(clause.value) || clause.value != strings.TrimSpace(clause.value) || strings.ContainsRune(clause.value, 0) {
			return fmt.Errorf("%w: ClickHouse column %s %q must be trimmed text", schemaext.ErrInvalidValue, clause.name, clause.value)
		}
	}
	return nil
}

// Column returns the storage clauses a facet collection holds, in either
// representation, and the zero value when it holds none. A value of another
// type under the kind is an error.
func Column(facets schemaext.Facets) (ColumnStorage, error) {
	value, found, err := facets.Get(ColumnKind)
	if err != nil || !found {
		return ColumnStorage{}, err
	}
	switch typed := value.(type) {
	case *DesiredColumn:
		if typed != nil {
			return ColumnStorage{Codec: typed.Codec, TTL: typed.TTL}, nil
		}
	case *ObservedColumn:
		if typed != nil {
			return ColumnStorage{Codec: typed.Codec, TTL: typed.TTL}, nil
		}
	}
	return ColumnStorage{}, fmt.Errorf("%w: facet %q has unexpected type %T", schemaext.ErrInvalidValue, ColumnKind, value)
}

// WithObservedColumn returns facets with storage added as an observation, as
// a read records it. An empty value returns facets unchanged.
func WithObservedColumn(facets schemaext.Facets, storage ColumnStorage) (schemaext.Facets, error) {
	if storage == (ColumnStorage{}) {
		return facets, nil
	}
	observed := &ObservedColumn{Codec: storage.Codec, TTL: storage.TTL}
	if err := ValidateObservedColumn(observed); err != nil {
		return schemaext.Facets{}, err
	}
	return facets.With(observed)
}

var columnShape = schemaext.ObjectShape{
	Name: "ClickHouse column storage", Allowed: []string{"codec", "ttl"}, NonEmpty: []string{"codec", "ttl"},
}

// ColumnCodecs returns the version-one desired and observed column codecs, in
// that order. Each call returns independent definitions. A decoder accepts
// only the spelling the encoder writes; anything else is refused as a
// [schemaext.InvalidModelError] wrapping [schemaext.ErrInvalidValue].
func ColumnCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredColumn]{
			Prototype: &DesiredColumn{}, Representation: schemaext.Desired, Version: 1, Definition: ColumnWireDefinition(),
			Shape: decodeColumnShape, Validate: ValidateDesiredColumn,
		}.Codec(),
		schemaext.ModelCodec[*ObservedColumn]{
			Prototype: &ObservedColumn{}, Representation: schemaext.Observed, Version: 1, Definition: ColumnWireDefinition(),
			Shape: decodeColumnShape, Validate: ValidateObservedColumn,
		}.Codec(),
	}
}

// ColumnCoverage records knowledge of column storage clauses for one
// representation: the whole kind, and any subject that departs from it. A
// source that states every column's clauses claims complete knowledge, so a
// column it declares without a clause declares the clause absent.
func ColumnCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range ColumnCodecs() {
		owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	for _, model := range registry.Definitions() {
		if model.Kind == ColumnKind && model.Representation == representation {
			return schemaext.NewCoverage(representation, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)}}, subjects)
		}
	}
	return schemaext.Coverage{}, fmt.Errorf("%w: column coverage requires a schema representation", schemaext.ErrInvalidValue)
}

func decodeColumnShape(data json.RawMessage) error {
	_, err := schemaext.DecodeObject(data, columnShape)
	return err
}
