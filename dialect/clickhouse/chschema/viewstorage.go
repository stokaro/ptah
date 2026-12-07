package chschema

import (
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/schemaext"
)

// ViewStorageKind identifies where a materialized view keeps its rows: the
// engine and clauses of the inner table the view stores them in, or the table
// a `TO` clause sends them to. It is a setting of the common materialized
// view.
//
// Ptah creates a materialized view either with `ENGINE = MergeTree ORDER BY
// tuple()` or with `TO <table>`. A view stored the first way carries no value
// of the kind; a view that sends its rows to a table carries the table, as a
// [DesiredViewStorage] or an [ObservedViewStorage]. A view a read saw stored
// any other way is an unrepresentable subject of the kind, whose reason names
// the clause the server stores, so nothing can read such a view as stored the
// way Ptah stores it.
const ViewStorageKind schemaext.Kind = "ptah.run/clickhouse/view-storage"

// ViewTarget is the table a materialized view sends its rows to with `TO`.
// Schema is empty for a table in the view's own database, which is how a
// read reports one, so a description of the view names the table in
// whichever database the description is applied to.
type ViewTarget struct {
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
}

// Clause returns the TO clause that names the target, each part in
// backticks.
func (t ViewTarget) Clause() string {
	name := quoteViewTargetPart(t.Table)
	if t.Schema != "" {
		name = quoteViewTargetPart(t.Schema) + "." + name
	}
	return "TO " + name
}

// In returns the target with the view's schema written where the target
// names none, so two targets compare as the tables they name.
func (t ViewTarget) In(viewSchema string) ViewTarget {
	if t.Schema == "" {
		t.Schema = viewSchema
	}
	return t
}

func quoteViewTargetPart(part string) string {
	return "`" + strings.ReplaceAll(part, "`", "``") + "`"
}

// DesiredViewStorage is a declared materialized view that sends its rows to
// another table.
type DesiredViewStorage struct {
	ViewTarget
}

// ObservedViewStorage is a read materialized view that sends its rows to
// another table.
type ObservedViewStorage struct {
	ViewTarget
}

// Kind returns the owned view storage model identity.
func (*DesiredViewStorage) Kind() schemaext.Kind { return ViewStorageKind }

// Kind returns the owned view storage model identity.
func (*ObservedViewStorage) Kind() schemaext.Kind { return ViewStorageKind }

// Clone returns an independent value. A nil receiver remains typed nil.
func (v *DesiredViewStorage) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredViewStorage)(nil)
	}
	clone := *v
	return &clone
}

// Clone returns an independent value. A nil receiver remains typed nil.
func (v *ObservedViewStorage) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedViewStorage)(nil)
	}
	clone := *v
	return &clone
}

// Equal reports whether other is a value of the same model naming the same
// table.
func (v *DesiredViewStorage) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredViewStorage)
	return ok && (v == nil) == (w == nil) && (v == nil || v.ViewTarget == w.ViewTarget)
}

// Equal reports whether other is a value of the same model naming the same
// table.
func (v *ObservedViewStorage) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedViewStorage)
	return ok && (v == nil) == (w == nil) && (v == nil || v.ViewTarget == w.ViewTarget)
}

// Observed returns the observation a database created from the declaration
// reports. An invalid declaration returns a schemaext.InvalidModelError.
func (v *DesiredViewStorage) Observed() (*ObservedViewStorage, error) {
	if err := viewTargetModelError(schemaext.Desired, ValidateViewTarget(v.target())); err != nil {
		return nil, err
	}
	return &ObservedViewStorage{ViewTarget: v.ViewTarget}, nil
}

// Desired returns the declaration that creates the view again with the same
// target. An invalid observation returns a schemaext.InvalidModelError.
func (v *ObservedViewStorage) Desired() (*DesiredViewStorage, error) {
	if err := viewTargetModelError(schemaext.Observed, ValidateViewTarget(v.target())); err != nil {
		return nil, err
	}
	return &DesiredViewStorage{ViewTarget: v.ViewTarget}, nil
}

func (v *DesiredViewStorage) target() *ViewTarget {
	if v == nil {
		return nil
	}
	return &v.ViewTarget
}

func (v *ObservedViewStorage) target() *ViewTarget {
	if v == nil {
		return nil
	}
	return &v.ViewTarget
}

// ValidateViewTarget requires a table name, and refuses a part that holds a
// NUL. Invalid values wrap schemaext.ErrInvalidValue.
func ValidateViewTarget(target *ViewTarget) error {
	if target == nil || strings.TrimSpace(target.Table) == "" {
		return fmt.Errorf("%w: a ClickHouse materialized view target requires a table", schemaext.ErrInvalidValue)
	}
	if strings.ContainsRune(target.Table, 0) || strings.ContainsRune(target.Schema, 0) {
		return fmt.Errorf("%w: a ClickHouse materialized view target cannot hold a NUL", schemaext.ErrInvalidValue)
	}
	return nil
}

func viewTargetModelError(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: ViewStorageKind, Representation: representation, Message: err.Error()}
}

// viewStorageDefinition describes both representations of a view's target.
const viewStorageDefinition = `{"$id":"ptah.run/clickhouse/view-storage/v2","values":{"type":"object","additionalProperties":false,` +
	`"required":["table"],"properties":{"schema":{"type":"string"},"table":{"type":"string","minLength":1}}},` +
	`"absent":"a materialized view stored with ENGINE = MergeTree ORDER BY tuple()"}`

// ViewStorageCodecs returns the versioned codecs for a materialized view's
// target in both representations.
func ViewStorageCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		valueCodec(&DesiredViewStorage{}, schemaext.Desired, json.RawMessage(viewStorageDefinition),
			decodeViewStorage(func(target ViewTarget) schemaext.Payload { return &DesiredViewStorage{ViewTarget: target} }),
			func(payload schemaext.Payload) error {
				v, ok := payload.(*DesiredViewStorage)
				if !ok {
					return fmt.Errorf("%w: expected a desired ClickHouse view target, got %T", schemaext.ErrInvalidValue, payload)
				}
				_, err := v.Observed()
				return err
			}),
		valueCodec(&ObservedViewStorage{}, schemaext.Observed, json.RawMessage(viewStorageDefinition),
			decodeViewStorage(func(target ViewTarget) schemaext.Payload { return &ObservedViewStorage{ViewTarget: target} }),
			func(payload schemaext.Payload) error {
				v, ok := payload.(*ObservedViewStorage)
				if !ok {
					return fmt.Errorf("%w: expected an observed ClickHouse view target, got %T", schemaext.ErrInvalidValue, payload)
				}
				_, err := v.Desired()
				return err
			}),
	}
}

func decodeViewStorage(build func(ViewTarget) schemaext.Payload) func(json.RawMessage) (schemaext.Payload, error) {
	return func(data json.RawMessage) (schemaext.Payload, error) {
		if _, err := wireObject(data, "view target", []string{"schema", "table"}, []string{"table"}); err != nil {
			return nil, err
		}
		target, err := schemaext.DecodeJSON[ViewTarget](data)
		if err != nil {
			return nil, err
		}
		if err := ValidateViewTarget(&target); err != nil {
			return nil, err
		}
		return build(target), nil
	}
}

// ViewStorageCoverage records knowledge of materialized view storage for one
// representation: the whole kind, and any subject that departs from it. A
// source that states every view's storage claims it complete, so a view it
// declares without a target keeps its rows in a table of its own. A source
// that makes no claim leaves a view it declares without a target with the
// target the database holds.
func ViewStorageCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range ViewStorageCodecs() {
		owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	for _, model := range registry.Definitions() {
		if model.Kind == ViewStorageKind && model.Representation == representation {
			return schemaext.NewCoverage(representation, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)}}, subjects)
		}
	}
	return schemaext.Coverage{}, fmt.Errorf("%w: view storage coverage requires a schema representation", schemaext.ErrInvalidValue)
}
