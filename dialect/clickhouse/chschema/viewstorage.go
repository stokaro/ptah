package chschema

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/schemaext"
)

// ViewStorageKind identifies a plain view's typed column list or the storage
// of a materialized view. A materialized view keeps its rows in an
// inner table of its own, whose engine and clauses the view states, or in the
// table a `TO` clause sends them to. It is a setting of the common materialized
// view.
//
// A plain view with no list takes its types from its query. A materialized
// view that carries no value of this kind keeps its rows in an inner table with
// `ENGINE = MergeTree ORDER BY tuple()`, the storage Ptah creates a view with
// when nothing states another. A read that could not tell a view's storage
// records the view as an unrepresentable subject of the kind.
const ViewStorageKind schemaext.Kind = "ptah.run/clickhouse/view-storage"

// ViewTarget is the table a materialized view sends its rows to with `TO`.
// Schema is empty for a table in the view's own database, which is how a
// read reports one, so a description of the view names the table in
// whichever database the description is applied to.
type ViewTarget struct {
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table,omitempty"`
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

// InnerStorage is the storage of the inner table a materialized view keeps its
// rows in, as the view's CREATE statement states it. It is complete: an empty
// optional clause is one the view does not have, and PrimaryKey holds the
// sorting key where the statement names no primary key of its own, as
// system.tables reports a table's. Engine includes its arguments, and every
// expression keeps its spelling.
//
// Columns is the view's column list, without its parentheses. A view created
// without one has the columns its query gives, so an observation holds the list
// of the inner table where that table has others: another type, a default, a
// codec, a TTL, a comment or an index. It holds the list too where the read
// could not compare the two. It is empty for a view that stores the columns its
// query gives.
type InnerStorage struct {
	Columns     string `json:"columns,omitempty"`
	Engine      string `json:"engine"`
	OrderBy     string `json:"order_by,omitempty"`
	PrimaryKey  string `json:"primary_key,omitempty"`
	PartitionBy string `json:"partition_by,omitempty"`
	SampleBy    string `json:"sample_by,omitempty"`
	TTL         string `json:"ttl,omitempty"`
	Settings    string `json:"settings,omitempty"`
}

// DefaultInnerStorage is the storage of a materialized view that carries no
// value of [ViewStorageKind]: MergeTree with no sorting key.
func DefaultInnerStorage() InnerStorage {
	return InnerStorage{Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()"}
}

// Table returns the storage as the observation of a table with it, so the
// rules that compare the storage of two tables compare that of two views. The
// observation of a table holds no columns, so it leaves out Columns.
func (s InnerStorage) Table() *ObservedTable {
	return &ObservedTable{
		Engine: s.Engine, OrderBy: s.OrderBy, PrimaryKey: s.PrimaryKey, PartitionBy: s.PartitionBy,
		SampleBy: s.SampleBy, TTL: s.TTL, Settings: s.Settings,
	}
}

// Clause returns the storage clause of a CREATE MATERIALIZED VIEW: the column
// list in parentheses where the storage states one, the engine, and every
// clause the storage has, in the order the server writes them. A primary key
// spelled like the sorting key is left to the sorting key.
func (s InnerStorage) Clause() string {
	var clause strings.Builder
	if s.Columns != "" {
		clause.WriteString("(" + s.Columns + ") ")
	}
	clause.WriteString("ENGINE = " + s.Engine)
	for _, part := range []struct{ keyword, body string }{
		{"PARTITION BY", s.PartitionBy}, {"PRIMARY KEY", s.statedPrimaryKey()}, {"ORDER BY", s.OrderBy},
		{"SAMPLE BY", s.SampleBy}, {"TTL", s.TTL}, {"SETTINGS", s.Settings},
	} {
		if part.body != "" {
			clause.WriteString(" " + part.keyword + " " + part.body)
		}
	}
	return clause.String()
}

func (s InnerStorage) statedPrimaryKey() string {
	if s.PrimaryKey == s.OrderBy {
		return ""
	}
	return s.PrimaryKey
}

// DesiredViewStorage declares a plain view's column list or a materialized
// view's target table or inner storage.
type DesiredViewStorage struct {
	ViewTarget
	// PlainColumns is the typed list of a plain view. It excludes a target or inner table.
	PlainColumns string        `json:"plain_columns,omitempty"`
	Inner        *InnerStorage `json:"inner,omitempty"`
}

// ObservedViewStorage describes a plain view's stated column types or
// the storage a read found for a materialized view:
// the table it sends its rows to, or the storage of its inner table when Inner
// is set.
//
// ReplicaDefaults is a server fact rather than a clause: the Keeper path and
// replica name the server gives the inner table of a Replicated MergeTree
// engine declared without them, as [ObservedTable.ReplicaDefaults] records
// them for a table. Its zero value means the read reported none.
//
// StoredColumns records the list of the inner table of a materialized
// view. For a plain view it holds the list when the query gives the same
// columns. A source may repeat that list or leave it out. Otherwise,
// PlainColumns holds the list the view needs to retain its types.
//
// ColumnsUnread is the server's answer where it did not say which columns the
// view's query gives, such as to an account that may not read what the query
// reads. Inner.Columns then holds the stored list, which describes the view
// whether or not the query gives the same columns. So the two depend on the
// account, and a schema fingerprint counts neither; see [ViewStorageCodecs].
type ObservedViewStorage struct {
	ViewTarget
	// PlainColumns holds the list when the plain view needs it to keep its types.
	PlainColumns    string          `json:"plain_columns,omitempty"`
	Inner           *InnerStorage   `json:"inner,omitempty"`
	ReplicaDefaults ReplicaDefaults `json:"replica_defaults,omitzero"`
	StoredColumns   string          `json:"stored_columns,omitempty"`
	ColumnsUnread   string          `json:"columns_unread,omitempty"`
}

// Kind returns the owned view storage model identity.
func (*DesiredViewStorage) Kind() schemaext.Kind { return ViewStorageKind }

// Kind returns the owned view storage model identity.
func (*ObservedViewStorage) Kind() schemaext.Kind { return ViewStorageKind }

// OwnerReplacementLoss reports the rows of a view declared to keep them in a
// table of its own, as [ObservedViewStorage.OwnerReplacementLoss] does.
func (v *DesiredViewStorage) OwnerReplacementLoss() string {
	if v == nil {
		return ""
	}
	return innerRowsLoss(v.Inner)
}

// OwnerReplacementLoss reports the rows of a view that keeps them in a table of
// its own: dropping the view drops the table, and a view created again holds
// only the rows inserted after it. A view with a TO target loses none. A view
// with [DefaultInnerStorage] reports none either, whatever columns it has: it
// is stored the way a view without a storage clause is, and a changed query
// replaces such a view.
func (v *ObservedViewStorage) OwnerReplacementLoss() string {
	if v == nil {
		return ""
	}
	return innerRowsLoss(v.Inner)
}

func innerRowsLoss(inner *InnerStorage) string {
	if inner == nil || storedByDefault(*inner) {
		return ""
	}
	return "keeps its rows in a table of its own, stored with " + inner.Clause() + ", and a replacement would drop them"
}

// storedByDefault reports whether inner is [DefaultInnerStorage], whatever
// columns it has.
func storedByDefault(inner InnerStorage) bool {
	inner.Columns = ""
	return inner == DefaultInnerStorage()
}

// Clone returns an independent value. A nil receiver remains typed nil.
func (v *DesiredViewStorage) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredViewStorage)(nil)
	}
	return &DesiredViewStorage{ViewTarget: v.ViewTarget, PlainColumns: v.PlainColumns, Inner: cloneInner(v.Inner)}
}

// Clone returns an independent value. A nil receiver remains typed nil.
func (v *ObservedViewStorage) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedViewStorage)(nil)
	}
	return &ObservedViewStorage{
		ViewTarget: v.ViewTarget, PlainColumns: v.PlainColumns, Inner: cloneInner(v.Inner), ReplicaDefaults: v.ReplicaDefaults,
		StoredColumns: v.StoredColumns, ColumnsUnread: v.ColumnsUnread,
	}
}

func cloneInner(inner *InnerStorage) *InnerStorage {
	if inner == nil {
		return nil
	}
	return new(*inner)
}

// Equal reports whether other is a value of the same model naming the same
// table or stating the same storage, without normalizing SQL expressions.
func (v *DesiredViewStorage) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredViewStorage)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.ViewTarget == w.ViewTarget && v.PlainColumns == w.PlainColumns && equalInner(v.Inner, w.Inner)
}

// Equal reports whether other is a value of the same model naming the same
// table or stating the same storage, without normalizing SQL expressions.
func (v *ObservedViewStorage) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedViewStorage)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.ViewTarget == w.ViewTarget && v.PlainColumns == w.PlainColumns && equalInner(v.Inner, w.Inner) &&
		v.ReplicaDefaults == w.ReplicaDefaults && v.StoredColumns == w.StoredColumns && v.ColumnsUnread == w.ColumnsUnread
}

func equalInner(a, b *InnerStorage) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// Observed returns the observation a database created from the declaration
// reports. An invalid declaration returns a schemaext.InvalidModelError.
func (v *DesiredViewStorage) Observed() (*ObservedViewStorage, error) {
	if err := ValidateDesiredViewStorage(v); err != nil {
		return nil, err
	}
	return &ObservedViewStorage{ViewTarget: v.ViewTarget, PlainColumns: v.PlainColumns, Inner: cloneInner(v.Inner)}, nil
}

// Desired returns the declaration that creates the view again with the same
// storage and the engine arguments the server reported. A plain view keeps
// its exact column types, even when the query gives those types too.
// An invalid observation returns a schemaext.InvalidModelError.
func (v *ObservedViewStorage) Desired() (*DesiredViewStorage, error) {
	if err := ValidateObservedViewStorage(v); err != nil {
		return nil, err
	}
	if v.IsPlainView() {
		return &DesiredViewStorage{PlainColumns: cmp.Or(v.PlainColumns, v.StoredColumns)}, nil
	}
	return &DesiredViewStorage{ViewTarget: v.ViewTarget, Inner: cloneInner(v.Inner)}, nil
}

// IsPlainView reports whether the observation describes the columns of
// a plain view, including columns that match the query's result.
func (v *ObservedViewStorage) IsPlainView() bool {
	return v != nil && v.Inner == nil && v.ViewTarget == (ViewTarget{}) && (v.PlainColumns != "" || v.StoredColumns != "")
}

// ValidateDesiredViewStorage requires exactly one of a plain view's columns,
// a target or an inner table. Invalid values return a schemaext.InvalidModelError
// wrapping schemaext.ErrInvalidValue.
func ValidateDesiredViewStorage(v *DesiredViewStorage) error {
	if v == nil {
		return viewStorageModelError(schemaext.Desired, errNilViewStorage)
	}
	return viewStorageModelError(schemaext.Desired, validateViewStorage(v.ViewTarget, v.PlainColumns, v.Inner))
}

// ValidateObservedViewStorage requires exactly one of a plain view's columns,
// a target or an inner table. Invalid values return a schemaext.InvalidModelError
// wrapping schemaext.ErrInvalidValue.
func ValidateObservedViewStorage(v *ObservedViewStorage) error {
	if v == nil {
		return viewStorageModelError(schemaext.Observed, errNilViewStorage)
	}
	if v.Inner == nil && v.StoredColumns != "" {
		if !v.IsPlainView() || v.PlainColumns != "" || v.ColumnsUnread != "" || v.ReplicaDefaults != (ReplicaDefaults{}) {
			return viewStorageModelError(schemaext.Observed, fmt.Errorf("%w: inferred ClickHouse view columns require a described plain view with no other clauses", schemaext.ErrInvalidValue))
		}
		return viewStorageModelError(schemaext.Observed, validateColumnList(v.StoredColumns))
	}
	if err := validateViewStorage(v.ViewTarget, v.PlainColumns, v.Inner); err != nil {
		return viewStorageModelError(schemaext.Observed, err)
	}
	for _, text := range []string{v.ReplicaDefaults.Path, v.ReplicaDefaults.Name} {
		if err := validateSetting(Setting{State: Explicit, Value: text}); err != nil {
			return viewStorageModelError(schemaext.Observed, fmt.Errorf("ClickHouse replica_defaults: %w", err))
		}
	}
	if err := validateSetting(Setting{State: Explicit, Value: v.ColumnsUnread}); err != nil {
		return viewStorageModelError(schemaext.Observed, fmt.Errorf("ClickHouse columns_unread: %w", err))
	}
	return viewStorageModelError(schemaext.Observed, validateColumnList(v.StoredColumns))
}

var errNilViewStorage = fmt.Errorf("%w: nil ClickHouse materialized view storage", schemaext.ErrInvalidValue)

func validateViewStorage(target ViewTarget, plain string, inner *InnerStorage) error {
	if plain != "" {
		if target != (ViewTarget{}) || inner != nil {
			return fmt.Errorf("%w: a plain ClickHouse view cannot store rows", schemaext.ErrInvalidValue)
		}
		return validateColumnList(plain)
	}
	if inner == nil {
		return ValidateViewTarget(&target)
	}
	if target != (ViewTarget{}) {
		return fmt.Errorf("%w: a ClickHouse materialized view keeps its rows in a table of its own or sends them to another, not both", schemaext.ErrInvalidValue)
	}
	return ValidateInnerStorage(inner)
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

// ValidateInnerStorage requires an engine and representable text. It parses no
// SQL and makes no claim about server support. Invalid values wrap
// schemaext.ErrInvalidValue.
func ValidateInnerStorage(inner *InnerStorage) error {
	if inner == nil {
		return errNilViewStorage
	}
	if err := validateColumnList(inner.Columns); err != nil {
		return err
	}
	return validateDesired(inner.Table().Desired())
}

// validateColumnList requires representable text, and refuses a list of only
// whitespace, which would be written as empty parentheses.
func validateColumnList(columns string) error {
	if columns != "" && strings.TrimSpace(columns) == "" {
		return fmt.Errorf("%w: a ClickHouse materialized view column list cannot be blank", schemaext.ErrInvalidValue)
	}
	if err := validateSetting(Setting{State: Explicit, Value: columns}); err != nil {
		return fmt.Errorf("ClickHouse materialized view column list: %w", err)
	}
	return nil
}

func viewStorageModelError(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: ViewStorageKind, Representation: representation, Message: err.Error()}
}

// viewStorageDefinition describes both representations of a view's storage.
const viewStorageDefinition = `{"$id":"ptah.run/clickhouse/view-storage/v5","values":{"oneOf":[` +
	`{"type":"object","additionalProperties":false,"required":["plain_columns"],` +
	`"properties":{"plain_columns":{"type":"string","minLength":1},"columns_unread":{"type":"string","description":"observed only"}}},` +
	`{"type":"object","additionalProperties":false,"required":["stored_columns"],` +
	`"properties":{"stored_columns":{"type":"string","minLength":1,"description":"observed only, plain view columns given by the query"}}},` +
	`{"type":"object","additionalProperties":false,"required":["table"],` +
	`"properties":{"schema":{"type":"string"},"table":{"type":"string","minLength":1}}},` +
	`{"type":"object","additionalProperties":false,"required":["inner"],"properties":{` +
	`"inner":{"type":"object","additionalProperties":false,"required":["engine"],"properties":{` +
	`"columns":{"type":"string"},"engine":{"type":"string","minLength":1},"order_by":{"type":"string"},"primary_key":{"type":"string"},` +
	`"partition_by":{"type":"string"},"sample_by":{"type":"string"},"ttl":{"type":"string"},"settings":{"type":"string"}}},` +
	`"replica_defaults":{"type":"object","additionalProperties":false,"required":["path","name"],` +
	`"properties":{"path":{"type":"string"},"name":{"type":"string"}},"description":"observed only"},` +
	`"stored_columns":{"type":"string","description":"observed only"},` +
	`"columns_unread":{"type":"string","description":"observed only"}}}]},` +
	`"absent":"a materialized view stored with ENGINE = MergeTree ORDER BY tuple()"}`

// ViewStorageCodecs returns the versioned codecs for [ViewStorageKind]
// in both representations. The canonical form of an observation, which
// a schema fingerprint hashes, is the same for every account that reads the
// view: it holds the columns the inner table has and not whether the query gives
// them, and a view with [DefaultInnerStorage] counts as one without a value,
// whatever columns it has.
func ViewStorageCodecs() []schemaext.Codec {
	codecs := []schemaext.Codec{
		valueCodec(&DesiredViewStorage{}, schemaext.Desired, json.RawMessage(viewStorageDefinition),
			decodeDesiredViewStorage,
			func(payload schemaext.Payload) error {
				v, ok := payload.(*DesiredViewStorage)
				if !ok {
					return fmt.Errorf("%w: expected a desired ClickHouse view storage, got %T", schemaext.ErrInvalidValue, payload)
				}
				return ValidateDesiredViewStorage(v)
			}),
		valueCodec(&ObservedViewStorage{}, schemaext.Observed, json.RawMessage(viewStorageDefinition),
			decodeObservedViewStorage,
			func(payload schemaext.Payload) error {
				v, ok := payload.(*ObservedViewStorage)
				if !ok {
					return fmt.Errorf("%w: expected an observed ClickHouse view storage, got %T", schemaext.ErrInvalidValue, payload)
				}
				return ValidateObservedViewStorage(v)
			}),
	}
	observed := &codecs[1]
	observed.Canonical = func(payload schemaext.Payload) (json.RawMessage, error) {
		if v, ok := payload.(*ObservedViewStorage); ok {
			payload = v.sharedByAccounts()
		}
		if payload == (*ObservedViewStorage)(nil) {
			return json.RawMessage("null"), nil
		}
		return observed.Encode(payload)
	}
	return codecs
}

// sharedByAccounts is the part of the observation every account reads alike.
// It is nil for a view with [DefaultInnerStorage]: a read attaches no value to
// one whose query it knows to give the view's columns.
func (v *ObservedViewStorage) sharedByAccounts() *ObservedViewStorage {
	if v.IsPlainView() {
		return &ObservedViewStorage{PlainColumns: cmp.Or(v.PlainColumns, v.StoredColumns)}
	}
	if v == nil || v.Inner == nil {
		return v
	}
	if storedByDefault(*v.Inner) {
		return nil
	}
	shared := *v
	shared.Inner = cloneInner(v.Inner)
	shared.StoredColumns = cmp.Or(v.StoredColumns, v.Inner.Columns)
	shared.Inner.Columns, shared.ColumnsUnread = "", ""
	return &shared
}

func decodeDesiredViewStorage(data json.RawMessage) (schemaext.Payload, error) {
	if _, err := viewStorageObject(data); err != nil {
		return nil, err
	}
	v, err := schemaext.DecodeJSON[*DesiredViewStorage](data)
	if err != nil {
		return nil, err
	}
	if err := ValidateDesiredViewStorage(v); err != nil {
		return nil, err
	}
	return v, nil
}

func decodeObservedViewStorage(data json.RawMessage) (schemaext.Payload, error) {
	fields, err := viewStorageObject(data, replicaDefaultsProperty, "stored_columns", "columns_unread")
	if err != nil {
		return nil, err
	}
	if defaults, found := fields[replicaDefaultsProperty]; found {
		replica := []string{"path", "name"}
		if _, err := wireObject(defaults, "replica defaults", replica, replica); err != nil {
			return nil, err
		}
	}
	v, err := schemaext.DecodeJSON[*ObservedViewStorage](data)
	if err != nil {
		return nil, err
	}
	if err := ValidateObservedViewStorage(v); err != nil {
		return nil, err
	}
	return v, nil
}

// viewStorageObject checks the property names of a view storage and of its
// inner storage; extra names what one representation alone may hold.
func viewStorageObject(data json.RawMessage, extra ...string) (map[string]json.RawMessage, error) {
	fields, err := wireObject(data, "view storage", append([]string{"schema", "table", "inner", "plain_columns"}, extra...), nil)
	if err != nil {
		return nil, err
	}
	if inner, found := fields["inner"]; found {
		if _, err := wireObject(inner, "view storage", append(tablePropertyNames(), "columns"), []string{"engine"}); err != nil {
			return nil, err
		}
	}
	return fields, nil
}

// ViewStorageCoverage records knowledge of [ViewStorageKind] for one
// representation: the whole kind, and any subject that departs from it. A
// source that states every view's storage claims it complete, so a view it
// declares without a value has [DefaultInnerStorage]. A source that makes no
// claim leaves a view it declares without a value with the storage the
// database holds.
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
