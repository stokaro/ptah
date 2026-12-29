package chcompare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcompare"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

func viewStorageRuntime() *engine.Runtime {
	return must.Must(engine.New(engine.Provider{
		ID: chschema.Owner, Targets: []engine.Target{{Name: "clickhouse"}}, Codecs: chschema.ViewStorageCodecs(),
		FacetComparisons: []engine.FacetComparison{{Target: "clickhouse", OwnerKinds: []objectidentity.Kind{objectidentity.KindView, objectidentity.KindMatView},
			Kinds: []schemaext.Kind{chschema.ViewStorageKind}, Service: chcompare.ViewStorageService{}}},
	}))
}

func storedView() objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, "analytics", "totals")
}

// viewStorageCoverage claims the kind for every view in one representation and
// records the given knowledge of the stored view, when there is any.
func viewStorageCoverage(representation schemaext.Representation, knowledge *schemaext.Knowledge) schemaext.Coverage {
	registry := must.Must(schemaext.NewRegistry(
		schemaext.OwnedCodec{Owner: chschema.Owner, Codec: chschema.ViewStorageCodecs()[0]},
		schemaext.OwnedCodec{Owner: chschema.Owner, Codec: chschema.ViewStorageCodecs()[1]},
	))
	model, _ := registry.Identity(chschema.ViewStorageKind, representation)
	var subjects []schemaext.SubjectCoverage
	if knowledge != nil {
		subjects = []schemaext.SubjectCoverage{{Kind: chschema.ViewStorageKind, Subject: storedView(), Knowledge: *knowledge}}
	}
	return must.Must(schemaext.NewCoverage(representation, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}, subjects))
}

func viewStorageRequest(desired, current *schemaext.Knowledge, owner schemaext.ParentState) schemaext.FacetComparisonRequest {
	owner.Subject = storedView()
	return schemaext.FacetComparisonRequest{
		Target: "clickhouse", Kinds: []schemaext.Kind{chschema.ViewStorageKind},
		Owners:  []schemaext.ParentState{owner},
		Desired: schemaext.FacetState{Coverage: viewStorageCoverage(schemaext.Desired, desired)},
		Current: schemaext.FacetState{Coverage: viewStorageCoverage(schemaext.Observed, current)},
	}
}

var keyedStorage = schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "the view stores its rows with ENGINE = MergeTree ORDER BY c, which Ptah does not model"}

// A view either side could not describe is undecided, with that side's reason,
// so a comparison never reads it as synchronized.
func TestViewStorageComparisonReportsUndescribedStorageUndecided(t *testing.T) {
	for _, test := range []struct {
		name             string
		desired, current *schemaext.Knowledge
		reason           string
	}{
		{name: "the read", current: &keyedStorage, reason: "the read could not describe the ClickHouse materialized view's storage: " + keyedStorage.Reason},
		{name: "the desired source", desired: &keyedStorage, reason: "the desired source could not describe the ClickHouse materialized view's storage: " + keyedStorage.Reason},
		{name: "both", desired: &keyedStorage, current: &keyedStorage, reason: "the read could not describe the ClickHouse materialized view's storage: " + keyedStorage.Reason},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := viewStorageRequest(test.desired, test.current, schemaext.ParentState{Desired: true, Current: true})
			result, err := viewStorageRuntime().CompareFacets(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{Kind: chschema.ViewStorageKind, Subject: storedView(), Reason: test.reason}})
		})
	}
}

// A view both sides describe compares as nothing, and so does a view only one
// side holds: its creation or removal belongs to the common view.
func TestViewStorageComparisonLeavesDescribedViewsAlone(t *testing.T) {
	for _, test := range []struct {
		name    string
		current *schemaext.Knowledge
		owner   schemaext.ParentState
	}{
		{name: "described on both sides", owner: schemaext.ParentState{Desired: true, Current: true}},
		{name: "removed", current: &keyedStorage, owner: schemaext.ParentState{Current: true}},
		{name: "created", owner: schemaext.ParentState{Desired: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := viewStorageRuntime().CompareFacets(t.Context(), viewStorageRequest(nil, test.current, test.owner))
			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

func TestViewStorageComparisonRefusesAnotherTarget(t *testing.T) {
	c := qt.New(t)
	request := viewStorageRequest(nil, &keyedStorage, schemaext.ParentState{Desired: true, Current: true})
	request.Target = "postgres"
	result, err := (chcompare.ViewStorageService{}).CompareFacets(t.Context(), request)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(result, qt.DeepEquals, schemaext.FacetComparisonResult{})
}

// A target names a table, so no codec encodes or decodes one without it.
func TestViewStorageCodecsRefuseATargetWithoutATable(t *testing.T) {
	for _, codec := range chschema.ViewStorageCodecs() {
		t.Run(string(codec.Representation), func(t *testing.T) {
			c := qt.New(t)
			encoded, err := codec.Encode(codec.Prototype)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(encoded, qt.IsNil)
			decoded, err := codec.Decode([]byte(`{}`))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
}

// everyInnerClause is an inner table that states every clause.
var everyInnerClause = chschema.InnerStorage{
	Columns: "`c` UInt64, `d` Date CODEC(Delta(2), ZSTD(1)), `ver` UInt8",
	Engine:  "ReplicatedReplacingMergeTree(ver)", OrderBy: "(c, d)", PrimaryKey: "c", PartitionBy: "toYYYYMM(d)",
	SampleBy: "c", TTL: "d + toIntervalDay(1)", Settings: "index_granularity = 4096",
}

// Each codec carries a target, and the storage of an inner table with every
// clause, through its wire form unchanged.
func TestViewStorageCodecs_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		codec int
		value schemaext.Value
	}{
		{"desired typed view", 0, &chschema.DesiredViewStorage{PlainColumns: "v UInt64"}},
		{"observed typed view", 1, &chschema.ObservedViewStorage{PlainColumns: "v UInt64", ColumnsUnread: "permission denied"}},
		{"observed inferred view columns", 1, &chschema.ObservedViewStorage{StoredColumns: "v UInt64"}},
		{"desired target", 0, &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive", Table: "my dst"}}},
		{"desired inner table", 0, &chschema.DesiredViewStorage{Inner: &everyInnerClause}},
		{"observed target", 1, &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{"observed inner table", 1, &chschema.ObservedViewStorage{
			Inner:           &everyInnerClause,
			ReplicaDefaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/{uuid}/{shard}", Name: "{replica}"},
			StoredColumns:   everyInnerClause.Columns,
			ColumnsUnread:   "Not enough privileges",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			codec := chschema.ViewStorageCodecs()[test.codec]

			encoded, err := codec.Encode(test.value)
			c.Assert(err, qt.IsNil)
			decoded, err := codec.Decode(encoded)

			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, test.value)
		})
	}
}

// A document that states both a target and an inner storage for a view, that
// names a property no storage has, or that gives a declaration a server fact is
// refused rather than read in part.
func TestViewStorageCodecs_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		codec int
		data  string
	}{
		{"both places", 0, `{"table":"dst","inner":{"engine":"MergeTree"}}`},
		{"no engine", 0, `{"inner":{"order_by":"c"}}`},
		{"an unknown clause", 0, `{"inner":{"engine":"MergeTree","distributed_by":"c"}}`},
		{"a server fact in a declaration", 0, `{"inner":{"engine":"MergeTree"},"replica_defaults":{"path":"/p","name":"r"}}`},
		{"the stored columns in a declaration", 0, `{"inner":{"engine":"MergeTree"},"stored_columns":"c UInt64"}`},
		{"the server's answer in a declaration", 0, `{"inner":{"engine":"MergeTree"},"columns_unread":"denied"}`},
		{"a blank column list", 0, `{"inner":{"engine":"MergeTree","columns":" "}}`},
		{"a blank stored column list", 1, `{"inner":{"engine":"MergeTree"},"stored_columns":" "}`},
		{"inferred columns in a declaration", 0, `{"stored_columns":"v UInt64"}`},
		{"unread query with inferred columns", 1, `{"stored_columns":"v UInt64","columns_unread":"denied"}`},
		{"both plain lists", 1, `{"plain_columns":"v UInt64","stored_columns":"v UInt32"}`},
		{"inferred columns on a target", 1, `{"table":"dst","stored_columns":"v UInt64"}`},
		{"half of the replica defaults", 1, `{"inner":{"engine":"MergeTree"},"replica_defaults":{"path":"/p"}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			decoded, err := chschema.ViewStorageCodecs()[test.codec].Decode([]byte(test.data))

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
}

// targetRequest compares the stored view with the target each side holds, nil
// for a view that keeps its rows in a table of its own, from a desired source
// that states every view's storage.
func targetRequest(desired, current *chschema.ViewTarget) schemaext.FacetComparisonRequest {
	request := viewStorageRequest(nil, nil, schemaext.ParentState{Desired: true, Current: true})
	request.Desired.Records = targetRecords(desired, func(target chschema.ViewTarget) schemaext.Value {
		return &chschema.DesiredViewStorage{ViewTarget: target}
	})
	request.Current.Records = targetRecords(current, func(target chschema.ViewTarget) schemaext.Value {
		return &chschema.ObservedViewStorage{ViewTarget: target}
	})
	return request
}

func targetRecords(target *chschema.ViewTarget, value func(chschema.ViewTarget) schemaext.Value) []schemaext.FacetRecord {
	if target == nil {
		return nil
	}
	return []schemaext.FacetRecord{{Subject: storedView(), Values: must.Must(schemaext.NewFacets(value(*target)))}}
}

// Two targets that name the same table compare as nothing, the view's schema
// standing in for a target that names none, and so do two views that keep
// their rows in tables of their own.
func TestViewStorageComparisonLeavesTheSameTargetAlone(t *testing.T) {
	tests := []struct {
		name             string
		desired, current *chschema.ViewTarget
	}{
		{name: "the same table", desired: &chschema.ViewTarget{Table: "dst"}, current: &chschema.ViewTarget{Table: "dst"}},
		{name: "qualified by the view's schema", desired: &chschema.ViewTarget{Schema: "analytics", Table: "dst"}, current: &chschema.ViewTarget{Table: "dst"}},
		{name: "another database on both sides", desired: &chschema.ViewTarget{Schema: "archive", Table: "dst"}, current: &chschema.ViewTarget{Schema: "archive", Table: "dst"}},
		{name: "no target", desired: nil, current: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), targetRequest(test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// A target the desired source states differently from the database is
// undecided, naming both places: ClickHouse changes no view's storage in
// place (26.11 answers ALTER TABLE mv MODIFY TO dst with a syntax error), and
// Ptah does not replace the view to move its rows (stokaro/ptah#7131).
func TestViewStorageComparisonReportsAnotherTargetUndecided(t *testing.T) {
	tests := []struct {
		name             string
		desired, current *chschema.ViewTarget
		reason           string
	}{
		{
			name: "another table", desired: &chschema.ViewTarget{Table: "other"}, current: &chschema.ViewTarget{Table: "dst"},
			reason: "the database keeps the view's rows in analytics.dst, and the desired source keeps them in analytics.other",
		},
		{
			name: "another database", desired: &chschema.ViewTarget{Schema: "archive", Table: "dst"}, current: &chschema.ViewTarget{Table: "dst"},
			reason: "the database keeps the view's rows in analytics.dst, and the desired source keeps them in archive.dst",
		},
		{
			name: "a table of its own declared", desired: nil, current: &chschema.ViewTarget{Table: "dst"},
			reason: "the database keeps the view's rows in analytics.dst, and the desired source keeps them in a table of its own",
		},
		{
			name: "a target declared", desired: &chschema.ViewTarget{Table: "dst"}, current: nil,
			reason: "the database keeps the view's rows in a table of its own, and the desired source keeps them in analytics.dst",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), targetRequest(test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{
				Kind: chschema.ViewStorageKind, Subject: storedView(),
				Reason: test.reason + "; ClickHouse changes no view's storage in place, and Ptah does not replace a view for its storage",
			}})
		})
	}
}

// A source that cannot state a view's storage adopts the target the database
// holds, so a replacement of the view creates it again with that target, and
// reports nothing undecided.
func TestViewStorageComparisonAdoptsTheHeldTarget(t *testing.T) {
	c := qt.New(t)

	request := targetRequest(nil, &chschema.ViewTarget{Table: "dst"})
	request.Desired.Coverage = schemaext.Coverage{}

	result, err := viewStorageRuntime().CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Desired.Records, qt.HasLen, 1)
	adopted, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](result.Desired.Records[0].Values, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(adopted, qt.DeepEquals, &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}})
}

// innerRequest compares the stored view with the storage of its inner table on
// each side, nil for a side that carries no value, from a desired source that
// states every view's storage.
func innerRequest(desired *chschema.InnerStorage, current *chschema.ObservedViewStorage) schemaext.FacetComparisonRequest {
	request := viewStorageRequest(nil, nil, schemaext.ParentState{Desired: true, Current: true})
	if desired != nil {
		request.Desired.Records = []schemaext.FacetRecord{{
			Subject: storedView(), Values: must.Must(schemaext.NewFacets(&chschema.DesiredViewStorage{Inner: desired})),
		}}
	}
	if current != nil {
		request.Current.Records = []schemaext.FacetRecord{{Subject: storedView(), Values: must.Must(schemaext.NewFacets(current))}}
	}
	return request
}

// replicatedInner is what a read finds of a view created with ENGINE =
// ReplicatedMergeTree ORDER BY k on a server that leaves its replica defaults
// as shipped.
func replicatedInner() *chschema.ObservedViewStorage {
	return &chschema.ObservedViewStorage{
		Inner: &chschema.InnerStorage{
			Engine:  "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
			OrderBy: "k", PrimaryKey: "k", Settings: "index_granularity = 8192",
		},
		ReplicaDefaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/{uuid}/{shard}", Name: "{replica}"},
	}
}

// statedColumns is the storage of a source that states columns, or none where
// columns is empty.
func statedColumns(columns string) *chschema.InnerStorage {
	return &chschema.InnerStorage{Columns: columns, Engine: "SummingMergeTree", OrderBy: "k", PrimaryKey: "k"}
}

// storedColumns is what a read finds of a view that stores columns. described is
// the list its description needs, which is empty where the query gives columns.
func storedColumns(columns, described string) *chschema.ObservedViewStorage {
	return &chschema.ObservedViewStorage{Inner: statedColumns(described), StoredColumns: columns}
}

// unreadColumns is what a read finds of a view where the server did not say
// which columns its query gives.
func unreadColumns() *chschema.ObservedViewStorage {
	storage := storedColumns("`k` UInt64", "`k` UInt64")
	storage.ColumnsUnread = "Not enough privileges"
	return storage
}

// The storage a view states and the storage the database holds compare by the
// rules of two tables: another spelling of a clause, a setting at its default
// and the replica path the server fills in are no difference.
func TestViewStorageComparisonLeavesTheSameInnerStorageAlone(t *testing.T) {
	tests := []struct {
		name    string
		desired *chschema.InnerStorage
		current *chschema.ObservedViewStorage
	}{
		{"every clause", &everyInnerClause, &chschema.ObservedViewStorage{Inner: &everyInnerClause}},
		{"the bare replicated engine", &chschema.InnerStorage{Engine: "ReplicatedMergeTree", OrderBy: "(k)", PrimaryKey: "(k)"}, replicatedInner()},
		{"the replica path written out", replicatedInner().Inner, replicatedInner()},
		{
			"the default storage stated on one side",
			&chschema.InnerStorage{Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()"}, nil,
		},
		{"the list of a view whose query the server did not describe", statedColumns("k UInt64"), unreadColumns()},
		{"a list that repeats the columns of the query", statedColumns("k UInt64, n UInt64"), storedColumns("`k` UInt64, `n` UInt64", "")},
		{"no list for columns the query gives", statedColumns(""), storedColumns("`k` UInt64, `n` UInt64", "")},
		{"the same list in the spelling of the author", statedColumns("k BIGINT UNSIGNED, n INT"), storedColumns("`k` UInt64, `n` Int32", "`k` UInt64, `n` Int32")},
		{"an index and a codec", statedColumns("k UInt64 CODEC( ZSTD(1) ), INDEX i (k) TYPE minmax GRANULARITY 1"),
			storedColumns("`k` UInt64 CODEC(ZSTD(1)), INDEX i (k) TYPE minmax GRANULARITY 1", "`k` UInt64 CODEC(ZSTD(1)), INDEX i (k) TYPE minmax GRANULARITY 1")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), innerRequest(test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// Storage the desired source states differently is undecided, with both
// statements and the clauses in which they differ: a replacement would drop the
// rows the view holds.
func TestViewStorageComparisonReportsAnotherInnerStorageUndecided(t *testing.T) {
	const unchanged = "; ClickHouse changes no view's storage in place, and Ptah does not replace a view for its storage"
	tests := []struct {
		name    string
		desired *chschema.InnerStorage
		current *chschema.ObservedViewStorage
		reason  string
	}{
		{
			"another engine and key", &chschema.InnerStorage{Engine: "ReplicatedReplacingMergeTree", OrderBy: "v", PrimaryKey: "v"}, replicatedInner(),
			"the database stores the view's rows with ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY k " +
				"SETTINGS index_granularity = 8192, and the desired source stores them with ENGINE = ReplicatedReplacingMergeTree ORDER BY v, " +
				"which differs in ENGINE, PRIMARY KEY, ORDER BY" + unchanged,
		},
		{
			"the default storage declared", nil,
			&chschema.ObservedViewStorage{Inner: &chschema.InnerStorage{Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()", TTL: "d + toIntervalDay(1)"}},
			"the database stores the view's rows with ENGINE = MergeTree ORDER BY tuple() TTL d + toIntervalDay(1), " +
				"and the desired source stores them with ENGINE = MergeTree ORDER BY tuple(), which differs in TTL" + unchanged,
		},
		{
			"no list for columns the query does not give", statedColumns(""), storedColumns("`k` UInt64, `n` Int32", "`k` UInt64, `n` Int32"),
			"the database stores the view's rows with (`k` UInt64, `n` Int32) ENGINE = SummingMergeTree ORDER BY k, " +
				"and the desired source stores them with ENGINE = SummingMergeTree ORDER BY k, which differs in the column list" + unchanged +
				"; the server gives other columns for the view's query than the database holds, so state their list in the source to keep them",
		},
		{
			"another type than the query gives", statedColumns("k UInt64, n Int32"), storedColumns("`k` UInt64, `n` UInt64", ""),
			"the database stores the view's rows with (`k` UInt64, `n` UInt64) ENGINE = SummingMergeTree ORDER BY k, " +
				"and the desired source stores them with (k UInt64, n Int32) ENGINE = SummingMergeTree ORDER BY k, which differs in the column list" + unchanged +
				"; state the column list of the database in the source to keep it",
		},
		{
			"a name in another case", statedColumns("K UInt64, n Int32"), storedColumns("`k` UInt64, `n` Int32", "`k` UInt64, `n` Int32"),
			"the database stores the view's rows with (`k` UInt64, `n` Int32) ENGINE = SummingMergeTree ORDER BY k, " +
				"and the desired source stores them with (K UInt64, n Int32) ENGINE = SummingMergeTree ORDER BY k, which differs in the column list" + unchanged +
				"; state the column list of the database in the source to keep it",
		},
		{
			"no list, and a server that did not say what the query gives", statedColumns(""), unreadColumns(),
			"the database stores the view's rows with (`k` UInt64) ENGINE = SummingMergeTree ORDER BY k, " +
				"and the desired source stores them with ENGINE = SummingMergeTree ORDER BY k, which differs in the column list" + unchanged +
				"; the source states no column list, and the server did not say whether the view's query gives the columns the database holds, " +
				"so state their list in the source: Not enough privileges",
		},
		{
			"a list in another order", statedColumns("n Int32, k UInt64"), storedColumns("`k` UInt64, `n` Int32", "`k` UInt64, `n` Int32"),
			"the database stores the view's rows with (`k` UInt64, `n` Int32) ENGINE = SummingMergeTree ORDER BY k, " +
				"and the desired source stores them with (n Int32, k UInt64) ENGINE = SummingMergeTree ORDER BY k, which differs in the column list" + unchanged +
				"; state the column list of the database in the source to keep it",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), innerRequest(test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{
				Kind: chschema.ViewStorageKind, Subject: storedView(), Reason: test.reason,
			}})
		})
	}
}

// A read says nothing of the columns of a view with the default storage where
// its query gives them, so a list the source states there cannot be compared,
// and the reason says what to do with one that repeats the query.
func TestViewStorageComparisonAsksForNoListOfTheDefaultStorage(t *testing.T) {
	c := qt.New(t)
	stated := chschema.DefaultInnerStorage()
	stated.Columns = "k UInt64"

	result, err := viewStorageRuntime().CompareFacets(t.Context(), innerRequest(&stated, nil))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Reason, qt.Equals, "the database stores the view's rows with ENGINE = MergeTree ORDER BY tuple(), "+
		"and the desired source stores them with (k UInt64) ENGINE = MergeTree ORDER BY tuple(), which differs in the column list; "+
		"ClickHouse changes no view's storage in place, and Ptah does not replace a view for its storage; "+
		"the database holds the columns the view's query gives, so leave the column list out of the source if it repeats them")
}

// A source that states no storage for the view adopts the inner table's, the
// replicated engine in the form a Replicated database accepts, so a replacement
// of the view creates it again with that storage.
func TestViewStorageComparisonAdoptsTheHeldInnerStorage(t *testing.T) {
	c := qt.New(t)
	request := innerRequest(nil, replicatedInner())
	request.Desired.Coverage = schemaext.Coverage{}

	result, err := viewStorageRuntime().CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Desired.Records, qt.HasLen, 1)
	adopted, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](result.Desired.Records[0].Values, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(adopted, qt.DeepEquals, &chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{
		Engine: "ReplicatedMergeTree", OrderBy: "k", PrimaryKey: "k", Settings: "index_granularity = 8192",
	}})
}

// A view with the default storage adopts no column list: a changed query
// replaces the view, and the list of the query it had may not fit the new one.
func TestViewStorageComparisonAdoptsNoColumnsOfTheDefaultStorage(t *testing.T) {
	c := qt.New(t)
	inner := chschema.DefaultInnerStorage()
	inner.Columns = "`k` UInt64, `n` Int32"
	request := innerRequest(nil, &chschema.ObservedViewStorage{Inner: &inner, StoredColumns: inner.Columns})
	request.Desired.Coverage = schemaext.Coverage{}

	result, err := viewStorageRuntime().CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Desired.Records, qt.HasLen, 0)
}

// A view stored the way one without a storage clause is loses its rows with a
// changed query, whatever its columns are; a view with an engine or a clause of
// its own keeps them, because the change is refused.
func TestObservedViewStorage_OwnerReplacementLoss(t *testing.T) {
	inner := chschema.DefaultInnerStorage()
	inner.Columns = "k UInt64"
	expiring := inner
	expiring.TTL = "d + toIntervalDay(1)"
	tests := []struct {
		name    string
		storage chschema.ObservedViewStorage
		want    string
	}{
		{"the default storage with columns", chschema.ObservedViewStorage{Inner: &inner}, ""},
		{"a target", chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}, ""},
		{
			"a TTL", chschema.ObservedViewStorage{Inner: &expiring},
			"keeps its rows in a table of its own, stored with (k UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d + toIntervalDay(1), and a replacement would drop them",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.storage.OwnerReplacementLoss(), qt.Equals, test.want)
		})
	}
}

// Each pair is a column list as an author writes it and as 26.12 stores it.
func TestViewStorageComparisonReadsTheSpellingOfTheAuthor(t *testing.T) {
	tests := []struct {
		name, declared, stored string
	}{
		{"a codec without its arguments", "k UInt64 CODEC(ZSTD), n Int64 codec(Delta, ZSTD)", "`k` UInt64 CODEC(ZSTD(1)), `n` Int64 CODEC(Delta(8), ZSTD(1))"},
		{"a TTL with an interval", "k UInt64, d DateTime TTL d + INTERVAL 1 DAY", "`k` UInt64, `d` DateTime TTL d + toIntervalDay(1)"},
		{"clauses in lower case", "k UInt64 default 1 comment 'it''s'", "`k` UInt64 DEFAULT 1 COMMENT 'it\\'s'"},
		{"a cast", "k UInt64, s String DEFAULT CAST(k AS String)", "`k` UInt64, `s` String DEFAULT CAST(k, 'String')"},
		{"a CASE", "k UInt64, n UInt8 MATERIALIZED CASE WHEN k > 1 THEN 1 ELSE 2 END", "`k` UInt64, `n` UInt8 MATERIALIZED multiIf(k > 1, 1, 2)"},
		{"NULL and NOT NULL", "s String NULL, n Int64 NOT NULL DEFAULT 2", "`s` Nullable(String), `n` Int64 DEFAULT 2"},
		{"NULL and NOT NULL after a value", "a Int32 DEFAULT 1 NULL, b Int32 DEFAULT 1 NOT NULL", "`a` Nullable(Int32) DEFAULT 1, `b` Int32 DEFAULT 1"},
		{"a value that ends in NULL", "a UInt8 DEFAULT k IS NULL, b UInt8 DEFAULT k IS NOT NULL, c Nullable(Int8) DEFAULT NULL", "`a` UInt8 DEFAULT k IS NULL, `b` UInt8 DEFAULT k IS NOT NULL, `c` Nullable(Int8) DEFAULT NULL"},
		{"a constraint in lower case", "k UInt64, constraint c check k>0 AND k<>5", "`k` UInt64, CONSTRAINT c CHECK (k > 0) AND (k != 5)"},
		{"EPHEMERAL without a value", "k UInt64, e Int64 EPHEMERAL", "`k` UInt64, `e` Int64 EPHEMERAL defaultValueOfTypeName('Int64')"},
		{"a value that names a column like a clause", "ttl DateTime, d DateTime DEFAULT ttl TTL d + INTERVAL 1 DAY", "`ttl` DateTime, `d` DateTime DEFAULT ttl TTL d + toIntervalDay(1)"},
		{"the default vector granularity", "v Array(Float32), INDEX i v TYPE vector_similarity('hnsw','L2Distance',3)", "`v` Array(Float32), INDEX i v TYPE vector_similarity('hnsw','L2Distance',3) GRANULARITY 100000000"},
		{"an index in front of the columns, without GRANULARITY", "INDEX i k TYPE minmax, k UInt64", "`k` UInt64, INDEX i k TYPE minmax GRANULARITY 1"},
		{"a Nested column the server splits", "k UInt64, tags Nested(name String, `a b` UInt8) COMMENT 'pairs'", "`k` UInt64, `tags.name` Array(String) COMMENT 'pairs', `tags.a b` Array(UInt8) COMMENT 'pairs'"},
		{"a Nested column the server keeps whole", "k UInt64, tags Nested(name String, v UInt8)", "`k` UInt64, `tags` Nested(name String, v UInt8)"},
		{"the parts of a Nested column of a file", "k UInt64, `tags.name` Array(String)", "k UInt64, tags Nested(name String)"},
		{"a constraint in front of an index", "k UInt64, CONSTRAINT c CHECK k > 0, INDEX i k TYPE minmax GRANULARITY 2", "`k` UInt64, INDEX i k TYPE minmax GRANULARITY 2, CONSTRAINT c CHECK k > 0"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), innerRequest(statedColumns(test.declared), storedColumns(test.stored, test.stored)))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// Each pair differs in one clause, which the comparison must not read as a
// spelling.
func TestViewStorageComparisonReportsAnotherColumnClause(t *testing.T) {
	tests := []struct {
		name, declared, stored string
	}{
		{"a codec argument", "k UInt64 CODEC(ZSTD(3))", "`k` UInt64 CODEC(ZSTD(1))"},
		{"no codec", "k UInt64", "`k` UInt64 CODEC(ZSTD(1))"},
		{"a value", "k UInt64 DEFAULT 1", "`k` UInt64 DEFAULT 2"},
		{"an element of a Nested column", "k UInt64, tags Nested(name String, v UInt8)", "`k` UInt64, `tags.name` Array(String)"},
		{"the type of an element of a Nested column", "k UInt64, tags Nested(name String)", "`k` UInt64, `tags.name` Array(UInt8)"},
		{"the comment of a Nested column", "k UInt64, tags Nested(name String)", "`k` UInt64, `tags.name` Array(String) COMMENT 'pairs'"},
		{"the kind of a value", "k UInt64 DEFAULT 1", "`k` UInt64 MATERIALIZED 1"},
		{"the case of a column in a value", "k String DEFAULT toString(date)", "`k` String DEFAULT toString(Date)"},
		{"a comment", "k UInt64 COMMENT 'a'", "`k` UInt64 COMMENT 'b'"},
		{"a TTL", "k UInt64, d DateTime TTL d + INTERVAL 2 DAY", "`k` UInt64, `d` DateTime TTL d + toIntervalDay(1)"},
		{"a value that names a column like a clause", "ttl DateTime, d DateTime DEFAULT ttl + 1 TTL d + INTERVAL 1 DAY", "`ttl` DateTime, `d` DateTime DEFAULT ttl + 2 TTL d + toIntervalDay(1)"},
		{"nullability", "k String", "`k` Nullable(String)"},
		{"nullability beside a value that ends in NULL", "k UInt64, a Nullable(UInt8) DEFAULT k IS NOT NULL", "`k` UInt64, `a` UInt8 DEFAULT k IS NULL"},
		{"nullability after a value", "k Int32 DEFAULT 1 NOT NULL", "`k` Nullable(Int32) DEFAULT 1"},
		{"a type the source leaves to the server", "k UInt64, n DEFAULT 5", "`k` UInt64, `n` String DEFAULT 5"},
		{"the name of a constraint", "k UInt64, CONSTRAINT c CHECK k > 0", "`k` UInt64, CONSTRAINT d CHECK k > 0"},
		{"the kind of a constraint", "k UInt64, CONSTRAINT c ASSUME k > 0", "`k` UInt64, CONSTRAINT c CHECK k > 0"},
		{"a projection", "k UInt64, PROJECTION p (SELECT k ORDER BY k)", "`k` UInt64, PROJECTION p (SELECT count() GROUP BY k)"},
		{"no index", "k UInt64", "`k` UInt64, INDEX i k TYPE minmax GRANULARITY 1"},
		{"the granularity of an index", "k UInt64, INDEX i k TYPE minmax", "`k` UInt64, INDEX i k TYPE minmax GRANULARITY 2"},
		{"the column of an index", "k UInt64, INDEX i k TYPE minmax", "`k` UInt64, INDEX i K TYPE minmax GRANULARITY 1"},
		{"a constraint", "k UInt64, CONSTRAINT c CHECK k > 0", "`k` UInt64, CONSTRAINT c CHECK k > 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewStorageRuntime().CompareFacets(t.Context(), innerRequest(statedColumns(test.declared), storedColumns(test.stored, test.stored)))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Undecided, qt.HasLen, 1)
			c.Assert(result.Undecided[0].Reason, qt.Contains, "which differs in the column list")
		})
	}
}

func TestPlainViewColumnComparison(t *testing.T) {
	for _, test := range []struct {
		columns   string
		undecided int
	}{{"v UInt64", 0}, {"v UInt32", 1}} {
		t.Run(test.columns, func(t *testing.T) {
			c := qt.New(t)
			id := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "analytics", "totals")
			request := viewStorageRequest(nil, nil, schemaext.ParentState{Desired: true, Current: true})
			request.Owners[0].Subject = id
			request.Current.Records = []schemaext.FacetRecord{{Subject: id, Values: must.Must(schemaext.NewFacets(&chschema.ObservedViewStorage{PlainColumns: "`v` UInt64"}))}}
			request.Desired.Records = []schemaext.FacetRecord{{Subject: id, Values: must.Must(schemaext.NewFacets(&chschema.DesiredViewStorage{PlainColumns: test.columns}))}}
			result, err := viewStorageRuntime().CompareFacets(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Undecided, qt.HasLen, test.undecided)
		})
	}
}

func TestPlainViewQueryColumns(t *testing.T) {
	id := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "analytics", "v")
	for _, test := range []struct {
		name      string
		desired   []schemaext.FacetRecord
		undecided int
	}{
		{name: "implicit"},
		{name: "declared as inferred", desired: []schemaext.FacetRecord{{Subject: id, Values: must.Must(schemaext.NewFacets(&chschema.DesiredViewStorage{PlainColumns: "x UInt64"}))}}},
		{name: "declared change", desired: []schemaext.FacetRecord{{Subject: id, Values: must.Must(schemaext.NewFacets(&chschema.DesiredViewStorage{PlainColumns: "x UInt32"}))}}, undecided: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := viewStorageRequest(nil, nil, schemaext.ParentState{Desired: true, Current: true})
			request.Owners[0].Subject = id
			request.Current.Records = []schemaext.FacetRecord{{Subject: id, Values: must.Must(schemaext.NewFacets(&chschema.ObservedViewStorage{StoredColumns: "`x` UInt64"}))}}
			request.Desired.Records = test.desired
			result, err := viewStorageRuntime().CompareFacets(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, test.undecided)
		})
	}
}
