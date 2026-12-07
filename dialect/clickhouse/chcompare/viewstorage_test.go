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
		FacetComparisons: []engine.FacetComparison{{Target: "clickhouse", OwnerKinds: []objectidentity.Kind{objectidentity.KindMatView},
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

// Each codec carries a target through its wire form unchanged.
func TestViewStorageCodecs_HappyPath(t *testing.T) {
	values := []schemaext.Value{
		&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive", Table: "my dst"}},
		&chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}},
	}
	for i, codec := range chschema.ViewStorageCodecs() {
		t.Run(string(codec.Representation), func(t *testing.T) {
			c := qt.New(t)

			encoded, err := codec.Encode(values[i])
			c.Assert(err, qt.IsNil)
			decoded, err := codec.Decode(encoded)

			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, values[i])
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
				Reason: test.reason + "; ClickHouse changes no view's storage in place, and Ptah does not replace the view to move its rows",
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
