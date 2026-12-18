package engine_test

import (
	"context"
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/migration/schemadiff"
)

// replacedObjectRef names an object of conversionFirst: one standing on its
// own, or, with a parent, one below the table orders.
func replacedObjectRef(parent string) objectidentity.ID {
	builder := objectidentity.NewBuilder(identifier.ForDialect("postgres"))
	ref := builder.SchemaScopedParts(objectidentity.Kind(conversionFirst), "", "first")
	if parent != "" {
		ref.Parent = builder.TableParts("", parent).Name
	}
	return ref
}

// replacingObjectProvider compares the one declared object and answers a
// change that replaces it.
func replacingObjectProvider() engine.Provider {
	provider := comparisonProvider(comparisonFunc(func(_ context.Context, r schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
		return schemaext.ObjectComparisonResult{Complete: true, Desired: r.Desired,
			Changes: []schemaext.ChangeRecord{{Subject: r.Desired.Objects.Refs()[0], Value: &replacingChange{Number: 1}}}}, nil
	}))
	encode := func(value schemaext.Payload) (json.RawMessage, error) { return json.Marshal(value) }
	provider.Codecs = append(provider.Codecs, schemaext.Codec{
		Prototype: &replacingChange{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"type":"object","properties":{"Number":{"type":"integer"}}}`),
		Clone:      func(v schemaext.Payload) (schemaext.Payload, error) { return v.(*replacingChange).CloneChange(), nil },
		Encode:     encode, Canonical: encode,
		Decode: func(data json.RawMessage) (schemaext.Payload, error) {
			return schemaext.DecodeJSON[*replacingChange](data)
		},
	})
	provider.Comparisons[0].ChangeKinds = append(provider.Comparisons[0].ChangeKinds, replacingKind)
	return provider
}

// withReplacementPlanning registers a planning service on the target that
// plans replacingChange, as a provider does that writes the drop and the
// creation itself.
func withReplacementPlanning(provider engine.Provider) engine.Provider {
	provider.Codecs = append(provider.Codecs, planningCodec())
	provider.Planning = []engine.Planning{{Target: "custom", Kinds: []schemaext.Kind{replacingKind},
		OperationKinds: []schemaext.Kind{planningOperationKind}, Service: planningFunc(plannedFixture)}}
	return provider
}

// replacedObjectSchemas declare and hold the object ref names, of another
// value on each side, and the table orders on both.
func replacedObjectSchemas(c *qt.C, ref objectidentity.ID) (*schemamodel.Database, *catalog.Database) {
	c.Helper()
	desired := must.Must(schemaext.NewObjects(schemaext.Object{Ref: ref, Value: &conversionValue{ID: conversionFirst, Number: 1}}))
	current := must.Must(schemaext.NewObjects(schemaext.Object{Ref: ref, Value: &conversionValue{ID: conversionFirst, Number: 2}}))
	return &schemamodel.Database{Tables: []schemamodel.Table{{Name: "orders", StructName: "Order"}},
			Fields: []schemamodel.Field{{Name: "id", StructName: "Order", Type: "INTEGER", Primary: true}}, FeatureObjects: desired},
		&catalog.Database{Tables: []catalog.Table{{Name: "orders", Columns: []catalog.Column{{Name: "id", DataType: "INTEGER", IsPrimaryKey: true}}}},
			FeatureObjects: current}
}

// A provider that plans a change of a native object standing on its own
// replaces the object itself, so the change reaches the diff as any other
// change of the object and is planned by that provider.
func TestNativeObjectReplacement_HappyPath(t *testing.T) {
	c := qt.New(t)
	ref := replacedObjectRef("")
	runtime := mustRuntime(c, withReplacementPlanning(replacingObjectProvider()))
	desired, current := replacedObjectSchemas(c, ref)

	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "alternate", runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.FeatureChanges, qt.HasLen, 1)
	c.Assert(diff.FeatureChanges[0].Subject.Name.Source, qt.Equals, "first")
	c.Assert(schemaext.ReplacesOwner(diff.FeatureChanges[0].Value), qt.IsTrue)
}

// The host replaces no common object but a materialized view or a routine. A
// native object whose change no service plans, and one below a table, whose
// replacement would rebuild the table, are refused.
func TestNativeObjectReplacement_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		parent   string
		provider engine.Provider
	}{
		{name: "a change no service plans", provider: replacingObjectProvider()},
		{name: "an object below a table", parent: "orders", provider: withReplacementPlanning(replacingObjectProvider())},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref := replacedObjectRef(test.parent)
			runtime := mustRuntime(c, test.provider)
			desired, current := replacedObjectSchemas(c, ref)

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "alternate", runtime)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*requires replacing an object this host cannot replace.*`)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// PlansChange answers for the change kinds a planning service on the target
// registered, under an alias of the target too, and for nothing else.
func TestRuntimePlansChange(t *testing.T) {
	c := qt.New(t)
	runtime := mustRuntime(c, planningProvider(planningFunc(plannedFixture)))
	for _, test := range []struct {
		name    string
		runtime *engine.Runtime
		target  string
		kind    schemaext.Kind
		want    bool
	}{
		{name: "a planned change kind", runtime: runtime, target: "custom", kind: conversionSecond, want: true},
		{name: "a planned change kind on an alias", runtime: runtime, target: "alternate", kind: conversionFirst, want: true},
		{name: "an operation kind", runtime: runtime, target: "custom", kind: planningOperationKind},
		{name: "an unknown target", runtime: runtime, target: "other", kind: conversionFirst},
		{name: "a nil runtime", target: "custom", kind: conversionFirst},
		{name: "the zero runtime", runtime: &engine.Runtime{}, target: "custom", kind: conversionFirst},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.runtime.PlansChange(test.target, test.kind), qt.Equals, test.want)
		})
	}
}

// A table is replaced by no owner: rebuilding it would lose its rows, so a
// change that asks for it is refused even where a planning service plans the
// change.
func TestPlannedTableReplacement_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := mustRuntime(c, withReplacementPlanning(withReplacingChanges(facetProvider(facetComparisonFunc(
		func(_ context.Context, r schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
			return schemaext.FacetComparisonResult{Complete: true, Desired: r.Desired, Changes: []schemaext.FacetChange{{
				Kind: r.Kinds[0], Change: schemaext.ChangeRecord{Subject: r.Owners[0].Subject, Value: &replacingChange{Number: 1}},
			}}}, nil
		},
	)))))
	desired, current := facetSchemas()

	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "alternate", runtime)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*requires replacing an object this host cannot replace.*`)
	c.Assert(diff, qt.IsNil)
}
