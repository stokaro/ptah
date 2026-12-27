package engine_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
)

type facetComparisonFunc func(context.Context, schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error)

func (f facetComparisonFunc) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	return f(ctx, request)
}

func facetProvider(service schemaext.FacetComparisonService) engine.Provider {
	provider := comparisonProvider(nil)
	provider.Comparisons = nil
	provider.FacetComparisons = []engine.FacetComparison{{Target: "custom", OwnerKinds: []objectidentity.Kind{objectidentity.KindTable}, Kinds: []schemaext.Kind{conversionFirst, conversionSecond}, ChangeKinds: []schemaext.Kind{comparedKind}, Service: service}}
	return provider
}

func facetRequest() schemaext.FacetComparisonRequest {
	owner := objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "orders")
	return schemaext.FacetComparisonRequest{
		Target: "alternate", Owners: []schemaext.ParentState{{Subject: owner, Desired: true, Current: true}},
		Desired: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: owner, Values: must.Must(schemaext.NewFacets(
			&conversionValue{ID: conversionFirst, Number: 1}, &conversionValue{ID: conversionSecond, Number: 2},
		))}}},
		Current: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: owner, Values: must.Must(schemaext.NewFacets(
			&conversionValue{ID: conversionFirst}, &conversionValue{ID: conversionSecond},
		))}}},
	}
}

func facetReply(request schemaext.FacetComparisonRequest) schemaext.FacetComparisonResult {
	return schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired, Changes: []schemaext.FacetChange{{
		Kind: conversionFirst, Change: schemaext.ChangeRecord{Subject: request.Owners[0].Subject, Value: &comparedChange{Number: 9}},
	}}}
}

func TestFacetComparisonBatchesModelsAndOwnsReplySnapshots(t *testing.T) {
	c := qt.New(t)
	calls := 0
	var received schemaext.FacetComparisonRequest
	var reply schemaext.FacetComparisonResult
	provider := facetProvider(facetComparisonFunc(func(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		calls++
		c.Assert(ctx, qt.Equals, t.Context())
		received = request
		reply = facetReply(request)
		return reply, nil
	}))
	runtime := mustRuntime(c, provider)
	provider.FacetComparisons[0].Kinds[0] = "example.org/changed"
	provider.FacetComparisons[0].Service = nil
	request := facetRequest()
	result, err := runtime.CompareFacets(t.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(calls, qt.Equals, 1)
	c.Assert(received.Target, qt.Equals, "custom")
	c.Assert(received.Kinds, qt.DeepEquals, []schemaext.Kind{conversionFirst, conversionSecond})
	c.Assert(result.Desired.Records, qt.HasLen, 1)
	c.Assert(result.Desired.Records[0].Values.Len(), qt.Equals, 2)
	reply.Changes[0].Change.Value.(*comparedChange).Number = 100
	received.Owners[0].Desired = false
	c.Assert(result.Changes[0].Change.Value.(*comparedChange).Number, qt.Equals, 9)
	c.Assert(request.Owners[0].Desired, qt.IsTrue)
}

func TestFacetComparisonRefusesMissingEvidenceAndParentOwnedChanges(t *testing.T) {
	for _, test := range []struct {
		name   string
		adjust func(*schemaext.FacetComparisonRequest)
	}{
		{name: "uninspected current value", adjust: func(r *schemaext.FacetComparisonRequest) { r.Current = schemaext.FacetState{} }},
		{name: "undeclared desired state", adjust: func(r *schemaext.FacetComparisonRequest) { r.Desired = schemaext.FacetState{} }},
		{name: "new common owner", adjust: func(r *schemaext.FacetComparisonRequest) {
			r.Current = schemaext.FacetState{}
			r.Owners[0].Current = false
		}},
		{name: "removed common owner", adjust: func(r *schemaext.FacetComparisonRequest) {
			r.Desired = schemaext.FacetState{}
			r.Owners[0].Desired = false
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := facetRequest()
			test.adjust(&request)
			runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, r schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
				return facetReply(r), nil
			})))
			result, err := runtime.CompareFacets(t.Context(), request)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(result.Complete, qt.IsFalse)
			c.Assert(result.Changes, qt.HasLen, 0)
		})
	}
}

func TestFacetComparisonRefusesLostDeclarationsAndIncompleteReplies(t *testing.T) {
	for _, test := range []struct {
		name   string
		adjust func(*schemaext.FacetComparisonResult)
	}{
		{name: "incomplete", adjust: func(r *schemaext.FacetComparisonResult) { r.Complete = false }},
		{name: "lost declaration", adjust: func(r *schemaext.FacetComparisonResult) { r.Desired.Records = nil }},
		{name: "duplicate change", adjust: func(r *schemaext.FacetComparisonResult) { r.Changes = append(r.Changes, r.Changes[0]) }},
		{name: "conflicting diagnostic", adjust: func(r *schemaext.FacetComparisonResult) {
			r.Undecided = []schemaext.UndecidedChange{{Kind: conversionFirst, Subject: r.Changes[0].Change.Subject, Reason: "unknown"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
				result := facetReply(request)
				test.adjust(&result)
				return result, nil
			})))
			result, err := runtime.CompareFacets(t.Context(), facetRequest())
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(result.Complete, qt.IsFalse)
			c.Assert(result.Changes, qt.HasLen, 0)
		})
	}
}

// comparedDesired runs a comparison of request that returns values for the first
// desired record in place of the declared ones.
func comparedDesired(c *qt.C, request schemaext.FacetComparisonRequest, values ...schemaext.Value) (schemaext.FacetComparisonResult, error) {
	c.Helper()
	runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, captured schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		captured.Desired.Records[0].Values = must.Must(schemaext.NewFacets(values...))
		return schemaext.FacetComparisonResult{Complete: true, Desired: captured.Desired}, nil
	})))
	return runtime.CompareFacets(c.Context(), request)
}

// A declaration may leave a part of its value to the database. The comparison
// fills that part in, and the value itself says that it still is what the
// source declares.
func TestFacetComparisonMayCompleteADeclaration(t *testing.T) {
	c := qt.New(t)
	request := facetRequest()
	open, second := &conversionValue{ID: conversionFirst, Number: openNumber}, &conversionValue{ID: conversionSecond, Number: 2}
	completed := &conversionValue{ID: conversionFirst, Number: 7}
	request.Desired.Records[0].Values = must.Must(schemaext.NewFacets(open, second))

	result, err := comparedDesired(c, request, completed, second)

	c.Assert(err, qt.IsNil)
	got, found, err := result.Desired.Records[0].Values.Get(conversionFirst)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(got, qt.DeepEquals, schemaext.Value(completed))
}

// A part the source states is not open, so a comparison may not replace it.
func TestFacetComparisonRefusesAnotherValueForADeclaration(t *testing.T) {
	c := qt.New(t)

	result, err := comparedDesired(c, facetRequest(), &conversionValue{ID: conversionFirst, Number: 7}, &conversionValue{ID: conversionSecond, Number: 2})

	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(err, qt.ErrorMatches, ".*discarded an explicit declaration.*")
	c.Assert(result.Complete, qt.IsFalse)
}

// viewKindRequest declares a view of kind that states nothing and that the
// database does not hold. The database holds a view of heldKind under heldName
// with a value.
func viewKindRequest(kind, heldKind objectidentity.Kind, heldName string) schemaext.FacetComparisonRequest {
	builder := objectidentity.NewBuilder(identifier.ForDialect("postgres"))
	declared, held := builder.SchemaScopedParts(kind, "", "totals"), builder.SchemaScopedParts(heldKind, "", heldName)
	return schemaext.FacetComparisonRequest{
		Target: "alternate", Owners: []schemaext.ParentState{{Subject: declared, Desired: true}, {Subject: held, Current: true}},
		Desired: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: declared}}},
		Current: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: held, Values: must.Must(schemaext.NewFacets(&conversionValue{ID: conversionFirst, Number: 7}))}}},
	}
}

func viewKindRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	provider := facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		declared := slices.IndexFunc(request.Owners, func(owner schemaext.ParentState) bool { return owner.Desired })
		values := must.Must(schemaext.NewFacets(&conversionValue{ID: conversionFirst, Number: 7}))
		return schemaext.FacetComparisonResult{Complete: true, Desired: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: request.Owners[declared].Subject, Values: values}}}}, nil
	}))
	provider.FacetComparisons[0].OwnerKinds = []objectidentity.Kind{objectidentity.KindView, objectidentity.KindMatView, objectidentity.KindTable}
	return mustRuntime(c, provider)
}

// A plain view that becomes a materialized one under its name is dropped and
// created, so a comparison may carry the held setting over, in both directions.
func TestFacetComparisonMayKeepTheValueOfAViewThatChangesItsKind(t *testing.T) {
	for _, test := range []struct{ kind, held objectidentity.Kind }{
		{objectidentity.KindView, objectidentity.KindMatView},
		{objectidentity.KindMatView, objectidentity.KindView},
	} {
		t.Run(string(test.kind), func(t *testing.T) {
			c := qt.New(t)

			result, err := viewKindRuntime(c).CompareFacets(t.Context(), viewKindRequest(test.kind, test.held, "totals"))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Desired.Records, qt.HasLen, 1)
			c.Assert(result.Desired.Records[0].Values.Kinds(), qt.DeepEquals, []schemaext.Kind{conversionFirst})
		})
	}
}

// Only a view under the same name lends its value. A view of another name and a
// table do not become the declared view.
func TestFacetComparisonRefusesTheValueOfAnotherObject(t *testing.T) {
	for _, test := range []struct {
		name, held string
		kind       objectidentity.Kind
	}{
		{name: "another name", held: "other", kind: objectidentity.KindView},
		{name: "a table", held: "totals", kind: objectidentity.KindTable},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewKindRuntime(c).CompareFacets(t.Context(), viewKindRequest(objectidentity.KindMatView, test.kind, test.held))

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, ".*invented an unrelated value.*")
			c.Assert(result.Complete, qt.IsFalse)
		})
	}
}

func TestFacetComparisonFailureAndCancellationDiscardOutput(t *testing.T) {
	failure := errors.New("facet owner disconnected")
	for _, test := range []struct {
		name   string
		cancel bool
		err    error
		want   error
	}{
		{name: "provider failure", err: failure, want: failure},
		{name: "cancellation", cancel: true, want: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cancelCall := map[bool]func(){true: cancel, false: func() {}}[test.cancel]
			runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
				cancelCall()
				return facetReply(request), test.err
			})))
			result, err := runtime.CompareFacets(ctx, facetRequest())
			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(result.Complete, qt.IsFalse)
			c.Assert(result.Changes, qt.HasLen, 0)
		})
	}
}

func TestFacetComparisonRequiresSelectedOwner(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(nil)
	provider.FacetComparisons = nil
	runtime := mustRuntime(c, provider)
	result, err := runtime.CompareFacets(t.Context(), facetRequest())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(result.Complete, qt.IsFalse)
}

func facetCoverage(registry schemaext.Registry, representation schemaext.Representation, state schemaext.KnowledgeState, claims ...schemaext.SubjectCoverage) schemaext.Coverage {
	var definitions []schemaext.KindCoverage
	for _, model := range registry.Definitions() {
		if (model.Kind == conversionFirst || model.Kind == conversionSecond) && model.Representation == representation {
			definitions = append(definitions, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: state, Reason: "source knowledge"})})
		}
	}
	return must.Must(schemaext.NewCoverage(representation, definitions, claims))
}

func TestFacetComparisonRespectsSubjectLimitsOverConcreteValues(t *testing.T) {
	for _, test := range []struct {
		side    schemaext.Representation
		state   schemaext.KnowledgeState
		wantErr error
		changes int
	}{
		{schemaext.Desired, schemaext.Uninspected, nil, 1},
		{schemaext.Desired, schemaext.Unrepresentable, schemaext.ErrInvalidValue, 0},
		{schemaext.Observed, schemaext.Uninspected, schemaext.ErrInvalidValue, 0},
		{schemaext.Observed, schemaext.Unrepresentable, schemaext.ErrInvalidValue, 0},
	} {
		t.Run(string(test.side)+"/"+string(test.state), func(t *testing.T) {
			c := qt.New(t)
			runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
				return facetReply(request), nil
			})))
			request := facetRequest()
			states := map[schemaext.Representation]*schemaext.FacetState{schemaext.Desired: &request.Desired, schemaext.Observed: &request.Current}
			states[test.side].Coverage = facetCoverage(runtime.Codecs(), test.side, schemaext.Complete, schemaext.SubjectCoverage{
				Kind: conversionFirst, Subject: request.Owners[0].Subject, Knowledge: schemaext.Knowledge{State: test.state, Reason: "partial settings"},
			})
			result, err := runtime.CompareFacets(t.Context(), request)
			c.Assert(err, qt.ErrorIs, test.wantErr)
			c.Assert(result.Complete, qt.Equals, test.wantErr == nil)
			c.Assert(result.Changes, qt.HasLen, test.changes)
		})
	}
}

func TestFacetComparisonDistinguishesAbsentAndUnknownSettings(t *testing.T) {
	for _, side := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		t.Run(string(side), func(t *testing.T) {
			c := qt.New(t)
			runtime := mustRuntime(c, facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
				return facetReply(request), nil
			})))
			request := facetRequest()
			states := map[schemaext.Representation]*schemaext.FacetState{schemaext.Desired: &request.Desired, schemaext.Observed: &request.Current}
			states[side].Records = nil
			unknown, err := runtime.CompareFacets(t.Context(), request)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(unknown.Complete, qt.IsFalse)
			states[side].Coverage = facetCoverage(runtime.Codecs(), side, schemaext.Uninspected, schemaext.SubjectCoverage{
				Kind: conversionFirst, Subject: request.Owners[0].Subject, Knowledge: schemaext.Knowledge{State: schemaext.Absent},
			})
			known := must.Must(runtime.CompareFacets(t.Context(), request))
			c.Assert(known.Complete, qt.IsTrue)
			c.Assert(known.Changes, qt.HasLen, 1)
		})
	}
}

func TestFacetComparisonRejectsCompetingChangesFromSeparateBatches(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(facetComparisonFunc(func(_ context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		return facetReply(request), nil
	}))
	provider.FacetComparisons[0].Kinds = []schemaext.Kind{conversionFirst}
	provider.FacetComparisons = append(provider.FacetComparisons, engine.FacetComparison{
		Target: "custom", OwnerKinds: []objectidentity.Kind{objectidentity.KindTable}, Kinds: []schemaext.Kind{conversionSecond}, ChangeKinds: []schemaext.Kind{comparedKind}, Service: facetComparisonFunc(changedFacet),
	})
	runtime := mustRuntime(c, provider)
	result, err := runtime.CompareFacets(t.Context(), facetRequest())
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(result.Complete, qt.IsFalse)
	c.Assert(result.Changes, qt.HasLen, 0)
}

func TestComparisonWithoutHandlerDistinguishesNoClaimFromEncounteredState(t *testing.T) {
	for _, test := range []struct {
		name  string
		state schemaext.KnowledgeState
		want  error
	}{
		{name: "known empty namespace", state: schemaext.Complete},
		{name: "uninspected namespace", state: schemaext.Uninspected},
		{name: "unrepresentable namespace", state: schemaext.Unrepresentable, want: ptaherr.ErrUnsupportedFeature},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			provider := facetProvider(nil)
			provider.FacetComparisons = nil
			runtime := mustRuntime(c, provider)
			coverage := facetCoverage(runtime.Codecs(), schemaext.Desired, test.state)
			facets := facetRequest()
			facets.Desired = schemaext.FacetState{Coverage: coverage}
			facets.Current = schemaext.FacetState{}
			_, err := runtime.CompareFacets(t.Context(), facets)
			c.Assert(err, qt.ErrorIs, test.want)
			_, err = runtime.CompareObjects(t.Context(), schemaext.ObjectComparisonRequest{
				Target: "alternate", Desired: schemaext.ObjectState{Coverage: coverage}, Parents: facets.Owners,
			})
			c.Assert(err, qt.ErrorIs, test.want)
			_, err = runtime.CompareFeatures(t.Context(), schemaext.ComparisonRequest{
				Target: "alternate", Desired: schemaext.FeatureState{Coverage: coverage}, Owners: facets.Owners,
			})
			c.Assert(err, qt.ErrorIs, test.want)
		})
	}
}

func TestExplicitFacetLimitRequiresHandlerEvenWithoutValues(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(nil)
	provider.FacetComparisons = nil
	runtime := mustRuntime(c, provider)
	request := facetRequest()
	request.Desired = schemaext.FacetState{Coverage: facetCoverage(runtime.Codecs(), schemaext.Desired, schemaext.Uninspected, schemaext.SubjectCoverage{
		Kind: conversionFirst, Subject: request.Owners[0].Subject, Knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "this table was not inspected"},
	})}
	request.Current = schemaext.FacetState{}
	_, err := runtime.CompareFacets(t.Context(), request)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	_, err = runtime.CompareFeatures(t.Context(), schemaext.ComparisonRequest{Target: request.Target, Desired: schemaext.FeatureState{Coverage: request.Desired.Coverage}, Owners: request.Owners})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}

func TestUninspectedNamespaceKeepsItsKnowledgeWithoutTargetHandler(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(nil)
	provider.FacetComparisons = nil
	runtime := mustRuntime(c, provider)
	coverage := facetCoverage(runtime.Codecs(), schemaext.Desired, schemaext.Uninspected)
	result := must.Must(runtime.CompareFeatures(t.Context(), schemaext.ComparisonRequest{Target: "alternate", Desired: schemaext.FeatureState{Coverage: coverage}}))
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Desired.Coverage.KindRecords(), qt.DeepEquals, coverage.KindRecords())
}

// An owner that registers no change kinds accounts for its settings without
// changing them: its reply is accepted while it reports no change, and a reply
// that carries one is refused, so registering no kinds cannot widen what an
// owner may plan.
func TestFacetComparisonWithoutChangeKinds_AcceptsNoChange(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(facetComparisonFunc(func(_ context.Context, r schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		return schemaext.FacetComparisonResult{Complete: true, Desired: r.Desired}, nil
	}))
	provider.FacetComparisons[0].ChangeKinds = nil

	result, err := mustRuntime(c, provider).CompareFacets(t.Context(), facetRequest())

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Desired.Records, qt.HasLen, 1)
}

func TestFacetComparisonWithoutChangeKinds_RefusesAChange(t *testing.T) {
	c := qt.New(t)
	provider := facetProvider(facetComparisonFunc(func(_ context.Context, r schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
		return facetReply(r), nil
	}))
	provider.FacetComparisons[0].ChangeKinds = nil

	result, err := mustRuntime(c, provider).CompareFacets(t.Context(), facetRequest())

	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(err, qt.ErrorMatches, `.*unrelated or duplicate facet change payload .*`)
	c.Assert(result.Complete, qt.IsFalse)
}
