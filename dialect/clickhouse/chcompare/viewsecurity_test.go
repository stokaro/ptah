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
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

func viewSecurityRuntime() *engine.Runtime {
	return must.Must(engine.New(engine.Provider{
		ID: chschema.Owner, Targets: []engine.Target{{Name: "clickhouse"}}, Codecs: append(chschema.ViewSecurityCodecs(), chdiff.ViewSecurityCodecs()...),
		FacetComparisons: []engine.FacetComparison{{
			Target: "clickhouse", OwnerKinds: []objectidentity.Kind{objectidentity.KindView, objectidentity.KindMatView},
			Kinds: []schemaext.Kind{chschema.ViewSecurityKind}, ChangeKinds: []schemaext.Kind{chdiff.ViewSecurityKind}, Service: chcompare.ViewSecurityService{},
		}},
	}))
}

func securedView(kind objectidentity.Kind) objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(kind, "analytics", "totals")
}

func stated(mode, definer string) *chschema.DesiredViewSecurity {
	return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

func held(mode, definer string) *chschema.ObservedViewSecurity {
	return &chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

// securityRequest compares one view of kind both sides hold, a nil value being
// a view without a clause. The desired source states every view's clause, as a
// read of a database does.
func securityRequest(kind objectidentity.Kind, desired *chschema.DesiredViewSecurity, current *chschema.ObservedViewSecurity) schemaext.FacetComparisonRequest {
	subject := securedView(kind)
	complete := schemaext.Knowledge{State: schemaext.Complete}
	return schemaext.FacetComparisonRequest{
		Target: "clickhouse", Kinds: []schemaext.Kind{chschema.ViewSecurityKind},
		Owners: []schemaext.ParentState{{Subject: subject, Desired: true, Current: true}},
		Desired: schemaext.FacetState{
			Coverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, complete, nil)), Records: securityRecord(subject, desired),
		},
		Current: schemaext.FacetState{
			Coverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, complete, nil)), Records: securityRecord(subject, current),
		},
	}
}

// securityRecord holds value on subject, and nothing for a nil value.
func securityRecord[V interface {
	comparable
	schemaext.Value
}](subject objectidentity.ID, value V) []schemaext.FacetRecord {
	if value == *new(V) {
		return nil
	}
	return []schemaext.FacetRecord{{Subject: subject, Values: must.Must(schemaext.NewFacets(value))}}
}

// The server names an account in every clause it stores, uses it in the
// DEFINER mode alone, and runs a plain view without a clause as INVOKER.
func TestViewSecurityComparisonLeavesTheSameSecurityAlone(t *testing.T) {
	tests := []struct {
		name    string
		view    objectidentity.Kind
		desired *chschema.DesiredViewSecurity
		current *chschema.ObservedViewSecurity
	}{
		{"no clause", objectidentity.KindView, nil, nil},
		{"no clause on a materialized view", objectidentity.KindMatView, nil, nil},
		{"the same definer", objectidentity.KindMatView, stated("DEFINER", "bob"), held("DEFINER", "bob")},
		{"no account named", objectidentity.KindView, stated("DEFINER", ""), held("DEFINER", "bob")},
		{"an account beside NONE", objectidentity.KindView, stated("NONE", ""), held("NONE", "bob")},
		{"another account beside INVOKER", objectidentity.KindView, stated("INVOKER", "carl"), held("INVOKER", "bob")},
		{"INVOKER stated", objectidentity.KindView, stated("INVOKER", ""), nil},
		{"INVOKER held", objectidentity.KindView, nil, held("INVOKER", "")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewSecurityRuntime().CompareFacets(t.Context(), securityRequest(test.view, test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

func TestViewSecurityComparisonReportsAnotherSecurity(t *testing.T) {
	tests := []struct {
		name    string
		view    objectidentity.Kind
		desired *chschema.DesiredViewSecurity
		current *chschema.ObservedViewSecurity
	}{
		{"another definer", objectidentity.KindView, stated("DEFINER", "carl"), held("DEFINER", "bob")},
		{"another mode", objectidentity.KindMatView, stated("NONE", ""), held("DEFINER", "bob")},
		{"a clause gained by a plain view", objectidentity.KindView, stated("DEFINER", ""), nil},
		{"a clause gained by a materialized view", objectidentity.KindMatView, stated("NONE", ""), nil},
		{"a clause lost by a plain view", objectidentity.KindView, nil, held("NONE", "")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewSecurityRuntime().CompareFacets(t.Context(), securityRequest(test.view, test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Changes, qt.DeepEquals, []schemaext.FacetChange{{
				Kind:   chschema.ViewSecurityKind,
				Change: schemaext.ChangeRecord{Subject: securedView(test.view), Value: chdiff.NewViewSecurity(test.view, test.current, test.desired)},
			}})
		})
	}
}

// ClickHouse takes no clause away from a materialized view, and a replacement
// would drop its rows, so a database that has no clause to copy leaves the
// decision to the author. The view keeps the clause until then, also where the
// plan replaces it for another reason.
func TestViewSecurityComparisonLeavesALostClauseOfAMaterializedViewUndecided(t *testing.T) {
	c := qt.New(t)

	result, err := viewSecurityRuntime().CompareFacets(t.Context(), securityRequest(objectidentity.KindMatView, nil, held("DEFINER", "bob")))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{
		Kind: chschema.ViewSecurityKind, Subject: securedView(objectidentity.KindMatView),
		Reason: "the database holds the view with DEFINER = `bob` SQL SECURITY DEFINER, and the desired source has the view without a clause; " +
			"ClickHouse has no ALTER that takes the clause away, so the view keeps it, also where the plan creates the view again; " +
			"state the clause in the source, or drop the view and apply again",
	}})
	c.Assert(comparedSecurity(c, result, securedView(objectidentity.KindMatView)), qt.DeepEquals, stated("DEFINER", "bob"))
}

// comparedSecurity is the clause the comparison gives the desired view subject,
// nil for none.
func comparedSecurity(c *qt.C, result schemaext.FacetComparisonResult, subject objectidentity.ID) *chschema.DesiredViewSecurity {
	c.Helper()
	for _, record := range result.Desired.Records {
		if record.Subject.Key() == subject.Key() {
			security, _, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](record.Values, chschema.ViewSecurityKind)
			c.Assert(err, qt.IsNil)
			return security
		}
	}
	return nil
}

// Any definer satisfies a clause that names none, so a plan that writes the view
// again for another reason names the one the database has. Without the name, the
// account that runs the plan becomes the definer.
func TestViewSecurityComparisonNamesTheHeldDefiner(t *testing.T) {
	own := held("DEFINER", "ptah")
	own.OwnAccount = true
	tests := []struct {
		name          string
		desired, want *chschema.DesiredViewSecurity
		current       *chschema.ObservedViewSecurity
	}{
		{"no account named", stated("DEFINER", ""), stated("DEFINER", "bob"), held("DEFINER", "bob")},
		{"the account of the read", stated("DEFINER", ""), stated("DEFINER", ""), own},
		{"an account beside NONE", stated("NONE", ""), stated("NONE", ""), held("NONE", "bob")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := viewSecurityRuntime().CompareFacets(t.Context(), securityRequest(objectidentity.KindMatView, test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(comparedSecurity(c, result, securedView(objectidentity.KindMatView)), qt.DeepEquals, test.want)
		})
	}
}

// otherKindRequest declares a view of kind under the name of a view of the
// other kind that the database holds with current.
func otherKindRequest(kind, other objectidentity.Kind, desired *chschema.DesiredViewSecurity, current *chschema.ObservedViewSecurity) schemaext.FacetComparisonRequest {
	request := securityRequest(kind, desired, nil)
	request.Owners = []schemaext.ParentState{{Subject: securedView(kind), Desired: true}, {Subject: securedView(other), Current: true}}
	request.Current.Records = securityRecord(securedView(other), current)
	return request
}

// A view that changes its kind is dropped and created under its name. A source
// that states no clause keeps the held one, and one that decides is followed.
func TestViewSecurityComparisonKeepsTheClauseOfAViewThatChangesItsKind(t *testing.T) {
	const plain, stored = objectidentity.KindView, objectidentity.KindMatView
	tests := []struct {
		name     string
		request  schemaext.FacetComparisonRequest
		kind     objectidentity.Kind
		coverage schemaext.Coverage
		want     *chschema.DesiredViewSecurity
	}{
		{name: "a materialized view becomes a plain one", kind: plain, request: otherKindRequest(plain, stored, nil, held("DEFINER", "bob")), want: stated("DEFINER", "bob")},
		{name: "a plain view becomes a materialized one", kind: stored, request: otherKindRequest(stored, plain, nil, held("NONE", "")), want: stated("NONE", "")},
		{name: "INVOKER stays behind", kind: stored, request: otherKindRequest(stored, plain, nil, held("INVOKER", ""))},
		{name: "a clause the source states", kind: plain, request: otherKindRequest(plain, stored, stated("NONE", ""), held("DEFINER", "bob")), want: stated("NONE", "")},
		{name: "a clause that names no account", kind: stored, request: otherKindRequest(stored, plain, stated("DEFINER", ""), held("DEFINER", "bob")), want: stated("DEFINER", "bob")},
		{name: "a clause that names another account", kind: stored, request: otherKindRequest(stored, plain, stated("DEFINER", "eve"), held("DEFINER", "bob")), want: stated("DEFINER", "eve")},
		{name: "a clause that names no account beside NONE", kind: stored, request: otherKindRequest(stored, plain, stated("DEFINER", ""), held("NONE", "bob")), want: stated("DEFINER", "")},
		{
			name: "a source that has the view without a clause", kind: plain, request: otherKindRequest(plain, stored, nil, held("DEFINER", "bob")),
			coverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.request.Desired.Coverage = test.coverage

			result, err := viewSecurityRuntime().CompareFacets(t.Context(), test.request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(comparedSecurity(c, result, securedView(test.kind)), qt.DeepEquals, test.want)
		})
	}
}

// A view that takes the place of one whose clause the read could not describe
// would run with other rights, so the comparison refuses it unless the source
// states a clause of its own.
func TestViewSecurityComparisonOfAViewThatReplacesAnUndescribedOne(t *testing.T) {
	const plain, stored = objectidentity.KindView, objectidentity.KindMatView
	undescribed := func(desired *chschema.DesiredViewSecurity) schemaext.FacetComparisonRequest {
		request := otherKindRequest(plain, stored, desired, nil)
		request.Desired.Coverage = schemaext.Coverage{}
		request.Current.Coverage = must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{{
			Kind: chschema.ViewSecurityKind, Subject: securedView(stored), Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "an unknown mode"},
		}}))
		return request
	}

	t.Run("a source without a clause", func(t *testing.T) {
		c := qt.New(t)

		_, err := viewSecurityRuntime().CompareFacets(t.Context(), undescribed(nil))

		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		c.Assert(err, qt.ErrorMatches, `.*whose security clause the read could not describe \(an unknown mode\); state the clause in the source.*`)
	})
	t.Run("a source that has the view without a clause", func(t *testing.T) {
		c := qt.New(t)
		request := undescribed(nil)
		request.Desired.Coverage = must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))

		result, err := viewSecurityRuntime().CompareFacets(t.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(comparedSecurity(c, result, securedView(plain)), qt.IsNil)
	})
	t.Run("a source with one", func(t *testing.T) {
		c := qt.New(t)

		result, err := viewSecurityRuntime().CompareFacets(t.Context(), undescribed(stated("NONE", "")))

		c.Assert(err, qt.IsNil)
		c.Assert(comparedSecurity(c, result, securedView(plain)), qt.DeepEquals, stated("NONE", ""))
	})
}

// A source that makes no claim about the kind leaves the view with the clause
// the database holds, which a plan that writes the view again then states. The
// name of the account that replayed the source is not carried over.
func TestViewSecurityComparisonAdoptsTheHeldClause(t *testing.T) {
	own := held("DEFINER", "ptah")
	own.OwnAccount = true
	tests := []struct {
		name    string
		view    objectidentity.Kind
		current *chschema.ObservedViewSecurity
		want    *chschema.DesiredViewSecurity
	}{
		{"a plain view", objectidentity.KindView, held("NONE", ""), stated("NONE", "")},
		{"a materialized view", objectidentity.KindMatView, held("DEFINER", "bob"), stated("DEFINER", "bob")},
		{"the account of the read", objectidentity.KindMatView, own, stated("DEFINER", "")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := securityRequest(test.view, nil, test.current)
			request.Desired.Coverage = schemaext.Coverage{}

			result, err := viewSecurityRuntime().CompareFacets(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Desired.Records, qt.HasLen, 1)
			adopted, _, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](result.Desired.Records[0].Values, chschema.ViewSecurityKind)
			c.Assert(err, qt.IsNil)
			c.Assert(adopted, qt.DeepEquals, test.want)
			c.Assert(request.Desired.Records, qt.HasLen, 0)
		})
	}
}

// A clause the read could not describe is undecided, so a comparison never
// reads the view as one without a clause.
func TestViewSecurityComparisonReportsAnUndescribedClauseUndecided(t *testing.T) {
	c := qt.New(t)
	subject := securedView(objectidentity.KindView)
	request := securityRequest(objectidentity.KindView, stated("NONE", ""), nil)
	request.Current.Coverage = must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{{
		Kind: chschema.ViewSecurityKind, Subject: subject, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "an unknown mode"},
	}}))

	result, err := viewSecurityRuntime().CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.DeepEquals, []schemaext.UndecidedChange{{
		Kind: chschema.ViewSecurityKind, Subject: subject, Reason: "the read could not describe the security clause of the ClickHouse view: an unknown mode",
	}})
}

// The creation and the removal of a view belong to the common view.
func TestViewSecurityComparisonLeavesAViewOfOneSideAlone(t *testing.T) {
	for _, owner := range []schemaext.ParentState{{Desired: true}, {Current: true}} {
		c := qt.New(t)
		request := securityRequest(objectidentity.KindView, stated("NONE", ""), held("DEFINER", "bob"))
		owner.Subject = request.Owners[0].Subject
		request.Owners[0] = owner

		result, err := (chcompare.ViewSecurityService{}).CompareFacets(t.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.Changes, qt.HasLen, 0)
		c.Assert(result.Undecided, qt.HasLen, 0)
	}
}

func TestViewSecurityComparison_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		edit func(*schemaext.FacetComparisonRequest)
		want error
	}{
		{"another target", func(r *schemaext.FacetComparisonRequest) { r.Target = "mysql" }, ptaherr.ErrUnsupportedDialect},
		{"another kind", func(r *schemaext.FacetComparisonRequest) { r.Kinds = []schemaext.Kind{chschema.RefreshKind} }, schemaext.ErrInvalidValue},
		{"a table", func(r *schemaext.FacetComparisonRequest) { r.Owners[0].Subject.Kind = objectidentity.KindTable }, schemaext.ErrInvalidValue},
		{"a view named twice", func(r *schemaext.FacetComparisonRequest) { r.Owners = append(r.Owners, r.Owners[0]) }, schemaext.ErrInvalidValue},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := securityRequest(objectidentity.KindView, stated("NONE", ""), nil)
			test.edit(&request)

			result, err := (chcompare.ViewSecurityService{}).CompareFacets(t.Context(), request)

			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(result, qt.DeepEquals, schemaext.FacetComparisonResult{})
		})
	}
}
