package chreverse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chreverse"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

func viewSecurityRuntime() *engine.Runtime {
	return must.Must(engine.New(engine.Provider{
		ID: "example.org/view-security-reversal", Targets: []engine.Target{{Name: "clickhouse"}},
		Codecs:    append(chschema.ViewSecurityCodecs(), chdiff.ViewSecurityCodecs()...),
		Reversals: []engine.Reversal{{Target: "clickhouse", Kinds: []schemaext.Kind{chdiff.ViewSecurityKind}, Service: chreverse.ViewSecurityService{}}},
	}))
}

func securedView(kind objectidentity.Kind) objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(kind, "analytics", "totals")
}

var (
	bob  = chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	none = chschema.ViewSecurity{Mode: chschema.SecurityNone}
)

// Undoing a change writes the clause the view had, and none where a plain view
// had none, since CREATE OR REPLACE VIEW leaves the clause out.
func TestViewSecurityReversal_HappyPath(t *testing.T) {
	tests := []struct {
		name          string
		view          objectidentity.Kind
		before        *chschema.ObservedViewSecurity
		after         *chschema.DesiredViewSecurity
		inverseBefore *chschema.ObservedViewSecurity
		inverseAfter  *chschema.DesiredViewSecurity
		strategy      string
	}{
		{
			name: "a plain view", view: objectidentity.KindView,
			before: &chschema.ObservedViewSecurity{ViewSecurity: bob}, after: &chschema.DesiredViewSecurity{ViewSecurity: none},
			inverseBefore: &chschema.ObservedViewSecurity{ViewSecurity: none}, inverseAfter: &chschema.DesiredViewSecurity{ViewSecurity: bob},
			strategy: "give the view back the security it had",
		},
		{
			name: "a plain view that had no clause", view: objectidentity.KindView,
			after:         &chschema.DesiredViewSecurity{ViewSecurity: none},
			inverseBefore: &chschema.ObservedViewSecurity{ViewSecurity: none},
			strategy:      "give the view back the security it had",
		},
		{
			name: "a plain view that lost its clause", view: objectidentity.KindView,
			before:       &chschema.ObservedViewSecurity{ViewSecurity: bob},
			inverseAfter: &chschema.DesiredViewSecurity{ViewSecurity: bob},
			strategy:     "give the view back the security it had",
		},
		{
			name: "a materialized view", view: objectidentity.KindMatView,
			before: &chschema.ObservedViewSecurity{ViewSecurity: bob}, after: &chschema.DesiredViewSecurity{ViewSecurity: none},
			inverseBefore: &chschema.ObservedViewSecurity{ViewSecurity: none}, inverseAfter: &chschema.DesiredViewSecurity{ViewSecurity: bob},
			strategy: "give the view back the security it had",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			subject := securedView(test.view)
			record := schemaext.ChangeRecord{Subject: subject, Value: chdiff.NewViewSecurity(test.view, test.before, test.after)}

			result, err := viewSecurityRuntime().ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: "clickhouse", Changes: []schemaext.ChangeRecord{record}})

			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.HasLen, 1)
			c.Assert(result[0].Change, qt.DeepEquals, schemaext.ChangeRecord{
				Subject: subject, Value: chdiff.NewViewSecurity(test.view, test.inverseBefore, test.inverseAfter),
			})
			c.Assert(result[0].Strategy, qt.Equals, test.strategy)
			c.Assert(result[0].Limitations, qt.HasLen, 0)
		})
	}
}

// ClickHouse takes no clause away from a materialized view, so undoing the
// change that gave it one plans nothing and says what stays.
func TestViewSecurityReversalKeepsAClauseTheServerCannotTakeAway(t *testing.T) {
	c := qt.New(t)
	subject := securedView(objectidentity.KindMatView)
	after := &chschema.DesiredViewSecurity{ViewSecurity: bob}

	result, err := viewSecurityRuntime().ReverseChanges(t.Context(), schemaext.ReversalRequest{
		Target: "clickhouse", Changes: []schemaext.ChangeRecord{{Subject: subject, Value: chdiff.NewViewSecurity(subject.Kind, nil, after)}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.DeepEquals, []schemaext.Reversal{{
		Change:   schemaext.ChangeRecord{Subject: subject},
		Strategy: "keep the security clause the change gave the materialized view",
		Limitations: []string{"Materialized view totals had no SQL SECURITY clause, and ClickHouse has no statement that takes one away. " +
			"The view keeps the clause and its rows; to remove the clause, drop the view and create it again."},
		ForwardState: []schemaext.ProjectedValue{{
			Placement: schemaext.FacetPlacement, Kind: chschema.ViewSecurityKind, Value: &chschema.ObservedViewSecurity{ViewSecurity: bob},
		}},
	}})
}

func TestViewSecurityReversal_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*schemaext.ReversalRequest)
		want error
	}{
		{"target", func(r *schemaext.ReversalRequest) { r.Target = "mysql" }, ptaherr.ErrUnsupportedDialect},
		{"wrong model", func(r *schemaext.ReversalRequest) { r.Changes[1].Value = &chdiff.Refresh{} }, schemaext.ErrInvalidValue},
		{"no operand", func(r *schemaext.ReversalRequest) { r.Changes[1].Value = &chdiff.ViewSecurity{} }, schemaext.ErrInvalidValue},
		{"a table subject", func(r *schemaext.ReversalRequest) { r.Changes[1].Subject.Kind = objectidentity.KindTable }, schemaext.ErrInvalidValue},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			change := func() schemaext.ChangeRecord {
				subject := securedView(objectidentity.KindView)
				return schemaext.ChangeRecord{Subject: subject, Value: chdiff.NewViewSecurity(subject.Kind, nil, &chschema.DesiredViewSecurity{ViewSecurity: bob})}
			}
			request := schemaext.ReversalRequest{Target: "clickhouse", Changes: []schemaext.ChangeRecord{change(), change()}}
			test.edit(&request)

			result, err := (chreverse.ViewSecurityService{}).ReverseChanges(t.Context(), request)

			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(result, qt.IsNil)
		})
	}
}
