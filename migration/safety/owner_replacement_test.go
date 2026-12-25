package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/synonym"
	"ptah.run/migration/safety"
)

// TestAssessRendered_RatesACoreReplacementAsAChange drops an object of the core
// model through its node, which by itself always loses the object. The nodes
// around it decide whether the plan does.
func TestAssessRendered_RatesACoreReplacementAsAChange(t *testing.T) {
	view := ast.NewCreateView("totals").SetBody("SELECT 1 AS a")
	for _, test := range []struct {
		name  string
		nodes []ast.Node
		want  []safety.Severity
	}{
		{name: "a view the plan creates again",
			nodes: []ast.Node{ast.NewDropView("totals"), view},
			want:  []safety.Severity{safety.Warning, safety.Safe}},
		{name: "a view the plan created",
			nodes: []ast.Node{view, ast.NewDropView("totals")},
			want:  []safety.Severity{safety.Safe, safety.Safe}},
		{name: "a view that is gone",
			nodes: []ast.Node{ast.NewDropView("totals")},
			want:  []safety.Severity{safety.Destructive}},
		{name: "a view that takes the ones that read it with it",
			nodes: []ast.Node{ast.NewDropView("totals").SetCascade(), view},
			want:  []safety.Severity{safety.Destructive, safety.Safe}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			assessments, err := safety.AssessRendered(c.Context(), must.Must(builtin.New()), test.nodes, "postgres")
			c.Assert(err, qt.IsNil)
			c.Assert(severities(assessments), qt.DeepEquals, test.want)
		})
	}
}

// severities are those of assessments, in order.
func severities(assessments []safety.StatementAssessment) []safety.Severity {
	got := make([]safety.Severity, 0, len(assessments))
	for _, assessment := range assessments {
		got = append(got, assessment.Severity)
	}
	return got
}

// TestAssessRendered_RatesAnOwnerReplacementAsAChange drops an object through
// the operations of its owner. A drop that the plan makes good is a warning, as
// it is for an object of the core model, and one that nothing makes good is
// destructive.
func TestAssessRendered_RatesAnOwnerReplacementAsAChange(t *testing.T) {
	publication := func(action pgpublication.Action) ast.Node {
		return &ast.ExtensionStatement{Payload: &pgpublication.Operation{Name: "feed", Action: action, AllTables: action == pgpublication.Create}}
	}
	quantity := pgtype.Target{Kind: pgtype.DomainKind, Name: "qty"}
	created := &ast.ExtensionStatement{Payload: &pgtype.CreateDomain{Target: quantity, BaseType: "bigint"}}
	for _, test := range []struct {
		name, dialect string
		nodes         []ast.Node
		want          []safety.Severity
	}{
		{name: "a synonym of another object", dialect: "sqlserver",
			nodes: []ast.Node{synonymOperation(synonym.Retarget, "dbo", "orders_alias")},
			want:  []safety.Severity{safety.Warning, safety.Warning}},
		{name: "a synonym that is gone", dialect: "sqlserver",
			nodes: []ast.Node{synonymOperation(synonym.Drop, "dbo", "orders_alias")},
			want:  []safety.Severity{safety.Destructive}},
		{name: "a publication in another membership form", dialect: "postgres",
			nodes: []ast.Node{publication(pgpublication.DropForRebuild), publication(pgpublication.Create)},
			want:  []safety.Severity{safety.Warning, safety.Safe}},
		{name: "a publication that is gone", dialect: "postgres",
			nodes: []ast.Node{publication(pgpublication.Drop)},
			want:  []safety.Severity{safety.Destructive}},
		{name: "a domain over another type", dialect: "postgres",
			nodes: []ast.Node{&ast.ExtensionStatement{Payload: &pgtype.Drop{Target: quantity, Rebuild: true}}, created},
			want:  []safety.Severity{safety.Warning, safety.Safe}},
		{name: "a domain that takes its columns with it", dialect: "postgres",
			nodes: []ast.Node{&ast.ExtensionStatement{Payload: &pgtype.Drop{Target: quantity, Cascade: true}}, created},
			want:  []safety.Severity{safety.Destructive, safety.Safe}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			assessments, err := safety.AssessRendered(c.Context(), must.Must(builtin.New()), test.nodes, test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(severities(assessments), qt.DeepEquals, test.want)
		})
	}
}
