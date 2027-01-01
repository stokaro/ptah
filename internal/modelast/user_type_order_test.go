package modelast_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/builtinlowering"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/modelast"
)

// userTypeOrderDatabase declares one type of each kind naming another kind, in
// both directions, so a whole-schema render that emits kind by kind gets one
// direction wrong whichever kind it puts first.
func userTypeOrderDatabase() schemamodel.Database {
	return schemamodel.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d_comp"), Value: &pgtype.DesiredDomain{BaseType: "addr"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d_range"), Value: &pgtype.DesiredDomain{BaseType: "myrange"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d_int"), Value: &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "addr"),
				Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "street", Type: "text"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "measure"),
				Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "qty", Type: "d_int"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "", "myrange"), Value: &pgtype.DesiredRange{Subtype: "integer"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "", "posrange"), Value: &pgtype.DesiredRange{Subtype: "d_int"}})),
	}
}

// TestCollectDatabase_CreatesUserTypesBeforeTheTypesThatNameThem is the ordering
// property for the whole-schema render, the one `ptah generate` writes out.
//
// The migration planner has the same property with its own guard. Both are
// needed: they are separate emitters over the same three kinds, and the planner
// only ever sees the types a diff adds.
func TestCollectDatabase_CreatesUserTypesBeforeTheTypesThatNameThem(t *testing.T) {
	c := qt.New(t)

	statements := must.Must(modelast.CollectDatabase(userTypeOrderDatabase(), "postgres", builtinlowering.ForTarget(context.Background(), builtintest.Runtime(), "postgres", capability.ForDialect("postgres"))))
	sql, err := builtin.RenderSQL("postgres", statements.Statements...)
	c.Assert(err, qt.IsNil)

	tests := []struct {
		name    string
		earlier string
		later   string
	}{
		{
			name:    "a composite precedes the domain over it",
			earlier: `CREATE TYPE "addr" AS`,
			later:   `CREATE DOMAIN "d_comp" AS`,
		},
		{
			name:    "a range precedes the domain over it",
			earlier: `CREATE TYPE "myrange" AS RANGE`,
			later:   `CREATE DOMAIN "d_range" AS`,
		},
		{
			name:    "a domain precedes the composite whose field uses it",
			earlier: `CREATE DOMAIN "d_int" AS`,
			later:   `CREATE TYPE "measure" AS`,
		},
		{
			name:    "a domain precedes the range whose subtype uses it",
			earlier: `CREATE DOMAIN "d_int" AS`,
			later:   `CREATE TYPE "posrange" AS RANGE`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			assertRenderedBefore(c, sql, test.earlier, test.later)
		})
	}
}

func assertRenderedBefore(c *qt.C, sql, earlier, later string) {
	c.Helper()

	earlierIndex := strings.Index(sql, earlier)
	laterIndex := strings.Index(sql, later)
	c.Assert(earlierIndex, qt.Not(qt.Equals), -1, qt.Commentf("missing %q in:\n%s", earlier, sql))
	c.Assert(laterIndex, qt.Not(qt.Equals), -1, qt.Commentf("missing %q in:\n%s", later, sql))
	c.Assert(earlierIndex < laterIndex, qt.IsTrue, qt.Commentf("expected %q before %q in:\n%s", earlier, later, sql))
}
