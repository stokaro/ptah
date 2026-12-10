package clickhouse_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

// errRowPolicyCatalogAsked answers a query to system.row_policies. It is not
// an access refusal, so a read that sends the query fails with it.
var errRowPolicyCatalogAsked = errors.New("the read asked system.row_policies")

// TestReaderReadSchema_RowPolicyScope_HappyPath reads a database under a run
// whose selection leaves every row policy out. The read sends no query to
// system.row_policies, which would fail it, and records the policies as not
// inspected, outside the run's scope and configured by it, in the common
// record an export writes in its header.
func TestReaderReadSchema_RowPolicyScope_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, answerRowPolicies(nil, errRowPolicyCatalogAsked))
	ctx := readscope.Without(c.Context(), readscope.Owned(chschema.RowPolicyKind))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(schema.NotDescribed.Objects, qt.DeepEquals, []coverage.Object{
		{Kind: coverage.Policy, Reason: coverage.OutsideScope, Provenance: coverage.Configured},
	})
	c.Assert(schema.FeatureCoverage.Lookup(chschema.RowPolicyKind, chschema.RowPolicyRef("", "orders", "tenant")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the run's selection leaves row policies out"})
	c.Assert(schema.FeatureObjects.Len(), qt.Equals, 0)
	c.Assert(schema.Tables, qt.HasLen, 1)
}

// TestReaderReadSchema_RowPolicyScope_FailurePath is the control: a run that
// leaves another owner's model out still reads system.row_policies, and the
// answer fails the read.
func TestReaderReadSchema_RowPolicyScope_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, answerRowPolicies(nil, errRowPolicyCatalogAsked))
	ctx := readscope.Without(c.Context(), readscope.Owned(chschema.RefreshKind))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(ctx)

	c.Assert(err, qt.ErrorIs, errRowPolicyCatalogAsked)
	c.Assert(schema, qt.IsNil)
}
