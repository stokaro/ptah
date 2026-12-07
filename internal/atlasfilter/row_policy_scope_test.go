package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/readscope"
)

// TestKindsLeftOut_OwnerModels pins which selectors keep a read away from an
// owner's model. A selector that names every row policy leaves the ClickHouse
// owner's model out, and the shared policy type leaves out the PostgreSQL
// owner's too; row_policy names the ClickHouse one alone. A selector that
// names one policy, or a glob too deep to reach an object that is not a
// table's, leaves nothing out: a read that skipped the catalog could not tell
// which policy it names.
func TestKindsLeftOut_OwnerModels(t *testing.T) {
	clickHouse := readscope.Owned(chschema.RowPolicyKind)
	postgres := readscope.Owned(pgpolicy.PolicyKind)
	tests := []struct {
		name    string
		exclude []string
		include []string
		want    []readscope.Kind
	}{
		{name: "every policy", exclude: []string{"*[type=policy]"}, want: []readscope.Kind{clickHouse, postgres}},
		{name: "every policy, with no glob", exclude: []string{"[type=policy]"}, want: []readscope.Kind{clickHouse, postgres}},
		{name: "every policy, spelled table.policy", exclude: []string{"*.*[type=policy]"}, want: []readscope.Kind{clickHouse, postgres}},
		{name: "every ClickHouse row policy", exclude: []string{"*[type=row_policy]"}, want: []readscope.Kind{clickHouse}},
		{name: "one named row policy", exclude: []string{"orders.tenant[type=row_policy]"}},
		{name: "a glob that reaches only an object of a table", exclude: []string{"*.*.*[type=row_policy]"}},
		{name: "an include keeps the read", include: []string{"orders"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := atlasfilter.KindsLeftOut(ownerSelections(), test.exclude, test.include)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestExcludeDatabaseReport_WholeOwnerModelMatches counts a selector that names
// every row policy as having named something on a state that holds none: the
// ClickHouse read leaves its policies out for it, and a project's
// `mode "clickhouse"` block names them on every target. A selector that names
// one policy still reports that it named nothing.
func TestExcludeDatabaseReport_WholeOwnerModelMatches(t *testing.T) {
	tests := []struct {
		name      string
		exclude   []string
		unmatched []string
	}{
		{name: "every ClickHouse row policy", exclude: []string{"*[type=row_policy]"}},
		{name: "every policy", exclude: []string{"*[type=policy]"}},
		{name: "one named row policy", exclude: []string{"orders.tenant[type=row_policy]"}, unmatched: []string{"orders.tenant[type=row_policy]"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &catalog.Database{Tables: []catalog.Table{{Name: "orders"}}}
			_, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), db, test.exclude, "analytics")
			c.Assert(err, qt.IsNil)
			c.Assert(report.Unmatched, qt.DeepEquals, test.unmatched)
		})
	}
}
