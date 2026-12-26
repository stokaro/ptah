package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/atlasfilter"
)

// heldStateFixture is a read of a view, a materialized view and a routine that
// roles hold privileges on, beside a table and a second view.
func heldStateFixture() *catalog.Database {
	grant := func(role, objectType, name string) catalog.Grant {
		return catalog.Grant{Role: role, Privilege: "SELECT", ObjectType: objectType, Schema: "app", ObjectName: name}
	}
	return &catalog.Database{
		Tables:    []catalog.Table{{Schema: "app", Name: "payments"}},
		Views:     []catalog.View{{Schema: "app", Name: "salaries"}, {Schema: "app", Name: "other"}},
		MatViews:  []catalog.MaterializedView{{Schema: "app", Name: "totals"}},
		Functions: []catalog.Function{{Schema: "app", Name: "total"}},
		Grants: []catalog.Grant{
			grant("reader", "TABLE", "salaries"), grant("auditor", "TABLE", "salaries"), grant("auditor", "TABLE", "other"),
			grant("auditor", "TABLE", "totals"), grant("auditor", "FUNCTION", "total"), grant("auditor", "TABLE", "payments"),
		},
		ViewParts: []catalog.ViewParts{{
			Schema: "app", Name: "salaries",
			Columns:  []catalog.ViewColumn{{Name: "amount", Comment: "gross"}},
			Attached: []catalog.ViewAttachment{{Kind: catalog.ViewTrigger, Name: "audit"}, {Kind: catalog.ViewRule, Name: "no_delete"}},
		}},
		CreationPrivileges: []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "reader", Privilege: "SELECT"}},
	}
}

// TestExcludeDatabase_KeepsWhatAViewHolds pins that a selector narrows none of
// the facts a rebuild puts back. A DROP takes an excluded trigger, and the
// grant of an excluded role, with the view, so the plan has to see them.
func TestExcludeDatabase_KeepsWhatAViewHolds(t *testing.T) {
	c := qt.New(t)
	schema := heldStateFixture()

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"app.salaries.audit", "reader[type=role]"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.ViewParts, qt.DeepEquals, heldStateFixture().ViewParts)
	c.Assert(got.CreationPrivileges, qt.DeepEquals, heldStateFixture().CreationPrivileges)
	got.ViewParts[0].Columns[0].Comment, got.ViewParts[0].Attached[0].Name = "changed", "changed"
	c.Assert(schema.ViewParts, qt.DeepEquals, heldStateFixture().ViewParts)
}

// TestExcludeDatabase_HoldsOutOfScopeTheGrantsItLeavesOut pins the grants a
// selector takes out of the description. The ones on a view, a materialized
// view or a routine that stays are held out of scope, since the plan can drop
// the object and has to give them back. A grant on a view that is left out
// itself, or on a table, is not: the plan does not drop either.
func TestExcludeDatabase_HoldsOutOfScopeTheGrantsItLeavesOut(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), heldStateFixture(), []string{"*[type=grant]", "app.other"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.Grants, qt.HasLen, 0)
	read := heldStateFixture().Grants
	c.Assert(got.OutOfScope.Grants, qt.DeepEquals, []catalog.Grant{read[0], read[1], read[3], read[4]})
}

// TestExcludeDatabaseReport_ASelectorNamesAPartOfAView pins that a selector for
// a rule, which no other field of the description holds, is not reported as
// one that matches nothing, and one for a rule the view does not have is.
func TestExcludeDatabaseReport_ASelectorNamesAPartOfAView(t *testing.T) {
	c := qt.New(t)

	_, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), heldStateFixture(),
		[]string{"app.salaries.no_delete", "app.salaries.no_insert"}, "")

	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.DeepEquals, []string{"app.salaries.no_insert"})
}
