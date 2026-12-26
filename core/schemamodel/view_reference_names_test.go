package schemamodel_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// referencesTo is a description whose grants, revocation, denial, trigger and
// index each name their relation as name, beside a table report of the schema
// billing and the views a row declares.
func referencesTo(name string, views []schemamodel.View, matviews []schemamodel.MaterializedView) *schemamodel.Database {
	grant := schemamodel.Grant{Role: "app", Privileges: []string{"SELECT"}, OnTable: name}
	return &schemamodel.Database{
		Tables:            []schemamodel.Table{{StructName: "Report", Name: "report", Schema: "billing"}},
		Views:             views,
		MaterializedViews: matviews,
		Grants:            []schemamodel.Grant{grant},
		RevokedGrants:     []schemamodel.Grant{{Role: "app", Privileges: []string{"INSERT"}, OnTable: name}},
		DeniedGrants:      []schemamodel.Grant{{Role: "app", Privileges: []string{"DELETE"}, OnTable: name}},
		Triggers:          []schemamodel.Trigger{{Name: "keep", Table: name, Timing: "INSTEAD OF", Event: "INSERT"}},
		Indexes:           []schemamodel.Index{{Name: "by_id", TableName: name, Fields: []string{"id"}}},
	}
}

// relationNames is the relation each reference of db names, in the order
// [referencesTo] writes them.
func relationNames(db *schemamodel.Database) []string {
	return []string{
		db.Grants[0].OnTable, db.RevokedGrants[0].OnTable, db.DeniedGrants[0].OnTable, db.Triggers[0].Table, db.Indexes[0].TableName,
	}
}

// everyReference is name for each reference [relationNames] lists.
func everyReference(name string) []string {
	return []string{name, name, name, name, name}
}

// TestFinalize_KeepsAReferenceToTheViewItNames holds a grant, a trigger and an
// index on the view report beside a table billing.report. Bound to the table,
// `GRANT SELECT ON report TO app` gives the role the rows of billing.report,
// which the author never named, and the view stays closed.
func TestFinalize_KeepsAReferenceToTheViewItNames(t *testing.T) {
	tests := []struct {
		name     string
		views    []schemamodel.View
		matviews []schemamodel.MaterializedView
		written  string
		want     string
	}{
		{name: "a view of the default schema", views: []schemamodel.View{{Name: "report", Body: "SELECT 1"}}, written: "report", want: "report"},
		{name: "a materialized view of the default schema", matviews: []schemamodel.MaterializedView{{Name: "report", Body: "SELECT 1"}}, written: "report", want: "report"},
		{name: "a view named in full", views: []schemamodel.View{{Name: "public.report", Body: "SELECT 1"}}, written: "public.report", want: "public.report"},
		{name: "the table named in full beside a view", views: []schemamodel.View{{Name: "report", Body: "SELECT 1"}}, written: "billing.report", want: "billing.report"},
		{name: "no view of the name", views: []schemamodel.View{{Name: "other", Body: "SELECT 1"}}, written: "report", want: "billing.report"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := referencesTo(test.written, test.views, test.matviews)

			schemamodel.Finalize(database)

			c.Assert(relationNames(database), qt.DeepEquals, everyReference(test.want))
		})
	}
}

// TestFinalize_LeavesABareGrantOpenBesideAViewOfASchema leaves a bare grant and
// a bare trigger as written where a view that names its schema has the name in
// some letter case. Whether they name that view or the table billing.report
// depends on the schemas the target's session looks in and on how it compares
// names, which Finalize does not know. schemaprep.BindTableReferences settles
// it where the target is known.
func TestFinalize_LeavesABareGrantOpenBesideAViewOfASchema(t *testing.T) {
	tests := []struct {
		name     string
		views    []schemamodel.View
		matviews []schemamodel.MaterializedView
	}{
		{name: "a view of public", views: []schemamodel.View{{Name: "public.report", Body: "SELECT 1"}}},
		{name: "a view of another schema", views: []schemamodel.View{{Name: "stats.report", Body: "SELECT 1"}}},
		{name: "a materialized view of another schema", matviews: []schemamodel.MaterializedView{{Name: "stats.report", Body: "SELECT 1"}}},
		{name: "a view in another letter case", views: []schemamodel.View{{Name: "REPORT", Body: "SELECT 1"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := referencesTo("report", test.views, test.matviews)

			schemamodel.Finalize(database)

			c.Assert(database.Grants[0].OnTable, qt.Equals, "report")
			c.Assert(database.RevokedGrants[0].OnTable, qt.Equals, "report")
			c.Assert(database.DeniedGrants[0].OnTable, qt.Equals, "report")
			c.Assert(database.Triggers[0].Table, qt.Equals, "report")
		})
	}
}

// TestFinalize_AStructsReferenceStaysOnItsTable binds a grant and a trigger a
// struct declares to the table of that struct, beside a view of the table's
// bare name.
func TestFinalize_AStructsReferenceStaysOnItsTable(t *testing.T) {
	c := qt.New(t)
	database := referencesTo("report", []schemamodel.View{{Name: "report", Body: "SELECT 1"}}, nil)
	database.Grants[0].StructName, database.RevokedGrants[0].StructName, database.DeniedGrants[0].StructName = "Report", "Report", "Report"
	database.Triggers[0].StructName, database.Indexes[0].StructName = "Report", "Report"

	schemamodel.Finalize(database)

	c.Assert(relationNames(database), qt.DeepEquals, everyReference("billing.report"))
}
