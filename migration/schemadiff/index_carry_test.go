package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompare_AnIndexAdditionCarriesItsDeclaration is the property that lets a
// planner render a CREATE INDEX without the document it came from.
//
// The owner is the half worth asserting alongside the definition. An index
// declaration need not name its table -- this one is resolved from the struct
// it was written on -- and a materialized view is an owner too, so the answer
// is derived rather than copied off the index (stokaro/ptah#2315).
func TestCompare_AnIndexAdditionCarriesItsDeclaration(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Widget", Name: "widgets"}},
		Fields: []schemamodel.Field{{StructName: "Widget", Name: "code", Type: "TEXT"}},
		Indexes: []schemamodel.Index{
			{StructName: "Widget", Name: "idx_widgets_code", Fields: []string{"code"}},
		},
	}
	schemamodel.Finalize(desired)

	diff := must.Must(schemadiff.Compare(t.Context(), desired, &catalog.Database{}, must.Must(builtin.New())))

	c.Assert(diff.IndexAdditions(), qt.HasLen, 1)
	c.Assert(diff.IndexesAdded[0].Index.Name, qt.Equals, "idx_widgets_code")
	c.Assert(diff.IndexesAdded[0].Index.Fields, qt.DeepEquals, []string{"code"},
		qt.Commentf("the definition travels with the addition, not looked up from the document"))
	c.Assert(diff.IndexesAdded[0].TableName, qt.Equals, "widgets",
		qt.Commentf("the owner is resolved where the declaration is"))
}

// Compare must carry the definitions a planner needs without looking them
// up in the desired schema again.
func TestCompare_AdditionsCarryDefinitions(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables:    []schemamodel.Table{{StructName: "Task", Name: "tasks"}},
		Fields:    []schemamodel.Field{taskField("a"), {StructName: "Task", Name: "email", Type: "VARCHAR(255)", Nullable: true, Default: "unknown", DefaultSet: true}},
		Sequences: []schemamodel.Sequence{{Name: "s", AsType: "bigint", OwnedBy: "tasks.a"}},
		Enums:     []schemamodel.Enum{{Name: "status", Values: []string{"draft", "live"}}},
		Roles:     []schemamodel.Role{{Name: "app_user", Login: true, CreateDB: true, Inherit: true}},
		Views:     []schemamodel.View{{Name: "active", Body: "SELECT a FROM tasks", WithCheck: true}},
	}
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, heldTasks(), platform.Postgres, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.SequencesAdded.Names(), qt.DeepEquals, []string{"s"})
	c.Assert(diff.SequencesAdded[0].OwnedBy, qt.Equals, "tasks.a")
	c.Assert(diff.SequencesAdded[0].AsType, qt.Equals, "bigint")
	c.Assert(diff.EnumsAdded.Names(), qt.DeepEquals, []string{"status"})
	c.Assert(diff.EnumsAdded[0].Values, qt.DeepEquals, []string{"draft", "live"})
	c.Assert(diff.ViewsAdded.Names(), qt.DeepEquals, []string{"active"})
	c.Assert(diff.ViewsAdded[0].Body, qt.Equals, "SELECT a FROM tasks")
	c.Assert(diff.ViewsAdded[0].WithCheck, qt.IsTrue)
	c.Assert(diff.RolesAdded.Names(), qt.DeepEquals, []string{"app_user"})
	c.Assert(diff.RolesAdded[0].CreateDB, qt.IsTrue)
	c.Assert(diff.RolesAdded[0].Login, qt.IsTrue)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsAdded.Names(), qt.DeepEquals, []string{"email"})
	column := diff.TablesModified[0].ColumnsAdded[0]
	c.Assert(column.Type, qt.Equals, "VARCHAR(255)")
	c.Assert(column.Nullable, qt.IsTrue)
	c.Assert(column.Default, qt.Equals, "unknown")
}

func TestCompare_MaterializedViewAdditionCarriesSchedule(t *testing.T) {
	c := qt.New(t)
	refresh := &chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: chschema.RefreshEvery, Interval: "1 HOUR"}}
	facets := must.Must(must.Must(schemaext.NewFacets(refresh)).WithTargetScope(chschema.RefreshKind, platform.ClickHouse))
	desired := &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{
		Name: "counts", Body: "SELECT count() FROM users", Facets: facets,
	}}}
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, &catalog.Database{}, platform.ClickHouse, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.MaterializedViewsAdded.Names(), qt.DeepEquals, []string{"counts"})
	got, found, err := schemaext.FacetAs[*chschema.DesiredRefresh](diff.MaterializedViewsAdded[0].Facets, chschema.RefreshKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(got.Mode, qt.Equals, chschema.RefreshEvery)
	c.Assert(got.Interval, qt.Equals, "1 HOUR")
}
