package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

func TestScopeGenerated_ExcludesBothColumnRenameNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := columnRenameSchema()
	filtered, err := atlasfilter.ScopeGenerated(db, atlasfilter.Scope{
		Selections:    selectext.None(),
		DefaultSchema: "main",
		Exclude:       []string{"customers.email", "customers.address"},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(filtered.Fields, qt.DeepEquals, db.Fields[:1])
}

func TestScopeGenerated_ExcludesOnlyColumnRenameDestination_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := atlasfilter.ScopeGenerated(columnRenameSchema(), atlasfilter.Scope{
		Selections:    selectext.None(),
		DefaultSchema: "main",
		Exclude:       []string{"customers.email"},
	})
	c.Assert(err, qt.ErrorMatches, `.*renamed_from: selection keeps source "customers.address" but excludes destination "customers.email".*`)
}

func columnRenameSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Customers", Name: "customers"}},
		Fields: []schemamodel.Field{
			{StructName: "Customers", Name: "id", Type: "integer"},
			{StructName: "Customers", Name: "email", Type: "text", RenamedFrom: "address"},
		},
	}
}
