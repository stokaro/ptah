package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/featureselect"
)

// attachmentCollation is SQL Server's identifier rules under collation, as a
// connection resolves them for the names [b], [t], [T] and flag.
func attachmentCollation(collation, tableKey string) identifier.Semantics {
	return identifier.ForSQLServerCatalog(collation).WithResolvedNames([]identifier.ResolvedName{
		{Name: "T", Key: "T"}, {Name: "b", Key: "b"}, {Name: "flag", Key: "flag"}, {Name: "t", Key: tableKey},
	})
}

// TestScope_KeepsAPropertyWithTheTableTheCollationNames projects a
// declaration of the table [b].[t] with an extended property spelled on
// [b].[T], and a database holding the table and the property on [b].[t]
// (stokaro/ptah#7071).
//
// Under a case-insensitive collation [T] is the table [t], so a selection
// that keeps [t] keeps the declared property on both selectors; matched as
// written, it is left out, and the plan drops the property the database
// holds. Under a case-sensitive collation [T] names no table the declaration
// holds: --schemas b selects a table of that name, so the declared property
// stays and the comparison plans it, as a run without a selection does, and
// --include b.t does not select it.
func TestScope_KeepsAPropertyWithTheTableTheCollationNames(t *testing.T) {
	runtime := builtintest.Runtime()
	declaredProperty := mssqlproperty.Property{Schema: "b", Table: "T", Name: "flag", Value: "on"}
	heldProperty := mssqlproperty.Property{Schema: "b", Table: "t", Name: "flag", Value: "on"}
	current := &catalog.Database{
		Schemas: []catalog.Schema{{Name: "b"}},
		Tables:  []catalog.Table{{Schema: "b", Name: "t", Columns: []catalog.Column{{Name: "id", DataType: "int", ColumnType: "int", IsNullable: "YES"}}}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			mssqlproperty.ObservedObject(mssqlproperty.ObservedProperty{Property: heldProperty, ValueType: "nvarchar"}))),
	}
	desired := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "b"}},
		Tables:  []schemamodel.Table{{StructName: "t", Schema: "b", Name: "t"}},
		Fields:  []schemamodel.Field{{StructName: "t", Name: "id", Type: "int", Nullable: true}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			mssqlproperty.DeclaredObject(mssqlproperty.DesiredProperty{Property: declaredProperty}))),
	}
	schemamodel.Finalize(desired)
	tests := []struct {
		name        string
		semantics   identifier.Semantics
		schemas     []string
		include     []string
		wantDesired []objectidentity.ID
	}{
		{name: "case-insensitive, --schemas b", semantics: attachmentCollation("Latin1_General_CI_AS", "T"),
			schemas: []string{"b"}, wantDesired: []objectidentity.ID{declaredProperty.Ref()}},
		{name: "case-insensitive, --include b.t", semantics: attachmentCollation("Latin1_General_CI_AS", "T"),
			include: []string{"b.t"}, wantDesired: []objectidentity.ID{declaredProperty.Ref()}},
		{name: "case-sensitive, --schemas b", semantics: attachmentCollation("Latin1_General_CS_AS", "t"),
			schemas: []string{"b"}, wantDesired: []objectidentity.ID{declaredProperty.Ref()}},
		{name: "case-sensitive, --include b.t", semantics: attachmentCollation("Latin1_General_CS_AS", "t"),
			include: []string{"b.t"}, wantDesired: make([]objectidentity.ID, 0)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			bindings := must.Must(featureselect.CaptureBindings(c.Context(), runtime, "sqlserver", test.semantics,
				featureselect.Side{Representation: schemaext.Observed, Objects: current.FeatureObjects, Coverage: current.FeatureCoverage},
				featureselect.Side{Representation: schemaext.Desired, Objects: desired.FeatureObjects, Coverage: desired.FeatureCoverage}))
			scope := atlasfilter.Scope{Schemas: test.schemas, Include: test.include, Bindings: bindings,
				Selections: runtime.Selections(), DefaultSchema: "dbo", Dialect: "sqlserver"}

			scopedCurrent, currentErr := atlasfilter.ScopeDatabase(current, scope)
			scopedDesired, desiredErr := atlasfilter.ScopeGenerated(desired, scope)

			c.Assert(currentErr, qt.IsNil)
			c.Assert(desiredErr, qt.IsNil)
			c.Assert(scopedCurrent.FeatureObjects.Refs(), qt.DeepEquals, []objectidentity.ID{heldProperty.Ref()})
			c.Assert(scopedDesired.FeatureObjects.Refs(), qt.DeepEquals, test.wantDesired)
		})
	}
}
