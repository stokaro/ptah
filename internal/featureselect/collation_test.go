package featureselect_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/engine/builtin"
	"ptah.run/internal/featureselect"
)

// propertyCollation is SQL Server's identifier rules under collation, as a
// connection resolves them for the names [t], [T], [b] and flag: under a
// case-insensitive collation [t] and [T] are one name.
func propertyCollation(collation, tableKey string) identifier.Semantics {
	return identifier.ForSQLServerCatalog(collation).WithResolvedNames([]identifier.ResolvedName{
		{Name: "T", Key: "T"}, {Name: "b", Key: "b"}, {Name: "flag", Key: "flag"}, {Name: "t", Key: tableKey},
	})
}

// TestCaptureBindings_OneRecordPerObjectUnderTheCollation captures an extended
// property declared on [b].[T] and the one the database holds on [b].[t].
// Under a case-insensitive collation they are one property, so the bindings
// hold one record, and the table the property hangs off decides for both
// sides of a scope. Under a case-sensitive collation they are two.
func TestCaptureBindings_OneRecordPerObjectUnderTheCollation(t *testing.T) {
	runtime := must.Must(builtin.New())
	declared := mssqlproperty.Property{Schema: "b", Table: "T", Name: "flag", Value: "on"}
	held := mssqlproperty.Property{Schema: "b", Table: "t", Name: "flag", Value: "on"}
	sides := []featureselect.Side{
		{Representation: schemaext.Desired, Objects: must.Must(schemaext.NewObjects(
			mssqlproperty.DeclaredObject(mssqlproperty.DesiredProperty{Property: declared})))},
		{Representation: schemaext.Observed, Objects: must.Must(schemaext.NewObjects(
			mssqlproperty.ObservedObject(mssqlproperty.ObservedProperty{Property: held, ValueType: "nvarchar"})))},
	}
	tests := []struct {
		name      string
		semantics identifier.Semantics
		want      []objectidentity.ID
	}{
		{name: "case-insensitive", semantics: propertyCollation("Latin1_General_CI_AS", "T"), want: []objectidentity.ID{declared.Ref()}},
		{name: "case-sensitive", semantics: propertyCollation("Latin1_General_CS_AS", "t"), want: []objectidentity.ID{declared.Ref(), held.Ref()}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			bindings, err := featureselect.CaptureBindings(c.Context(), runtime, "sqlserver", test.semantics, sides...)

			c.Assert(err, qt.IsNil)
			var objects []objectidentity.ID
			for _, bound := range bindings.Objects() {
				objects = append(objects, bound.Object)
			}
			c.Assert(objects, qt.DeepEquals, test.want)
			c.Assert(bindings.Attached(held.Ref()), qt.IsTrue)
		})
	}
}

// TestBindingsSelect_DecidesOneObjectOnBothSides selects each side with a
// table check that keeps the table [b].[t] alone, as written. Under a
// case-insensitive collation the declared property on [b].[T] and the held
// one on [b].[t] are one record, whose attachment was captured last from the
// held side, so the declared property is kept with the held one rather than
// judged by its own spelling.
func TestBindingsSelect_DecidesOneObjectOnBothSides(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	declared := mssqlproperty.Property{Schema: "b", Table: "T", Name: "flag", Value: "on"}
	held := mssqlproperty.Property{Schema: "b", Table: "t", Name: "flag", Value: "on"}
	desired := featureselect.Side{Representation: schemaext.Desired, Objects: must.Must(schemaext.NewObjects(
		mssqlproperty.DeclaredObject(mssqlproperty.DesiredProperty{Property: declared})))}
	current := featureselect.Side{Representation: schemaext.Observed, Objects: must.Must(schemaext.NewObjects(
		mssqlproperty.ObservedObject(mssqlproperty.ObservedProperty{Property: held, ValueType: "nvarchar"})))}
	bindings := must.Must(featureselect.CaptureBindings(c.Context(), runtime, "sqlserver",
		propertyCollation("Latin1_General_CI_AS", "T"), desired, current))

	kept, _, err := bindings.Select(desired.Objects, desired.Coverage, keepTables("b.t"))

	c.Assert(err, qt.IsNil)
	c.Assert(kept.Refs(), qt.DeepEquals, []objectidentity.ID{declared.Ref()})
	c.Assert(bindings.Identifiers().TableIdentityKey("t"), qt.Equals, "T")
}
