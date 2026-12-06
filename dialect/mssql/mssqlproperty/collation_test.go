package mssqlproperty_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlproperty"
)

// caseSensitive are SQL Server's identifier rules under a case-sensitive
// collation, as a connection resolves them: [B] and [b] are two names, each
// its own class.
func caseSensitive() identifier.Semantics {
	return identifier.ForSQLServerCatalog("Latin1_General_CS_AS").WithResolvedNames([]identifier.ResolvedName{
		{Name: " b", Key: " b"}, {Name: "B", Key: "B"}, {Name: "b", Key: "b"}, {Name: "flag", Key: "flag"},
		{Name: "id", Key: "id"}, {Name: "t", Key: "t"},
	})
}

// caseInsensitive are SQL Server's identifier rules under a case-insensitive
// collation, as a connection resolves them: [B] and [b] are one name, keyed
// by the smaller of the two.
func caseInsensitive() identifier.Semantics {
	return identifier.ForSQLServerCatalog("Latin1_General_CI_AS").WithResolvedNames([]identifier.ResolvedName{
		{Name: " b", Key: " b"}, {Name: "B", Key: "B"}, {Name: "FLAG", Key: "FLAG"}, {Name: "ID", Key: "ID"},
		{Name: "T", Key: "T"}, {Name: "b", Key: "B"}, {Name: "flag", Key: "FLAG"}, {Name: "id", Key: "ID"},
		{Name: "t", Key: "T"},
	})
}

// TestProperty_RefWithKeysUnderTheCollation keys a property as the
// connection compares the names of its address: a property on [B].[t] and one
// on [b].[t] are one under a case-insensitive collation and two under a
// case-sensitive one (stokaro/ptah#6633). The column compares as a column
// name. SQL Server ignores a trailing space under every collation and keeps a
// leading one.
func TestProperty_RefWithKeysUnderTheCollation(t *testing.T) {
	tests := []struct {
		name      string
		semantics identifier.Semantics
		a, b      mssqlproperty.Property
		same      bool
	}{
		{name: "the schema under a case-insensitive collation", semantics: caseInsensitive(),
			a: property("B", "T", "", "flag", ""), b: property("b", "t", "", "flag", ""), same: true},
		{name: "the schema under a case-sensitive collation", semantics: caseSensitive(),
			a: property("B", "t", "", "flag", ""), b: property("b", "t", "", "flag", ""), same: false},
		{name: "the column and the name under a case-insensitive collation", semantics: caseInsensitive(),
			a: property("b", "t", "ID", "FLAG", ""), b: property("b", "t", "id", "flag", ""), same: true},
		{name: "a trailing space", semantics: caseSensitive(),
			a: property("b ", "t ", "", "flag", ""), b: property("b", "t", "", "flag", ""), same: true},
		{name: "a leading space", semantics: caseInsensitive(),
			a: property(" b", "t", "", "flag", ""), b: property("b", "t", "", "flag", ""), same: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.a.RefWith(test.semantics).Key() == test.b.RefWith(test.semantics).Key(), qt.Equals, test.same)
		})
	}
}

// compareUnder compares desired with current on SQL Server under semantics.
func compareUnder(c *qt.C, semantics identifier.Semantics, desired, current schemaext.ObjectState) (schemaext.ObjectComparisonResult, error) {
	c.Helper()
	return mssqlproperty.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: semantics, Kinds: []schemaext.Kind{mssqlproperty.Kind},
		Desired: desired, Current: current,
	})
}

// changedValues is each change of a comparison as its two values, empty where
// the side is absent.
func changedValues(result schemaext.ObjectComparisonResult) [][2]string {
	var values [][2]string
	for _, record := range result.Changes {
		change := record.Value.(*mssqlproperty.Change)
		var pair [2]string
		if change.Before != nil {
			pair[0] = change.Before.Schema + "=" + change.Before.Value
		}
		if change.After != nil {
			pair[1] = change.After.Schema + "=" + change.After.Value
		}
		values = append(values, pair)
	}
	return values
}

// TestCompareService_KeysUnderTheCollation_HappyPath compares properties on
// [B].[t] and [b].[t] on a database whose collation keeps the two schemas
// apart. Each declaration pairs with the property of its own table, so a
// database that agrees plans nothing and a changed value on one changes that
// one alone. Under a case-insensitive collation a declared property on
// [B].[T] is the held one on [b].[t], and a declaration of a property the read
// could not describe is left alone however it spells the table.
func TestCompareService_KeysUnderTheCollation_HappyPath(t *testing.T) {
	upper := property("B", "t", "", "flag", "upper")
	lower := property("b", "t", "", "flag", "lower")
	held := schemaext.ObjectState{Objects: objects(qt.New(t), observed(upper), observed(lower)), Coverage: complete(schemaext.Observed)}
	tests := []struct {
		name      string
		semantics identifier.Semantics
		desired   []mssqlproperty.Property
		current   schemaext.ObjectState
		changes   [][2]string
		declared  int
	}{
		{name: "each schema its own property", semantics: caseSensitive(),
			desired: []mssqlproperty.Property{upper, lower}, current: held, declared: 2},
		{name: "a changed value on one table", semantics: caseSensitive(),
			desired: []mssqlproperty.Property{upper, property("b", "t", "", "flag", "changed")}, current: held,
			changes: [][2]string{{"b=lower", "b=changed"}}, declared: 2},
		{name: "another spelling under a case-insensitive collation", semantics: caseInsensitive(),
			desired:  []mssqlproperty.Property{property("B", "T", "", "FLAG", "lower")},
			current:  schemaext.ObjectState{Objects: objects(qt.New(t), observed(lower)), Coverage: complete(schemaext.Observed)},
			declared: 1},
		{name: "a value the read could not describe, spelled another way", semantics: caseInsensitive(),
			desired: []mssqlproperty.Property{property("B", "T", "", "FLAG", "on")},
			current: schemaext.ObjectState{Coverage: complete(schemaext.Observed, schemaext.SubjectCoverage{
				Kind: mssqlproperty.Kind, Subject: lower.Ref(), Knowledge: mssqlproperty.UnrepresentableValue("int")})},
			declared: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declarations := make([]schemaext.Object, 0, len(test.desired))
			for _, declaration := range test.desired {
				declarations = append(declarations, declared(declaration))
			}

			result, err := compareUnder(c, test.semantics,
				schemaext.ObjectState{Objects: objects(c, declarations...), Coverage: complete(schemaext.Desired)}, test.current)

			c.Assert(err, qt.IsNil)
			c.Assert(changedValues(result), qt.DeepEquals, test.changes)
			c.Assert(result.Desired.Objects.Len(), qt.Equals, test.declared)
		})
	}
}

// TestCompareService_KeysUnderTheCollation_FailurePath refuses two declared
// properties that a case-insensitive collation makes one, since the database
// cannot hold both and a plan would pair each with the same held property.
func TestCompareService_KeysUnderTheCollation_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired := schemaext.ObjectState{Objects: objects(c,
		declared(property("B", "t", "", "flag", "upper")),
		declared(property("b", "t", "", "flag", "lower"))), Coverage: complete(schemaext.Desired)}

	result, err := compareUnder(c, caseInsensitive(), desired, schemaext.ObjectState{Coverage: complete(schemaext.Observed)})

	c.Assert(err, qt.ErrorIs, schemaext.ErrDuplicate)
	c.Assert(err, qt.ErrorMatches, `.*extended properties .+ and .+ are one property under the database collation`)
	c.Assert(result.Changes, qt.HasLen, 0)
}
