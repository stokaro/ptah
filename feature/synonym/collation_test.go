package synonym_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/feature/synonym"
)

// caseSensitive are SQL Server's identifier rules under a case-sensitive
// collation, as a connection resolves them: [B] and [b] are two names, each
// its own class.
func caseSensitive() identifier.Semantics {
	return identifier.ForSQLServerCatalog("Latin1_General_CS_AS").WithResolvedNames([]identifier.ResolvedName{
		{Name: " b", Key: " b"}, {Name: "B", Key: "B"}, {Name: "b", Key: "b"}, {Name: "dbo", Key: "dbo"},
		{Name: "orders", Key: "orders"}, {Name: "s", Key: "s"},
	})
}

// caseInsensitive are SQL Server's identifier rules under a case-insensitive
// collation, as a connection resolves them: [B] and [b] are one name, keyed
// by the smaller of the two.
func caseInsensitive() identifier.Semantics {
	return identifier.ForSQLServerCatalog("Latin1_General_CI_AS").WithResolvedNames([]identifier.ResolvedName{
		{Name: " b", Key: " b"}, {Name: "B", Key: "B"}, {Name: "S", Key: "S"}, {Name: "b", Key: "B"},
		{Name: "dbo", Key: "dbo"}, {Name: "s", Key: "S"},
	})
}

// TestSynonym_RefWithKeysUnderTheCollation keys a synonym as the connection
// compares its names: [B] and [b] are one schema under a case-insensitive
// collation and two under a case-sensitive one (stokaro/ptah#6633). SQL
// Server ignores a trailing space under every collation and keeps a leading
// one and a tab, and Oracle keeps its own rule, which folds a name written
// without quotes.
func TestSynonym_RefWithKeysUnderTheCollation(t *testing.T) {
	tests := []struct {
		name      string
		semantics identifier.Semantics
		a, b      synonym.Synonym
		same      bool
	}{
		{name: "letter case under a case-insensitive collation", semantics: caseInsensitive(),
			a: synonym.Synonym{Schema: "B", Name: "S"}, b: synonym.Synonym{Schema: "b", Name: "s"}, same: true},
		{name: "letter case under a case-sensitive collation", semantics: caseSensitive(),
			a: synonym.Synonym{Schema: "B", Name: "s"}, b: synonym.Synonym{Schema: "b", Name: "s"}, same: false},
		{name: "a trailing space", semantics: caseSensitive(),
			a: synonym.Synonym{Schema: "b ", Name: "s "}, b: synonym.Synonym{Schema: "b", Name: "s"}, same: true},
		{name: "a leading space", semantics: caseInsensitive(),
			a: synonym.Synonym{Schema: " b", Name: "s"}, b: synonym.Synonym{Schema: "b", Name: "s"}, same: false},
		{name: "a trailing tab", semantics: caseInsensitive(),
			a: synonym.Synonym{Schema: "b\t", Name: "s"}, b: synonym.Synonym{Schema: "b", Name: "s"}, same: false},
		{name: "the default schema left out", semantics: caseSensitive(),
			a: synonym.Synonym{Name: "s"}, b: synonym.Synonym{Schema: "dbo", Name: "s"}, same: true},
		{name: "an Oracle name written without quotes", semantics: identifier.ForDialect(platform.Oracle),
			a: synonym.Synonym{Schema: "app", Name: "orders"}, b: synonym.Synonym{Schema: "APP", Name: "ORDERS"}, same: true},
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
	return synonym.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: semantics, Kinds: []schemaext.Kind{synonym.Kind},
		Desired: desired, Current: current,
	})
}

// TestCompareService_KeysUnderTheCollation_HappyPath compares synonyms in
// [B] and [b] on a database whose collation keeps the two schemas apart. Each
// declaration pairs with the synonym of its own schema, so a database that
// agrees plans nothing and a retarget of one changes that one alone. Under a
// case-insensitive collation a declared [B].[S] is the held [b].[s].
func TestCompareService_KeysUnderTheCollation_HappyPath(t *testing.T) {
	upper := synonym.Synonym{Schema: "B", Name: "s", Target: "[dbo].[x]"}
	lower := synonym.Synonym{Schema: "b", Name: "s", Target: "[dbo].[y]"}
	held := schemaext.ObjectState{Objects: objects(qt.New(t), observed(upper), observed(lower)), Coverage: complete(schemaext.Observed)}
	tests := []struct {
		name      string
		semantics identifier.Semantics
		desired   []synonym.Synonym
		current   schemaext.ObjectState
		changes   [][2]string
		declared  int
	}{
		{name: "each schema its own synonym", semantics: caseSensitive(),
			desired: []synonym.Synonym{upper, lower}, current: held, declared: 2},
		{name: "a retarget of the synonym in one schema", semantics: caseSensitive(),
			desired: []synonym.Synonym{upper, {Schema: "b", Name: "s", Target: "dbo.z"}}, current: held,
			changes: [][2]string{{"[dbo].[y]", "dbo.z"}}, declared: 2},
		{name: "another spelling under a case-insensitive collation", semantics: caseInsensitive(),
			desired:  []synonym.Synonym{{Schema: "B", Name: "S", Target: "dbo.y"}},
			current:  schemaext.ObjectState{Objects: objects(qt.New(t), observed(lower)), Coverage: complete(schemaext.Observed)},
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
			c.Assert(changeTargets(result), qt.DeepEquals, test.changes)
			c.Assert(result.Desired.Objects.Len(), qt.Equals, test.declared)
		})
	}
}

// TestCompareService_KeysUnderTheCollation_FailurePath refuses two declared
// synonyms that a case-insensitive collation makes one, since the database
// cannot hold both and a plan would pair each with the same held synonym.
func TestCompareService_KeysUnderTheCollation_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired := schemaext.ObjectState{Objects: objects(c,
		declared(synonym.Synonym{Schema: "B", Name: "s", Target: "dbo.x"}),
		declared(synonym.Synonym{Schema: "b", Name: "s", Target: "dbo.y"})), Coverage: complete(schemaext.Desired)}

	result, err := compareUnder(c, caseInsensitive(), desired, schemaext.ObjectState{Coverage: complete(schemaext.Observed)})

	c.Assert(err, qt.ErrorIs, schemaext.ErrDuplicate)
	c.Assert(err, qt.ErrorMatches, `.*synonyms \S+ and \S+ are one synonym under the target's identifier rules`)
	c.Assert(result.Changes, qt.HasLen, 0)
}
