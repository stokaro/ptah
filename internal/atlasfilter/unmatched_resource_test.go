package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

// cleanupResources are the tables t and w of the database app, as a cleanup
// plan offers them.
var cleanupResources = []atlasfilter.Resource{
	{Types: []string{"table"}, Schema: "app", Name: "t"},
	{Types: []string{"table"}, Schema: "app", Name: "w"},
}

// TestUnmatchedResourceExcludes_HappyPath returns the selectors that name no
// resource, which a cleanup refuses: they keep nothing, so a misspelled one
// would drop what it was written to keep (stokaro/ptah#6857).
func TestUnmatchedResourceExcludes_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		exclude []string
		folding catalog.NameFolding
		want    []string
	}{
		{name: "a table", exclude: []string{"t"}},
		{name: "the database", exclude: []string{"app"}},
		{name: "a whole kind", exclude: []string{"*[type=trigger]"}},
		{name: "a whole kind of an owner", exclude: []string{"*[type=policy]"}},
		{name: "a whole kind of an owner in every schema", exclude: []string{"*.*[type=policy]"}},
		{name: "every part of a table", exclude: []string{"*[type=index]", "*[type=constraint]", "*[type=check]", "*[type=fk]", "*[type=column]"}},
		{name: "one index", exclude: []string{"t.i[type=index]"}, want: []string{"t.i[type=index]"}},
		{name: "one policy", exclude: []string{"t.p[type=policy]"}, want: []string{"t.p[type=policy]"}},
		{name: "a misspelled table", exclude: []string{"tt"}, want: []string{"tt"}},
		{name: "one of two", exclude: []string{"t", "tt,w"}, want: []string{"tt"}},
		{name: "a column, which leaves with its table", exclude: []string{"t.c"}, want: []string{"t.c"}},
		{name: "another letter case on a server that folds names", exclude: []string{"T"}, folding: catalog.NameFoldingFolds},
		{name: "another letter case on a server that keeps names apart", exclude: []string{"T"}, folding: catalog.NameFoldingExact, want: []string{"T"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: test.exclude, DefaultSchema: "app", NameFolding: test.folding}

			got, err := atlasfilter.UnmatchedResourceExcludes(cleanupResources, scope)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestUnmatchedResourceExcludes_FailurePath(t *testing.T) {
	t.Run("no selections", func(t *testing.T) {
		c := qt.New(t)

		got, err := atlasfilter.UnmatchedResourceExcludes(cleanupResources, atlasfilter.Scope{Exclude: []string{"t"}})

		c.Assert(err, qt.ErrorIs, selectext.ErrUnselected)
		c.Assert(got, qt.IsNil)
	})
	t.Run("a malformed selector", func(t *testing.T) {
		c := qt.New(t)

		got, err := atlasfilter.UnmatchedResourceExcludes(cleanupResources, atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{"t[ab"}})

		c.Assert(err, qt.ErrorMatches, `invalid Atlas exclude glob "t\[ab": syntax error in pattern`)
		c.Assert(got, qt.IsNil)
	})
}
