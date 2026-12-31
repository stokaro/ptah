package atlasfilter_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/atlasfilter"
)

// droppedRelations are the relations a cleanup drops: the table t and the view
// v of the schema public.
var droppedRelations = []atlasfilter.Resource{
	{Types: []string{"table"}, Schema: "public", Name: "t"},
	{Types: []string{"view"}, Schema: "public", Name: "v"},
}

// liveChildren holds a policy, a trigger and a key on t, a trigger on v, and a
// policy on w, which the cleanup keeps.
func liveChildren() *catalog.Database {
	return &catalog.Database{
		RLSPolicies: []catalog.RLSPolicy{{Name: "keep", Table: "public.w"}, {Name: "p", Table: "public.t"}},
		Triggers:    []catalog.Trigger{{Name: "trg", Schema: "public", Table: "v"}},
		Constraints: []catalog.Constraint{{Name: "t_pkey", Type: "PRIMARY KEY", Schema: "public", TableName: "t"}},
		Indexes:     []catalog.Index{{Name: "i", TableName: "t"}},
	}
}

func TestRefuseDroppedChildren_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		exclude []string
		want    string
	}{
		{
			name: "a policy", exclude: []string{"*[type=policy]"},
			want: `the --exclude selection leaves out "\*\[type=policy\]", and policy "p" would go with "public\.t", which the run drops`,
		},
		{
			name: "a trigger of a view", exclude: []string{"*[type=trigger]"},
			want: `the --exclude selection leaves out "\*\[type=trigger\]", and trigger "trg" would go with "public\.v", which the run drops`,
		},
		{
			name: "a key", exclude: []string{"*[type=constraint]"},
			want: `the --exclude selection leaves out "\*\[type=constraint\]", and constraint "t_pkey" would go with "public\.t", which the run drops`,
		},
		{
			name: "two kinds in two selectors", exclude: []string{"*[type=trigger]", "*[type=policy]"},
			want: `.*trigger "trg" would go with .*; .*policy "p" would go with .*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: test.exclude, DefaultSchema: "public"}

			err := atlasfilter.RefuseDroppedChildren(scope, droppedRelations,
				func() (*catalog.Database, error) { return liveChildren(), nil })

			c.Assert(err, qt.ErrorMatches, test.want)
			var refusal *atlasfilter.DroppedChildError
			c.Assert(err, qt.ErrorAs, &refusal)
		})
	}
}

// The plan and the read can spell one table differently: a server that folds
// names reads T and t as one, and a side can name no schema.
func TestRefuseDroppedChildren_NamesOneTableInTwoSpellings(t *testing.T) {
	for _, test := range []struct {
		name     string
		relation atlasfilter.Resource
		folding  catalog.NameFolding
	}{
		{name: "folded names", relation: atlasfilter.Resource{Schema: "PUBLIC", Name: "V"}, folding: catalog.NameFoldingFolds},
		{name: "no schema", relation: atlasfilter.Resource{Name: "v"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{
				Selections: ownerSelections(), Exclude: []string{"*[type=trigger]"}, DefaultSchema: "public", NameFolding: test.folding,
			}

			err := atlasfilter.RefuseDroppedChildren(scope, []atlasfilter.Resource{test.relation},
				func() (*catalog.Database, error) { return liveChildren(), nil })

			c.Assert(err, qt.ErrorMatches, `.*trigger "trg" would go with "public\.v".*`)
		})
	}
}

// A selector that leaves out no kind a relation holds, and one a project
// setting stands for, needs no read of the database.
func TestRefuseDroppedChildren_ReadsNothing(t *testing.T) {
	implied := atlasfilter.ExcludeSources{}
	implied.Imply("*[type=policy]")
	for _, test := range []struct {
		name  string
		scope atlasfilter.Scope
	}{
		{name: "one table", scope: atlasfilter.Scope{Exclude: []string{"w"}}},
		{name: "every view", scope: atlasfilter.Scope{Exclude: []string{"*[type=view]"}}},
		{name: "one policy", scope: atlasfilter.Scope{Exclude: []string{"t.p[type=policy]"}}},
		{name: "a project setting", scope: atlasfilter.Scope{Exclude: []string{"*[type=policy]"}, ExcludeSources: implied}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.scope.Selections, test.scope.DefaultSchema = ownerSelections(), "public"

			err := atlasfilter.RefuseDroppedChildren(test.scope, droppedRelations,
				func() (*catalog.Database, error) { return nil, errors.New("the database was read") })

			c.Assert(err, qt.IsNil)
		})
	}
}

// The policy on w stays with w, and a database without policies holds nothing
// the selector could lose.
func TestRefuseDroppedChildren_NothingIsLost(t *testing.T) {
	for _, test := range []struct {
		name string
		live *catalog.Database
	}{
		{name: "no policy", live: &catalog.Database{Triggers: liveChildren().Triggers}},
		{name: "a policy of a kept table", live: &catalog.Database{RLSPolicies: liveChildren().RLSPolicies[:1]}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{"*[type=policy]"}, DefaultSchema: "public"}

			err := atlasfilter.RefuseDroppedChildren(scope, droppedRelations,
				func() (*catalog.Database, error) { return test.live, nil })

			c.Assert(err, qt.IsNil)
		})
	}
}
