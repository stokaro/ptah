package migratorext_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratorext"
)

// checkOnT is a CHECK ck read on the table object 16384, public.t, before a
// body ran.
var checkOnT = migratorext.AddedBackState{
	Ref:        migratorext.AddedBackRef{Schema: "public", Table: "t", Name: "ck"},
	Table:      "16384",
	Definition: "c 0 CHECK ((n > 0))",
}

// TestJudgeAddedBack_HappyPath pins the reads after a body that keep a
// constraint: the same name and definition on the same table object, under
// a new name too where the server chose the old one.
func TestJudgeAddedBack_HappyPath(t *testing.T) {
	serverNamed := checkOnT
	serverNamed.Ref.GeneratedName = true
	tests := []struct {
		name       string
		state      migratorext.AddedBackState
		candidates []migratorext.AddedBackCandidate
	}{
		{
			name:  "the same constraint",
			state: checkOnT,
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16384", Definition: "c 0 CHECK ((n > 0))", Name: "ck", Qualified: "public.t"},
			},
		},
		{
			name:  "a new name the server chose",
			state: serverNamed,
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16384", Definition: "c 0 CHECK ((n > 0))", Name: "ck_2", Qualified: "public.t"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := migratorext.JudgeAddedBack(test.state, "public.t", test.candidates)

			c.Assert(got, qt.DeepEquals, migratorext.AddedBackOutcome{Kept: true, Origin: "public.t"})
		})
	}
}

// TestJudgeAddedBack_FailurePath pins the reads after a body that lose a
// constraint, and what each says of where it went: the name on another
// table object, including one that took the old table's name while the old
// one was renamed; another definition on the same table object; a new name
// where the old one was the user's; and nothing at all.
func TestJudgeAddedBack_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		origin     string
		candidates []migratorext.AddedBackCandidate
		want       migratorext.AddedBackOutcome
	}{
		{
			name:   "another schema",
			origin: "public.t",
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16390", Definition: "c 0 CHECK ((n > 0))", Name: "ck", Qualified: "s1.t"},
			},
			want: migratorext.AddedBackOutcome{Origin: "public.t", Landed: []string{"s1.t"}},
		},
		{
			name:   "a table that took the name",
			origin: "public.t_old",
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16390", Definition: "c 0 CHECK ((n > 0))", Name: "ck", Qualified: "public.t"},
			},
			want: migratorext.AddedBackOutcome{Origin: "public.t_old", Landed: []string{"public.t"}},
		},
		{
			name:   "another definition",
			origin: "public.t",
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16384", Definition: "c 0 CHECK ((n > 1))", Name: "ck", Qualified: "public.t"},
			},
			want: migratorext.AddedBackOutcome{Origin: "public.t", Changed: true},
		},
		{
			name:   "a new name for a name the user gave",
			origin: "public.t",
			candidates: []migratorext.AddedBackCandidate{
				{Table: "16384", Definition: "c 0 CHECK ((n > 0))", Name: "ck_2", Qualified: "public.t"},
			},
			want: migratorext.AddedBackOutcome{Origin: "public.t"},
		},
		{
			name:   "nothing",
			origin: "",
			want:   migratorext.AddedBackOutcome{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := migratorext.JudgeAddedBack(checkOnT, test.origin, test.candidates)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
