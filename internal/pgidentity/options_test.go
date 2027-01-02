package pgidentity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgidentity"
)

func TestIdentityStartAtOne(t *testing.T) {
	tests := []struct {
		name, held, desired string
		want                []string
	}{
		{name: "ascending repeat", held: "START WITH 1 MINVALUE 0", desired: "MINVALUE 0 START WITH 1"},
		{name: "ascending implicit start", held: "START WITH 1 MINVALUE 0", desired: "MINVALUE 0", want: []string{"SET START WITH 0"}},
		{name: "descending repeat", held: "START WITH 1 INCREMENT BY -1 MAXVALUE 5", desired: "MAXVALUE 5 INCREMENT BY -1 START WITH 1"},
		{name: "descending implicit start", held: "START WITH 1 INCREMENT BY -1 MAXVALUE 5", desired: "INCREMENT BY -1 MAXVALUE 5", want: []string{"SET START WITH 5"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held, err := pgidentity.Parse("integer", test.held, "", "")
			c.Assert(err, qt.IsNil)
			desired, err := pgidentity.Parse("integer", test.desired, "", "")
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Changes(held), qt.DeepEquals, test.want)
		})
	}
}

// CockroachDB reports the scope of a cache that is not the default one, and a
// declaration names none. The cache keeps the scope the sequence has.
func TestCacheKeepsTheScopeTheSequenceHas(t *testing.T) {
	tests := []struct {
		name, held, desired string
		want                []string
	}{
		{name: "the same size per session", held: "PER SESSION CACHE 20", desired: "CACHE 20"},
		{name: "another size per session", held: "PER SESSION CACHE 20", desired: "CACHE 30", want: []string{"SET PER SESSION CACHE 30"}},
		{name: "a size left out per node", held: "PER NODE CACHE 20", desired: "", want: []string{"SET PER NODE CACHE 1"}},
		{name: "a declared scope", held: "CACHE 20", desired: "PER SESSION CACHE 20", want: []string{"SET PER SESSION CACHE 20"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held, err := pgidentity.Parse("bigint", test.held, "", "")
			c.Assert(err, qt.IsNil)
			desired, err := pgidentity.Parse("bigint", test.desired, "", "")
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Over(held).Changes(held), qt.DeepEquals, test.want)
		})
	}
}

func TestCachingAtLeast_RaisesASmallerCache(t *testing.T) {
	c := qt.New(t)
	small, err := pgidentity.Parse("bigint", "CACHE 20", "", "")
	c.Assert(err, qt.IsNil)
	none, err := pgidentity.Parse("bigint", "", "", "")
	c.Assert(err, qt.IsNil)
	large, err := pgidentity.Parse("bigint", "CACHE 200", "", "")
	c.Assert(err, qt.IsNil)

	c.Assert(small.CachingAtLeast(100), qt.Equals, none.CachingAtLeast(100))
	c.Assert(large.CachingAtLeast(100), qt.Equals, large)
	c.Assert(small.CachingAtLeast(0), qt.Equals, small)
}
