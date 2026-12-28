package embedpg

// White-box testing required: the public search returns only the final keys.
// A real index cannot control the candidate count on each request or fail
// exactly when a duplicate requires a wider search.

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestNearestKeys(t *testing.T) {
	for _, test := range []struct {
		name   string
		chunks []string
		want   []string
		limits []int
	}{
		{"distinct", []string{"a", "b", "c"}, []string{"a", "b"}, []int{2}},
		{"same document leads", []string{"a", "a", "a", "a", "b", "a", "c"}, []string{"a", "b"}, []int{2, 4, 8}},
		{"exhausted", []string{"a", "a", "a"}, []string{"a"}, []int{2, 4}},
		{"short", []string{"a"}, []string{"a"}, []int{2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var limits []int
			keys, err := nearestKeys(2, func(limit int) ([]string, error) {
				limits = append(limits, limit)
				return test.chunks[:min(limit, len(test.chunks))], nil
			})
			c.Assert(err, qt.IsNil)
			c.Assert(keys, qt.DeepEquals, test.want)
			c.Assert(limits, qt.DeepEquals, test.limits)
		})
	}
}

func TestNearestKeysWiderSearchFailure(t *testing.T) {
	c := qt.New(t)
	failed := errors.New("search canceled")
	pages := map[int]struct {
		keys []string
		err  error
	}{
		2: {keys: []string{"a", "a"}},
		4: {err: failed},
	}
	keys, err := nearestKeys(2, func(limit int) ([]string, error) {
		page := pages[limit]
		return page.keys, page.err
	})
	c.Assert(err, qt.ErrorIs, failed)
	c.Assert(keys, qt.IsNil)
}
