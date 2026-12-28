package embedpg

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
	keys, err := nearestKeys(2, func(limit int) ([]string, error) {
		if limit == 2 {
			return []string{"a", "a"}, nil
		}
		return nil, failed
	})
	c.Assert(err, qt.ErrorIs, failed)
	c.Assert(keys, qt.IsNil)
}
