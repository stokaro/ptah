package main

// White-box testing required: the command reads a public page, and the comparison
// under test is the part of it that needs no network.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascodes"
)

func entries(codes ...string) []atlascodes.ReferenceEntry {
	rows := make([]atlascodes.ReferenceEntry, 0, len(codes))
	for _, code := range codes {
		rows = append(rows, atlascodes.ReferenceEntry{Code: code, Meaning: "reviewed " + code})
	}
	return rows
}

func TestDiffCodeSets(t *testing.T) {
	for _, tt := range []struct {
		name                string
		reference, upstream []atlascodes.ReferenceEntry
		added, removed      []string
		match               bool
		merged              []string
	}{
		{"equal", entries("DS101", "DS102"), entries("DS102", "DS101"), nil, nil, true, []string{"DS101", "DS102"}},
		{"only removed", entries("BC101", "DS101"), entries("DS101"), nil, []string{"BC101"}, false, []string{"DS101"}},
		{"only added", entries("DS101"), entries("DS101", "AR101"), []string{"AR101"}, nil, false, []string{"AR101", "DS101"}},
		{"both", entries("BC101", "DS101"), entries("AR101", "DS101"), []string{"AR101"}, []string{"BC101"}, false, []string{"AR101", "DS101"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			sets := diffCodeSets(tt.reference, tt.upstream)

			c.Assert(sets.added, qt.DeepEquals, tt.added)
			c.Assert(sets.removed, qt.DeepEquals, tt.removed)
			c.Assert(sets.match(), qt.Equals, tt.match)
			var merged []string
			for _, entry := range mergeReference(sets.reference, sets.upstream, sets.added) {
				merged = append(merged, entry.Code)
			}
			c.Assert(merged, qt.DeepEquals, tt.merged)
		})
	}
}

// refresh rewrites the committed file for a page that only lost checks.
func TestRefreshFrom_RemovesACodeThePageLost(t *testing.T) {
	c := qt.New(t)
	reference := atlascodes.Reference()
	upstream := reference[1:]
	var written []atlascodes.ReferenceEntry

	err := refreshFrom(diffCodeSets(reference, upstream), func(rows []atlascodes.ReferenceEntry) error {
		written = rows
		return nil
	})

	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.DeepEquals, upstream)
}

func TestRefreshFrom_WritesNothingWhenTheSetsMatch(t *testing.T) {
	c := qt.New(t)
	reference := atlascodes.Reference()
	calls := 0

	err := refreshFrom(diffCodeSets(reference, reference), func([]atlascodes.ReferenceEntry) error {
		calls++
		return nil
	})

	c.Assert(err, qt.IsNil)
	c.Assert(calls, qt.Equals, 0)
}
