package capmatrix_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/capmatrix"
)

// TestProvenanceOf_HappyPath reads back the tier and the provenance the status
// writer put on the page.
func TestProvenanceOf_HappyPath(t *testing.T) {
	c := qt.New(t)
	provenance := capmatrix.Provenance{
		Measured: "2026-12-08T17:30:56Z", Commit: "69e7af81fa40b267fa48b8baa687e693dd331ce5",
		RunID: "48119192443", RunURL: "https://github.com/stokaro/ptah/actions/runs/48119192443",
	}
	var page bytes.Buffer
	capmatrix.WriteStatus(&page, capmatrix.Aggregate{Tier: 2, Matrix: twoCellMatrix(), Results: []capmatrix.CellResult{passing("postgres-17")}}, provenance)

	tier, got, err := capmatrix.ProvenanceOf(page.String())

	c.Assert(err, qt.IsNil)
	c.Assert(tier, qt.Equals, 2)
	c.Assert(got, qt.Equals, provenance)
}

// TestProvenanceOf_FailurePath refuses a page that lacks a part of the
// provenance, naming the first one missing.
func TestProvenanceOf_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		page string
		want string
	}{
		{name: "no tier", page: "- Measured: m\n- Commit: `c`\n- Run: [1](u)\n", want: "the status file states no tier"},
		{
			name: "no measurement time", page: "What the tier 2 capability matrix measured, one row\n- Commit: `c`\n- Run: [1](u)\n",
			want: "the status file states no measured",
		},
		{
			name: "no commit", page: "What the tier 2 capability matrix measured, one row\n- Measured: m\n- Run: [1](u)\n",
			want: "the status file states no commit",
		},
		{
			name: "a run without its address", page: "What the tier 2 capability matrix measured, one row\n- Measured: m\n- Commit: `c`\n- Run: 1\n",
			want: "the status file states no run",
		},
		{
			name: "a run id that is no number", page: "What the tier 2 capability matrix measured, one row\n- Measured: m\n- Commit: `c`\n- Run: [--repo x](u)\n",
			want: `the status file states run "--repo x", which is no Actions run id`,
		},
		{
			name: "an empty run id", page: "What the tier 2 capability matrix measured, one row\n- Measured: m\n- Commit: `c`\n- Run: [](u)\n",
			want: `the status file states run "", which is no Actions run id`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			tier, got, err := capmatrix.ProvenanceOf(test.page)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(tier, qt.Equals, 0)
			c.Assert(got, qt.Equals, capmatrix.Provenance{})
		})
	}
}
