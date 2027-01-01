package schemacensus

// White-box testing required: the plan surface the census measures is
// planOne, an unexported function that composes the shipping compare, plan
// and render entry points; measuring it through the exported MeasurePlan would
// take the whole ablation matrix twice to observe one render twice, and would
// still leave the flip to chance. The property under test is the one Measure
// and MeasurePlan rely on and cannot check themselves: one schema on one cell
// renders the same bytes every time. The grouping of release lines is the
// other internal state here: an exported measurement shows only the answers
// after a group shared them.

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/capabilityprobe"
)

// TestSurfaces_RenderTheSameBytesTwice pins the property the census stands
// on. Measure compares a fixture's render with and without a field and calls
// any difference a field the surface reads, so a render that moves on its own
// reads as a field one surface loses, and the field it lands on is whichever
// ablation ran next to the reordering. Measured on the fixture that flaked
// (stokaro/ptah#2968): the PostgreSQL-family renderer walked the table
// options in map order, and `table-mysql` rendered its AUTO_INCREMENT,
// CHARSET and COLLATE options in a different order on every other run, on
// every PostgreSQL, CockroachDB and YugabyteDB cell, through both surfaces.
//
// Every line is asked on its own here. The lines that a measurement groups are
// extra samples for a render that depends on map order.
func TestSurfaces_RenderTheSameBytesTwice(t *testing.T) {
	// A selected runtime serves a whole schema session. Rebuilding its codec
	// registry for every cell measures registration thousands of times and
	// exhausts the package timeout before the failure-boundary tests run.
	runtime := must.Must(builtin.New())
	surfaces := []struct {
		name    string
		surface surface
	}{
		{name: "render", surface: renderSurface(t.Context(), runtime)},
		{name: "plan", surface: planSurface(t.Context(), runtime)},
	}

	lines := linesAlone()
	for _, surface := range surfaces {
		for _, fixture := range Fixtures() {
			t.Run(surface.name+" "+fixture.Name, func(t *testing.T) {
				t.Parallel()
				c := qt.New(t)
				first, err := everyCell(surface.surface, fixture.Schema, lines)
				c.Assert(err, qt.IsNil)
				second, err := everyCell(surface.surface, fixture.Schema, lines)
				c.Assert(err, qt.IsNil)
				c.Assert(second, qt.DeepEquals, first)
			})
		}
	}
}

// TestEveryCell_GroupedLinesAnswerAsEachLineDoes holds the rule that puts
// release lines into one group. A surface that starts to read more of a line
// than the rule compares gives one line of a group another answer.
func TestEveryCell_GroupedLinesAnswerAsEachLineDoes(t *testing.T) {
	c := qt.New(t)
	groups := groupCells(capabilityprobe.Cells)
	c.Assert(len(groups) < len(capabilityprobe.Cells), qt.IsTrue)

	runtime := must.Must(builtin.New())
	tests := []struct {
		name    string
		surface surface
	}{
		{name: "render", surface: renderSurface(t.Context(), runtime)},
		{name: "plan", surface: planSurface(t.Context(), runtime)},
	}
	// PostgreSQL names a NOT NULL constraint from release 18 on, so the lines of
	// one dialect render and plan this fixture in different ways.
	at := slices.IndexFunc(Fixtures(), func(fixture Fixture) bool { return fixture.Name == "column-notnull-name" })
	c.Assert(at >= 0, qt.IsTrue)
	fixture := Fixtures()[at]
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			alone, err := everyCell(tt.surface, fixture.Schema, linesAlone())
			c.Assert(err, qt.IsNil)
			c.Assert(alone, qt.HasLen, len(capabilityprobe.Cells))
			grouped, err := everyCell(tt.surface, fixture.Schema, groups)
			c.Assert(err, qt.IsNil)
			c.Assert(grouped, qt.DeepEquals, alone)
		})
	}
}

// linesAlone gives every declared release line a group of its own.
func linesAlone() []cellGroup {
	groups := make([]cellGroup, 0, len(capabilityprobe.Cells))
	for _, cell := range capabilityprobe.Cells {
		groups = append(groups, cellGroup{cell})
	}
	return groups
}
