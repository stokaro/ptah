package eolcheck_test

import (
	"bytes"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/capabilityprobe"
	"ptah.run/internal/capmatrix"
	"ptah.run/internal/eolcheck"
)

// statusCell is a runnable matrix cell of one line.
func statusCell(id, dialect, line string) capabilityprobe.CICell {
	return capabilityprobe.CICell{ID: id, Dialect: dialect, Line: line, Runnable: true}
}

// statusPass is a passing tier 2 result for a cell.
func statusPass(cell string) capmatrix.CellResult {
	return capmatrix.CellResult{Cell: cell, Tier: 2, Probe: capmatrix.ProbeOutcome{OK: true, Rows: 25, Decided: 25, Floor: 25}}
}

// statusRun is the provenance of the matrix run the fixture page reports.
var statusRun = capmatrix.Provenance{
	Measured: "2026-12-08T17:30:56Z",
	Commit:   "69e7af81fa40b267fa48b8baa687e693dd331ce5",
	RunID:    "48119192443",
	RunURL:   "https://github.com/stokaro/ptah/actions/runs/48119192443",
}

// TestRestatus_HappyPath rewrites a page that reports a run over three lines
// for the matrix left once one of them is demoted: the demoted line's result
// is left out, the line is listed with the lines the tier cannot run, and the
// page keeps the run's tier and provenance. The result is the page the status
// writer renders for the two runnable lines and the run's results for them.
func TestRestatus_HappyPath(t *testing.T) {
	c := qt.New(t)
	postgres, yugabyte, older := statusCell("postgres-18", platform.Postgres, "18"),
		statusCell("yugabytedb-2026-1", platform.YugabyteDB, "2026.1"), statusCell("yugabytedb-2024-2", platform.YugabyteDB, "2024.2")
	results := []capmatrix.CellResult{statusPass("postgres-18"), statusPass("yugabytedb-2026-1"), statusPass("yugabytedb-2024-2")}
	var page bytes.Buffer
	capmatrix.WriteStatus(&page, capmatrix.Aggregate{
		Tier: 2, Matrix: capabilityprobe.Matrix{Declared: 3, Cells: []capabilityprobe.CICell{postgres, yugabyte, older}}, Results: results,
	}, statusRun)
	older.Runnable = false
	older.Skip = "upstream support ended on 2026-12-09 (docs.yugabyte.com/stable/releases/ybdb-releases)"
	demoted := capabilityprobe.Matrix{Declared: 3, Cells: []capabilityprobe.CICell{postgres, yugabyte}, Skipped: []capabilityprobe.CICell{older}}
	var want bytes.Buffer
	capmatrix.WriteStatus(&want, capmatrix.Aggregate{Tier: 2, Matrix: demoted, Results: results[:2]}, statusRun)

	got, dropped, err := eolcheck.Restatus(page.Bytes(), results, demoted)

	c.Assert(err, qt.IsNil)
	c.Assert(string(got), qt.Equals, want.String())
	c.Assert(dropped, qt.DeepEquals, []string{"yugabytedb-2024-2"})
	c.Assert(string(got), qt.Contains, "Runnable cells: 2. Results received: 2.")
	c.Assert(string(got), qt.Contains, "- `yugabytedb-2024-2` (yugabytedb 2024.2) — upstream support ended on 2026-12-09")
}

// TestRestatus_FailurePath refuses a page that does not say which run it
// reports, and writes nothing.
func TestRestatus_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, dropped, err := eolcheck.Restatus([]byte("# Database capability status\n"), nil, capabilityprobe.Matrix{})

	c.Assert(err, qt.ErrorMatches, `the status file states no tier`)
	c.Assert(got, qt.IsNil)
	c.Assert(dropped, qt.IsNil)
}

// endOfLifeReadOn is the day the EndOfLife rows are read on.
var endOfLifeReadOn = time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC)

// TestEndOfLife_HappyPath recognizes the reason a demotion writes, read back
// from [eolcheck.Finding.UnprobedReason] for a date and for none published,
// so the census reading it and the generator writing it cannot drift apart.
func TestEndOfLife_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		finding eolcheck.Finding
	}{
		{name: "a date", finding: eolcheck.Finding{
			Cell: capabilityprobe.Cell{Dialect: platform.ClickHouse, Line: "25.8"}, Cite: "endoflife.date/clickhouse",
			EOL: time.Date(2026, time.August, 29, 0, 0, 0, 0, time.UTC), HasDate: true,
		}},
		{name: "no date published", finding: eolcheck.Finding{
			Cell: capabilityprobe.Cell{Dialect: platform.MySQL, Line: "26.7"}, Cite: "endoflife.date/mysql",
		}},
		{name: "a calendar declared here", finding: eolcheck.Finding{
			Cell: capabilityprobe.Cell{Dialect: platform.YugabyteDB, Line: "2024.2"}, Cite: "docs.yugabyte.com/stable/releases/ybdb-releases",
			EOL: time.Date(2026, time.December, 9, 0, 0, 0, 0, time.UTC), HasDate: true,
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cell := test.finding.Cell
			cell.Unprobed = test.finding.UnprobedReason()

			c.Assert(eolcheck.EndOfLife(cell, endOfLifeReadOn), qt.IsTrue)
		})
	}
}

// TestEndOfLife_OtherReasons leaves out a reason in any other shape: one
// written for a release kind, one cited to another dialect's calendar, one
// with a date that does not parse, one for a dialect no calendar covers, none
// at all, and one whose date is not before the day it is read.
func TestEndOfLife_OtherReasons(t *testing.T) {
	tests := []struct {
		name string
		cell capabilityprobe.Cell
	}{
		{name: "a release kind", cell: capabilityprobe.Cell{
			Dialect:  platform.Oracle,
			Unprobed: "an Oracle Innovation Release, not a long-term release, with no extended support (stokaro/ptah#6600)",
		}},
		{name: "another dialect's calendar", cell: capabilityprobe.Cell{
			Dialect: platform.Postgres, Unprobed: "upstream support ended on 2026-11-12 (endoflife.date/mysql)",
		}},
		{name: "a date that does not parse", cell: capabilityprobe.Cell{
			Dialect: platform.Postgres, Unprobed: "upstream support ended on November 12 (endoflife.date/postgresql)",
		}},
		{name: "a dialect no calendar covers", cell: capabilityprobe.Cell{
			Dialect: platform.SQLite, Unprobed: "upstream support ended on 2026-11-12 (endoflife.date/sqlite)",
		}},
		{name: "no reason", cell: capabilityprobe.Cell{Dialect: platform.Postgres}},
		{name: "a date not yet reached", cell: capabilityprobe.Cell{
			Dialect: platform.Postgres, Unprobed: "upstream support ended on 2027-11-11 (endoflife.date/postgresql)",
		}},
		{name: "the day it is read", cell: capabilityprobe.Cell{
			Dialect: platform.Postgres, Unprobed: "upstream support ended on 2026-12-10 (endoflife.date/postgresql)",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(eolcheck.EndOfLife(test.cell, endOfLifeReadOn), qt.IsFalse)
		})
	}
}
