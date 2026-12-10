package eolcheck

import (
	"bytes"
	"slices"

	"ptah.run/internal/capabilityprobe"
	"ptah.run/internal/capmatrix"
)

// StatusPage is the path of the capability status page, relative to the
// repository root.
const StatusPage = "docs/site/src/content/docs/databases/capability-status.md"

// Restatus rewrites the capability status page for the matrix a demotion
// leaves, from the per-cell results of the run the page already reports. It
// returns the page and the ids of the results it left out, sorted.
//
// A demoted cell stops being runnable, so the matrix loses a row and the page,
// which must hold one row per runnable cell, is stale until it is rewritten.
// A new matrix run would measure every line again; the run the page reports
// already measured each line the matrix still runs, so its results answer for
// them. A result of a cell the matrix no longer runs is left out, and the
// cell is listed with the lines the tier cannot run. The page keeps the run's
// tier and provenance: it reports that run, minus what the matrix dropped.
//
// A runnable cell the results do not answer is reported missing, as the run
// reported it. It refuses a page whose tier or provenance it cannot read.
func Restatus(page []byte, results []capmatrix.CellResult, matrix capabilityprobe.Matrix) ([]byte, []string, error) {
	tier, provenance, err := capmatrix.ProvenanceOf(string(page))
	if err != nil {
		return nil, nil, err
	}
	runnable := make(map[string]bool, len(matrix.Cells))
	for _, cell := range matrix.Cells {
		runnable[cell.ID] = true
	}
	kept := make([]capmatrix.CellResult, 0, len(results))
	var dropped []string
	for _, result := range results {
		if !runnable[result.Cell] {
			dropped = append(dropped, result.Cell)
			continue
		}
		kept = append(kept, result)
	}
	var rendered bytes.Buffer
	capmatrix.WriteStatus(&rendered, capmatrix.Aggregate{Tier: tier, Matrix: matrix, Results: kept}, provenance)
	slices.Sort(dropped)
	return rendered.Bytes(), dropped, nil
}
