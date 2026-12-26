package lint_test

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// blocksDirectory is a directory of one migration with count DO blocks of two
// statements each.
func blocksDirectory(count int) fstest.MapFS {
	var up strings.Builder
	for i := range count {
		fmt.Fprintf(&up, "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 't%d') THEN CREATE TYPE t%d AS ENUM ('a'); "+
			"DROP VIEW IF EXISTS v%d; END IF; END $$;\n", i, i, i)
	}
	return fstest.MapFS{
		"0000000001_blocks.up.sql":   {Data: []byte(up.String())},
		"0000000001_blocks.down.sql": {Data: []byte("SELECT 1;\n")},
	}
}

// TestAnalyzeFS_RunsAFileRuleOncePerFile counts how often a rule about a file
// is asked, over a file with one DO block and with many: a rule reads the whole
// file, so asking it for each block costs the square of their number.
func TestAnalyzeFS_RunsAFileRuleOncePerFile(t *testing.T) {
	for _, count := range []int{1, 2, 50} {
		t.Run(fmt.Sprintf("%d blocks", count), func(t *testing.T) {
			c := qt.New(t)
			files, statements := make(map[string]int), 0

			_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), blocksDirectory(count), lint.Options{
				Dialect: "postgres",
				ExtraRules: []lint.Rule{
					{Name: "design/zz201", Title: "file", Severity: lint.SeverityInfo, CheckFile: func(file *lint.File) []lint.Finding {
						files[file.Path]++
						return nil
					}},
					{Name: "design/zz202", Title: "statement", Severity: lint.SeverityInfo, CheckStatement: func(*lint.Statement) (bool, string) {
						statements++
						return false, ""
					}},
				},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.DeepEquals, map[string]int{"0000000001_blocks.up.sql": 1, "0000000001_blocks.down.sql": 1})
			// The block itself, its CREATE TYPE and its DROP VIEW.
			c.Assert(statements, qt.Equals, 3*count)
		})
	}
}

// TestAnalyzeFS_CostGrowsWithTheBlocks compares the memory one analysis asks for
// over a file and over one four times as long. Lexing, copying or sorting the
// file for each block asks for sixteen times as much. The count of bytes does
// not depend on how busy the machine is, as a time does.
func TestAnalyzeFS_CostGrowsWithTheBlocks(t *testing.T) {
	c := qt.New(t)
	asked := func(count int) uint64 {
		var before, after runtime.MemStats
		fsys := blocksDirectory(count)
		runtime.ReadMemStats(&before)
		_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{Dialect: "postgres"})
		runtime.ReadMemStats(&after)
		c.Assert(err, qt.IsNil)
		return after.TotalAlloc - before.TotalAlloc
	}
	// The first analysis also fills the tables read once per process.
	asked(1)

	short, long := asked(150), asked(600)

	c.Assert(long < 6*short, qt.IsTrue, qt.Commentf("%d bytes for 150 blocks, %d for 600", short, long))
}
