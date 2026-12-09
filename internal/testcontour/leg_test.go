package testcontour_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/testcontour"
	"ptah.run/internal/testcontour/shard"
)

func TestRunEngineLeg_HappyPath(t *testing.T) {
	c := qt.New(t)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/leg",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Engines: []string{"OracleDev", "Oracle", "OracleAdmin"},
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	c.Assert(err, qt.IsNil)
	// Each test reaches a leg engine by a different route; a route the walk
	// stops following leaves its test off the leg.
	for _, name := range []string{
		"TestLegDirect",
		"TestLegThroughHelper",
		"TestLegThroughMethod",
		"TestLegThroughVariable",
		"TestLegRenamedImport",
	} {
		c.Assert(stdout.String(), qt.Contains, "--- PASS: "+name)
	}
	// Each of these fails when it runs, so the run's error already refuses
	// them; the output says which one was not left alone.
	for _, name := range []string{"TestOffLegMixed", "TestOffLegNoEngine"} {
		c.Assert(stdout.String(), qt.Not(qt.Contains), name)
	}
	c.Assert(stderr.String(), qt.Contains,
		"testcontour: engine leg Oracle,OracleAdmin,OracleDev selects 5 of 7 tests in ptah.run/internal/testcontour/testdata/leg\n")
	c.Assert(stderr.String(), qt.Contains,
		"testcontour: engine leg Oracle,OracleAdmin,OracleDev runs 5 of 7 tests in 1 go test invocations\n")
}

func TestRunEngineLeg_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		pkg     string
		engines []string
		shard   int
		shards  int

		timingsFile string
		manifest    io.Writer
		wantErr     string
	}{
		{
			name:    "a selected test that skips fails the leg",
			pkg:     "./testdata/legskip",
			engines: []string{"Oracle"},
			wantErr: `test contour ./testdata/legskip engine leg Oracle skipped ptah\.run/internal/testcontour/testdata/legskip:TestLegSkips`,
		},
		{
			name:    "an engine internal/dbtarget does not declare",
			pkg:     "./testdata/leg",
			engines: []string{"Oracle", "Oracel"},
			wantErr: `engine leg names engines ptah\.run/internal/dbtarget does not declare: Oracel`,
		},
		{
			name:    "a shard beyond the count",
			pkg:     "./testdata/leg",
			engines: []string{"Oracle"},
			shard:   3,
			shards:  2,
			wantErr: `shard 3 of 2 does not name a part of the contour`,
		},
		{
			name:    "a shard without a count",
			pkg:     "./testdata/leg",
			engines: []string{"Oracle"},
			shard:   1,
			wantErr: `shard 1 of 0 does not name a part of the contour`,
		},
		{
			name:        "timings without shards",
			pkg:         "./testdata/leg",
			engines:     []string{"Oracle"},
			timingsFile: "timings.json",
			wantErr:     `contour timings balance a sharded run, and a run of the whole contour reads none`,
		},
		{
			name:     "a manifest without shards",
			pkg:      "./testdata/leg",
			engines:  []string{"Oracle"},
			manifest: new(bytes.Buffer),
			wantErr:  `a shard manifest is written only by a sharded run`,
		},
		{
			name:    "more shards than selected units",
			pkg:     "./testdata/legsharded/...",
			engines: []string{"Oracle", "OracleDev", "OracleAdmin"},
			shard:   1,
			shards:  5,
			wantErr: `partition engine leg Oracle,OracleAdmin,OracleDev of \./testdata/legsharded/\.\.\.: 5 shards exceed the 4 units the contour can be split into`,
		},
		{
			name:    "a leg that selects nothing",
			pkg:     "./testdata/pass",
			engines: []string{"Oracle"},
			wantErr: `engine leg Oracle selects no test of \./testdata/pass: no declared test asks ptah\.run/internal/dbtarget for these engines alone`,
		},
		{
			// TestMain runs around every test of its package, so what it asks
			// for every test asks for.
			name:    "a TestMain that asks for an engine the leg does not start",
			pkg:     "./testdata/legmain",
			engines: []string{"Oracle"},
			wantErr: `engine leg Oracle selects no test of \./testdata/legmain: no declared test asks ptah\.run/internal/dbtarget for these engines alone`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := testcontour.Run(context.Background(), testcontour.Config{
				Package: test.pkg,
				Tags:    []string{"testcontour_fixture"},
				Timeout: time.Minute,
				Engines: test.engines,
				Shard:   test.shard,
				Shards:  test.shards,

				TimingsFile: test.timingsFile,
				Manifest:    test.manifest,
			})
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// runLegShard runs one shard of the Oracle leg over testdata/legsharded and
// returns what it reported and what it ran.
func runLegShard(c *qt.C, index int) (report shard.Report, stdoutText, stderrText string) {
	c.Helper()
	var manifest, events, stdout, stderr bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package:  "./testdata/legsharded/...",
		Tags:     []string{"testcontour_fixture"},
		Timeout:  time.Minute,
		Engines:  []string{"Oracle", "OracleDev", "OracleAdmin"},
		Shard:    index,
		Shards:   2,
		Report:   &events,
		Manifest: &manifest,
		Stdout:   &stdout,
		Stderr:   &stderr,
	})
	c.Assert(err, qt.IsNil)
	decoded, err := shard.ReadManifest(&manifest)
	c.Assert(err, qt.IsNil)
	return shard.Report{Manifest: decoded, Events: &events}, stdout.String(), stderr.String()
}

// TestRunEngineLeg_HappyPathShardsRunTheSelectionOnce splits the leg in two.
// The partial package is light, so the plan assigns it whole; the leg selects
// one of its two tests, and the unselected one fails when it runs.
func TestRunEngineLeg_HappyPathShardsRunTheSelectionOnce(t *testing.T) {
	c := qt.New(t)
	first, firstOut, firstLog := runLegShard(c, 1)
	second, secondOut, secondLog := runLegShard(c, 2)

	combined := firstOut + secondOut
	for _, name := range []string{"TestHeavyOne", "TestHeavyTwo", "TestHeavyThree", "TestPartialSelected"} {
		c.Assert(combined, qt.Contains, "--- PASS: "+name)
		c.Assert(strings.Count(combined, "--- PASS: "+name+" "), qt.Equals, 1)
	}
	c.Assert(combined, qt.Not(qt.Contains), "TestPartialUnselected")

	c.Assert(first.Manifest.Partition.Digest, qt.Not(qt.Equals), "")
	c.Assert(first.Manifest.Partition.Digest, qt.Equals, second.Manifest.Partition.Digest)
	c.Assert(first.Manifest.Partition.Digest, qt.Equals, first.Manifest.Partition.ComputeDigest())
	c.Assert(first.Manifest.Partition.Tests, qt.HasLen, 4)
	for _, part := range first.Manifest.Partition.Parts {
		for _, unit := range part.Units {
			c.Assert(unit.Whole, qt.IsFalse)
		}
	}
	c.Assert(firstLog, qt.Contains, "testcontour: engine leg Oracle,OracleAdmin,OracleDev shard 1 of 2 runs 2 of 4 selected tests")
	c.Assert(secondLog, qt.Contains, "testcontour: engine leg Oracle,OracleAdmin,OracleDev shard 2 of 2 runs 2 of 4 selected tests")

	result, err := shard.Verify([]shard.Report{first, second}, 4)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Passed, qt.Equals, 4)
}
