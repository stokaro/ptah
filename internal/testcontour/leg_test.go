package testcontour_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/testcontour"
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
		wantErr string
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
			name:    "a sharded leg",
			pkg:     "./testdata/leg",
			engines: []string{"Oracle"},
			shard:   1,
			shards:  2,
			wantErr: `an engine leg runs unsharded, and takes no shard, timings or manifest`,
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
			})
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
