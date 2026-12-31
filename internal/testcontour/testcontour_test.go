package testcontour_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/testcontour"
	"ptah.run/internal/testcontour/shard"
)

func TestRun_HappyPath(t *testing.T) {
	c := qt.New(t)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/pass",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Race:    true,
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(stdout.String(), qt.Contains, "--- PASS: TestTaggedPass")
	c.Assert(stdout.String(), qt.Contains, "--- PASS: TestTaggedSubtestPass")
	c.Assert(stdout.String(), qt.Contains, "--- PASS: TestIntegrationPackagePass")
	c.Assert(stdout.String(), qt.Not(qt.Contains), "TestOrdinaryMustNotRun")
	c.Assert(stderr.String(), qt.Equals, "")
}

func TestRun_FailurePathRejectsTopLevelSkip(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/topskip",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
	})
	c.Assert(err, qt.ErrorMatches, `test contour ./testdata/topskip skipped ptah\.run/internal/testcontour/testdata/topskip:TestTaggedTopLevelSkip`)
}

func TestRun_FailurePathRejectsSubtestSkip(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/subskip",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
	})
	c.Assert(err, qt.ErrorMatches, `test contour ./testdata/subskip skipped ptah\.run/internal/testcontour/testdata/subskip:TestTaggedSubtestSkip/skipped`)
}

func TestRun_FailurePathPreservesTestFailure(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/fail",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
	})
	c.Assert(err, qt.ErrorMatches, `test contour ./testdata/fail failed: exit status 1`)
}

func TestRun_FailurePathRejectsEmptyContour(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/empty",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
	})
	c.Assert(err, qt.ErrorMatches, `test contour ./testdata/empty ran no tests`)
}

func TestRun_FailurePathRejectsIncompletePackageInRecursiveContour(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/recursive/...",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test contour ./testdata/recursive/\.\.\. produced no complete result for ptah\.run/internal/testcontour/testdata/recursive/incomplete:TestNeverRuns`,
	)
}

func TestRun_FailurePathRejectsWhiteBoxIntegrationTest(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	writeIntegrationFixture(c, dir, "fixture", "fixture", "integration")
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/contour_test\.go under an integration tree uses white-box package fixture; package name must end in _test`,
	)
}

func TestRun_FailurePathRejectsUntaggedIntegrationTest(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	writeIntegrationFixture(c, dir, "fixture", "fixture_test", "!windows")
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/contour_test\.go under an integration tree must require //go:build integration`,
	)
}

func TestRun_FailurePathRejectsLeakingIntegrationConstraint(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	writeIntegrationFixture(c, dir, "fixture", "fixture_test", "integration || linux")
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(err, qt.ErrorMatches, `integration test file integration/fixture/contour_test\.go has a build constraint that can select it without integration`)
}

func TestRun_FailurePathRejectsIntegrationTestOutsideDedicatedPackage(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "product"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "product", "live_test.go"), []byte(`//go:build integration

package product_test

import "testing"

func TestLive(_ *testing.T) {}
`), 0o600), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(err, qt.ErrorMatches, `integration test file product/live_test\.go must live under integration/`)
}

// The fixture is named for plan9, not for windows.
//
// Go's implicit GOOS constraint excludes the file on every platform this
// repository is ever built on, which is what these rows need: they assert that
// the contour REFUSES a file it could not select. Named for windows, the file
// was selected on windows-latest, no refusal came, and the tests asserted the
// host rather than the rule.

func TestRun_FailurePathRejectsPlatformExcludedWhiteBoxIntegrationTest(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "integration", "fixture"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "integration", "fixture", "contour_plan9_test.go"), []byte(`//go:build integration

package fixture

import "testing"

func TestLive(_ *testing.T) {}
`), 0o600), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/contour_plan9_test\.go under an integration tree uses white-box package fixture; package name must end in _test`,
	)
}

func TestRun_FailurePathRejectsPlatformExcludedTestWithoutContourTag(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "integration", "fixture"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(dir, "integration", "fixture", "contour_plan9_test.go"),
		[]byte(`//go:build windows

package fixture_test

import "testing"

func TestLive(_ *testing.T) {}
`),
		0o600,
	), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/contour_plan9_test\.go under an integration tree must require //go:build integration`,
	)
}

func TestRun_FailurePathRejectsPlatformExcludedIntegrationTest(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "integration", "fixture"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(dir, "integration", "fixture", "doc.go"),
		[]byte("package fixture\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(dir, "integration", "fixture", "contour_plan9_test.go"),
		[]byte(`//go:build integration

package fixture_test

import "testing"

func TestLive(_ *testing.T) {}
`),
		0o600,
	), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`complete integration contour did not select .*[/\\]integration[/\\]fixture[/\\]contour_plan9_test\.go on this platform`,
	)
}

// TestRun_HappyPathAcceptsEveryConstraintThatRequiresIntegration is the
// acceptance control for the constraint rule. Both fixtures genuinely require
// the integration tag but neither spells it as a bare `//go:build integration`,
// so an implementation that pattern-matches the constraint text instead of
// evaluating it wrongly rejects them.
func TestRun_HappyPathAcceptsEveryConstraintThatRequiresIntegration(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	fixtureDir := filepath.Join(dir, "integration", "fixture")
	c.Assert(os.MkdirAll(fixtureDir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "doc.go"), []byte("package fixture\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "contour_test.go"), []byte(`//go:build	integration

package fixture_test

import "testing"

func TestLive(_ *testing.T) {}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "logical_test.go"), []byte(`//go:build (!windows || integration) && (windows || integration)

package fixture_test

import "testing"

func TestLogicalRequirement(_ *testing.T) {}
`), 0o600), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(err, qt.IsNil)
}

// TestRun_FailurePathRejectsNotIntegrationEscapeHatch pins the removal of the
// `//go:build !integration` allowance. The fixture is a well-formed black-box
// test file, so the white-box and leaking-constraint rules cannot fire and the
// constraint rule is the only thing left that can refuse it. The expected
// message is anchored, so a gate that still offered `or !integration` would not
// match it either.
func TestRun_FailurePathRejectsNotIntegrationEscapeHatch(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	fixtureDir := filepath.Join(dir, "integration", "fixture")
	c.Assert(os.MkdirAll(fixtureDir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "doc.go"), []byte("package fixture\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "contour_test.go"), []byte(`//go:build integration

package fixture_test

import "testing"

func TestLive(_ *testing.T) {}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "unit_test.go"), []byte(`//go:build !integration

package fixture_test

import "testing"

func TestUnit(_ *testing.T) {}
`), 0o600), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/unit_test\.go under an integration tree must require //go:build integration`,
	)
}

// TestRun_FailurePathRejectsNotIntegrationEscapeHatchCombinedWithPlatform
// covers the spelling the repository actually used, where the escape hatch was
// combined with a platform term. Evaluating the constraint is what catches it;
// looking for the exact string `!integration` would miss the parenthesized and
// reordered spellings of the same thing.
func TestRun_FailurePathRejectsNotIntegrationEscapeHatchCombinedWithPlatform(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(exec.Command("git", "init", dir).Run(), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	fixtureDir := filepath.Join(dir, "integration", "fixture")
	c.Assert(os.MkdirAll(fixtureDir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "doc.go"), []byte("package fixture\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "contour_test.go"), []byte(`//go:build integration

package fixture_test

import "testing"

func TestLive(_ *testing.T) {}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixtureDir, "unit_windows_test.go"), []byte(`//go:build !integration && windows

package fixture_test

import "testing"

func TestUnit(_ *testing.T) {}
`), 0o600), qt.IsNil)

	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./integration/...",
		Tags:    []string{"integration"},
		Timeout: time.Minute,
		Dir:     dir,
	})
	c.Assert(
		err,
		qt.ErrorMatches,
		`test file integration/fixture/unit_windows_test\.go under an integration tree must require //go:build integration`,
	)
}

func writeIntegrationFixture(c *qt.C, root, packageDir, packageName, buildConstraint string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/fixture\n\ngo 1.26\n"), 0o600), qt.IsNil)
	dir := filepath.Join(root, "integration", packageDir)
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	c.Assert(
		os.WriteFile(filepath.Join(dir, "doc.go"), []byte("package "+strings.TrimSuffix(packageName, "_test")+"\n"), 0o600),
		qt.IsNil,
	)
	source := fmt.Sprintf(`//go:build %s

package %s

import "testing"

func TestLive(_ *testing.T) {}
`, buildConstraint, packageName)
	c.Assert(os.WriteFile(filepath.Join(dir, "contour_test.go"), []byte(source), 0o600), qt.IsNil)
}

func TestRun_FailurePathValidatesConfiguration(t *testing.T) {
	t.Run("package", func(t *testing.T) {
		c := qt.New(t)
		err := testcontour.Run(context.Background(), testcontour.Config{
			Tags:    []string{"integration"},
			Timeout: time.Minute,
		})
		c.Assert(err, qt.ErrorMatches, "test contour package is required")
	})
	t.Run("tags", func(t *testing.T) {
		c := qt.New(t)
		err := testcontour.Run(context.Background(), testcontour.Config{
			Package: "./testdata/pass",
			Timeout: time.Minute,
		})
		c.Assert(err, qt.ErrorMatches, "test contour requires at least one build tag")
	})
	t.Run("timeout", func(t *testing.T) {
		c := qt.New(t)
		err := testcontour.Run(context.Background(), testcontour.Config{
			Package: "./testdata/pass",
			Tags:    []string{"integration"},
		})
		c.Assert(err, qt.ErrorMatches, "test contour timeout must be positive")
	})
	t.Run("invalid tag", func(t *testing.T) {
		c := qt.New(t)
		err := testcontour.Run(context.Background(), testcontour.Config{
			Package: "./testdata/pass",
			Tags:    []string{"integration,unix"},
			Timeout: time.Minute,
		})
		c.Assert(err, qt.ErrorMatches, `build tag "integration,unix" is not valid`)
	})
	t.Run("narrow integration package", func(t *testing.T) {
		c := qt.New(t)
		err := testcontour.Run(context.Background(), testcontour.Config{
			Package: "./integration/fixture",
			Tags:    []string{"integration"},
			Timeout: time.Minute,
		})
		c.Assert(
			err,
			qt.ErrorMatches,
			`integration contour package must be \./integration/\.\.\., got \./integration/fixture`,
		)
	})
}

const shardedFixture = "ptah.run/internal/testcontour/testdata/sharded/"

// runFixtureShard runs one part of the two-shard contour over
// testdata/sharded and returns what it reported.
func runFixtureShard(c *qt.C, index int) (shard.Report, string) {
	c.Helper()
	var manifest, events, stderr bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package:  "./testdata/sharded/...",
		Tags:     []string{"testcontour_fixture"},
		Timeout:  time.Minute,
		Shard:    index,
		Shards:   2,
		Report:   &events,
		Manifest: &manifest,
		Stderr:   &stderr,
	})
	c.Assert(err, qt.IsNil)
	decoded, err := shard.ReadManifest(&manifest)
	c.Assert(err, qt.IsNil)
	return shard.Report{Manifest: decoded, Events: &events}, stderr.String()
}

// TestRun_HappyPathShardsAddUpToTheContour runs both parts of a two-shard
// contour and hands their reports to the gate. The heavy package outweighs
// half of the contour and is split by name, so shard 1 runs two of its tests
// through a -run filter and shard 2 runs the third beside the whole light
// package: the gate passes only if the filters selected exactly those.
func TestRun_HappyPathShardsAddUpToTheContour(t *testing.T) {
	c := qt.New(t)
	first, firstLog := runFixtureShard(c, 1)
	second, secondLog := runFixtureShard(c, 2)

	c.Assert(first.Manifest.Partition.Parts, qt.DeepEquals, []shard.Part{
		{Units: []shard.Unit{{Package: shardedFixture + "heavy", Tests: []string{"TestHeavyOne", "TestHeavyTwo"}}}, WeightMS: 2000},
		{
			Units: []shard.Unit{
				{Package: shardedFixture + "heavy", Tests: []string{"TestHeavyThree"}},
				{Package: shardedFixture + "light", Whole: true, Tests: []string{"TestLight"}},
			},
			WeightMS: 2000,
		},
	})
	c.Assert(firstLog, qt.Contains, "testcontour: shard 1 of 2 runs 2 of 4 tests in 1 go test invocations")
	c.Assert(secondLog, qt.Contains, "testcontour: shard 2 of 2 runs 2 of 4 tests in 2 go test invocations")

	result, err := shard.Verify([]shard.Report{first, second}, 4)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Passed, qt.Equals, 4)
}

// The compiler's message arrives as events on standard output, and standard error is
// empty.
func TestRun_FailurePathShowsWhyAShardDoesNotCompile(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/broken",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Shards:  2,
		Shard:   1,
	})
	c.Assert(err, qt.ErrorMatches, `(?s)list tests of \./testdata/broken: exit status 1: .*broken_test\.go:\d+:\d+: cannot use "text".*`)
}

// errDiskFull is what a report on a full disk answers.
var errDiskFull = errors.New("no space left on device")

// fullDisk accepts the first bytes of a report and refuses the rest.
type fullDisk struct{ left int }

func (d *fullDisk) Write(p []byte) (int, error) {
	if len(p) > d.left {
		return 0, errDiskFull
	}
	d.left -= len(p)
	return len(p), nil
}

// The fixture prints more than a pipe holds, so a runner that stops reading leaves
// the child blocked until the deadline.
func TestRun_FailurePathReportsAReportItCannotWrite(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	err := testcontour.Run(ctx, testcontour.Config{
		Package: "./testdata/loud",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Report:  &fullDisk{left: 4096},
	})

	c.Assert(err, qt.ErrorIs, errDiskFull)
	c.Assert(err, qt.ErrorMatches, `write test contour report: no space left on device`)
	c.Assert(ctx.Err(), qt.IsNil)
}

func TestRun_FailurePathRefusesAShardThatNamesNoPart(t *testing.T) {
	tests := []struct {
		name    string
		shard   int
		shards  int
		wantErr string
	}{
		{name: "beyond the count", shard: 3, shards: 2, wantErr: `shard 3 of 2 does not name a part of the contour`},
		{name: "no count", shard: 1, wantErr: `shard 1 of 0 does not name a part of the contour`},
		{name: "no shard", shards: 2, wantErr: `shard 0 of 2 does not name a part of the contour`},
		{name: "negative", shard: -1, shards: 2, wantErr: `shard -1 of 2 does not name a part of the contour`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			err := testcontour.Run(context.Background(), testcontour.Config{
				Package: "./testdata/sharded/...",
				Tags:    []string{"testcontour_fixture"},
				Timeout: time.Minute,
				Shard:   tc.shard,
				Shards:  tc.shards,
			})
			c.Assert(err, qt.ErrorMatches, tc.wantErr)
		})
	}
}

func TestRun_FailurePathRefusesAManifestForTheWholeContour(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package:  "./testdata/sharded/...",
		Tags:     []string{"testcontour_fixture"},
		Timeout:  time.Minute,
		Manifest: new(bytes.Buffer),
	})
	c.Assert(err, qt.ErrorMatches, `a shard manifest is written only by a sharded run`)
}

// TestRun_FailurePathRefusesToShardABenchmark lists a package holding a
// benchmark. A part selects tests by name, so a benchmark, fuzz target or
// example would be left out of every part; the listing refuses it instead.
func TestRun_FailurePathRefusesToShardABenchmark(t *testing.T) {
	c := qt.New(t)
	var manifest bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package:  "./testdata/benchmark",
		Tags:     []string{"testcontour_fixture"},
		Timeout:  time.Minute,
		Shard:    1,
		Shards:   1,
		Manifest: &manifest,
	})
	c.Assert(err, qt.ErrorMatches, `test contour \./testdata/benchmark runs tests only, and lists ptah\.run/internal/testcontour/testdata/benchmark:BenchmarkNeverRuns`)
	c.Assert(manifest.String(), qt.Equals, "")
}

// TestRun_FailurePathRefusesAListingTheSourceDoesNotDeclare runs a package
// whose TestMain prints a test-shaped line while go test lists its tests. The
// listing then names a test no source file declares, and the run refuses to
// partition it rather than hand a shard a test that does not exist.
// TestRun_FailurePathRefusesATestItWasNotGiven runs the whole contour, where
// the declared test functions are the only account of what should run. The
// fixture's example runs as a test and is declared nowhere.
func TestRun_FailurePathRefusesATestItWasNotGiven(t *testing.T) {
	c := qt.New(t)
	var stdout bytes.Buffer
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/unlisted",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Stdout:  &stdout,
	})
	c.Assert(err, qt.ErrorMatches, `test contour \./testdata/unlisted ran tests it was not given: `+
		`ptah\.run/internal/testcontour/testdata/unlisted:Example`)
	c.Assert(stdout.String(), qt.Contains, "--- PASS: Example")
}

// TestRun_FailurePathRefusesAShardWhoseListingNamesAnExample is the sharded
// half: the listing names the example, so the shard is refused before any test
// runs.
func TestRun_FailurePathRefusesAShardWhoseListingNamesAnExample(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/unlisted",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Shard:   1,
		Shards:  1,
	})
	c.Assert(err, qt.ErrorMatches, `test contour \./testdata/unlisted runs tests only, and lists `+
		`ptah\.run/internal/testcontour/testdata/unlisted:Example`)
}

func TestRun_FailurePathRefusesAListingTheSourceDoesNotDeclare(t *testing.T) {
	c := qt.New(t)
	err := testcontour.Run(context.Background(), testcontour.Config{
		Package: "./testdata/listnoise",
		Tags:    []string{"testcontour_fixture"},
		Timeout: time.Minute,
		Shard:   1,
		Shards:  1,
	})
	c.Assert(err, qt.ErrorMatches, `go test -list and the declared test functions disagree; `+
		`declared but not listed: \[\]; `+
		`listed but not declared: \[ptah\.run/internal/testcontour/testdata/listnoise:TestPrintedByTestMain\]`)
}
