// Package atlasreference names the pinned Atlas community binary the
// conformance tests measure against, and the one place its address is spelled.
//
// "Reference implementation" is what the binary is to these tests, and the name
// has to say so rather than reach for the testing sense of "oracle" -- a trusted
// answer to compare against. Ptah ships an Oracle DATABASE dialect, so one
// spelling would serve two unrelated senses in adjacent trees, and a grep for
// either would return the other: the term would stop narrowing anything
// (stokaro/ptah#1887).
//
// The dialect keeps the name, because it is the engine's.
//
// It sits here rather than beside the suites that read it because an
// integration tree holds nothing but tagged test files: library code they use
// lives outside it, with its own unit tests. As a package under
// integration/ it was also a public import path Go published, which is the
// wider count stokaro/ptah#2974 works through.
package atlasreference

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

// EnvVar names the environment variable holding the path to the pinned
// binary.
//
// One constant rather than a const in each test package. Fourteen copies of a
// spelling are fourteen places for a rename to miss one.
const EnvVar = "PTAH_ATLAS_REFERENCE"

// Release is the tag of the pinned community build. It must equal the
// `version` line of scripts/atlas-ce-reference.lock, which decides what CI
// builds; a test holds the two together, and Renovate moves both in one pull
// request.
const Release = "v1.4.0"

// Version is the only build the conformance runs trust: the first line
// `atlas version` prints for the pinned build. A different build may have
// changed the very rules under test, so comparing against it would report
// divergences that are really version drift.
const Version = "atlas community version " + Release

// OperatorVersion is the operator_version the pinned build writes into each
// revision row it applies. A suite that reads a row the reference wrote
// compares against this rather than a literal, so a repin moves every such
// expectation with the lock.
const OperatorVersion = "Atlas CLI " + Release

// Binary returns the configured path and whether one was configured at all.
//
// One spelling, not two. The variable was renamed in stokaro/ptah#1938 and the
// older name was read alongside it for a moment; Ptah is pre-general-
// availability and owes no compatibility to what it itself wrote earlier, so
// carrying a second name would only be somewhere for the two to disagree.
func Binary() (string, bool) {
	path, ok := os.LookupEnv(EnvVar)
	return path, ok && path != ""
}

var checkedBinaries sync.Map

// Require skips a test without a configured binary and rejects a different
// build before a comparison can mistake version drift for a Ptah failure.
func Require(t *testing.T) string {
	t.Helper()
	path, ok := Binary()
	if !ok {
		t.Skipf("SKIPPED: set %s to the pinned Atlas CE binary (%s)", EnvVar, Version)
	}
	check, _ := checkedBinaries.LoadOrStore(path, sync.OnceValue(func() error { return verify(path) }))
	if err := check.(func() error)(); err != nil {
		t.Fatalf("%s=%s %v", EnvVar, path, err)
	}
	return path
}

func verify(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	output, err := exec.CommandContext(ctx, path, "version").Output() // #nosec G204 G702 -- operator-provided test binary
	if err != nil {
		return fmt.Errorf("is not runnable: %w", err)
	}
	first, _, _ := strings.Cut(string(output), "\n")
	if got := strings.TrimSpace(first); got != Version {
		return fmt.Errorf("reports %q, want %q", got, Version)
	}
	// Consume the first-use edition notice outside the measured commands.
	cmd := exec.CommandContext(ctx, path, "schema", "inspect", "--url", "sqlite://file?mode=memory") // #nosec G204 G702 -- checked test binary
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("cannot inspect an empty SQLite database: %w: %s", err, out)
	}
	return nil
}
