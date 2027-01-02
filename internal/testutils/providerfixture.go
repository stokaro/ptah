package testutils

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	qt "github.com/frankban/quicktest"
)

// fixtureProviderDirectory is where the independent provider sources live,
// relative to the repository root.
const fixtureProviderDirectory = "provider-sdk/testdata/fixture/"

// keptFixtures holds the fixture executables this test binary has built, in a
// directory that [KeepFixtureProviders] creates and removes.
var keptFixtures struct {
	sync.Mutex
	dir   string
	built map[fixtureBuild]string
}

const (
	// fixtureDirPrefix starts the name of a directory [KeepFixtureProviders]
	// creates.
	fixtureDirPrefix = "ptah-fixture-providers-"
	// abandonedFixtureAge is longer than any test timeout in this repository, so
	// a directory of a run that still builds is not taken.
	abandonedFixtureAge = 6 * time.Hour
)

// removeAbandonedFixtures removes the fixture directories below tempDir whose run
// ended without removing them. One that cannot be read or removed is left for
// the next run.
func removeAbandonedFixtures(tempDir string, now time.Time) {
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !entry.IsDir() || !strings.HasPrefix(entry.Name(), fixtureDirPrefix) || now.Sub(info.ModTime()) < abandonedFixtureAge {
			continue
		}
		_ = os.RemoveAll(filepath.Join(tempDir, entry.Name()))
	}
}

// fixtureBuild is what decides the bytes of a fixture executable.
type fixtureBuild struct {
	command string
	release FixtureRelease
}

// KeepFixtureProviders gives the fixture executables of a test binary their
// directory, and returns the function that removes it. A package that builds a
// fixture provider calls it in its TestMain:
//
//	func TestMain(m *testing.M) {
//		remove := testutils.KeepFixtureProviders()
//		defer remove()
//		clirun.Main(m)
//	}
//
// Each pair of command and [FixtureRelease] is built once per test binary. The
// executables of all fixtures take about 2 GB. A directory that cannot be
// removed, because a provider still runs on Windows, is named on standard error.
// An interrupted run leaves its directory, and the next one removes it once it
// is older than any test run.
func KeepFixtureProviders() (remove func()) {
	removeAbandonedFixtures(os.TempDir(), time.Now())
	dir, err := os.MkdirTemp("", fixtureDirPrefix)
	if err != nil {
		panic(fmt.Sprintf("create a directory for the fixture providers: %v", err))
	}
	keptFixtures.Lock()
	defer keptFixtures.Unlock()
	keptFixtures.dir, keptFixtures.built = dir, make(map[fixtureBuild]string)
	return func() {
		keptFixtures.Lock()
		defer keptFixtures.Unlock()
		keptFixtures.dir, keptFixtures.built = "", nil
		if err := os.RemoveAll(dir); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "testutils: remove the fixture providers: %v\n", err)
		}
	}
}

// BuildFixtureProvider builds one command of the fixture provider module and
// returns the path of the executable. Every caller in one test binary gets the
// same file for one command, so a test must not change it; see
// [KeepFixtureProviders], which the package has to call.
//
// The build runs outside the checkout, against the host's published SDK
// dependency: the module is copied from `git ls-files`, its local replacement
// is dropped and the SDK version the host requires is pinned, so no workspace
// or replacement can satisfy it. The command must link the SDK module and no
// package of the host module, which is what makes the provider independent of
// the host; the SDK shares the host's import path prefix, so the check reads
// modules rather than import paths. command names a directory below cmd/ of
// the fixture module, such as "provider". The build is reproducible: -trimpath
// keeps the path of the temporary copy out of the executable, so two builds of
// one command with the same settings have one digest.
//
// The caller's working directory must be inside the repository.
func BuildFixtureProvider(c *qt.C, command string) string {
	c.Helper()
	return BuildFixtureProviderRelease(c, command, FixtureRelease{})
}

// FixtureRelease selects how [BuildFixtureProviderRelease] links one fixture
// provider. The zero value builds the fixture as [BuildFixtureProvider] does.
type FixtureRelease struct {
	// Version replaces the release version the fixture declares. Empty keeps
	// the declared one.
	Version string
	// Stripped links without the symbol table and debug information. The
	// executable then has another digest than an unstripped build of the same
	// source, as another platform build of one release does, while the
	// provider declares exactly the same description. It is the only setting
	// that changes the bytes without changing what the provider declares.
	Stripped bool
}

// BuildFixtureProviderRelease is [BuildFixtureProvider] with the link-time
// settings release selects, for a test that needs two builds of one release
// or two releases of one provider.
func BuildFixtureProviderRelease(c *qt.C, command string, release FixtureRelease) string {
	c.Helper()
	keptFixtures.Lock()
	defer keptFixtures.Unlock()
	c.Assert(keptFixtures.dir, qt.Not(qt.Equals), "", qt.Commentf(
		"call testutils.KeepFixtureProviders in the TestMain of the package, or each test builds the %s fixture again", command))
	key := fixtureBuild{command: command, release: release}
	if binary, ok := keptFixtures.built[key]; ok {
		return binary
	}
	output, err := os.MkdirTemp(keptFixtures.dir, command+"-")
	c.Assert(err, qt.IsNil)
	binary := linkFixtureProvider(c, command, release, output)
	keptFixtures.built[key] = binary
	return binary
}

// linkFixtureProvider builds the executable into the directory output.
func linkFixtureProvider(c *qt.C, command string, release FixtureRelease, output string) string {
	c.Helper()
	repo := strings.TrimSpace(string(runBuildCommand(c, ".", "go", "list", "-m", "-f", "{{.Dir}}", hostModule)))
	dir := c.TempDir()
	copyRoot, err := os.OpenRoot(dir)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(copyRoot.Close(), qt.IsNil) })
	paths := strings.Split(strings.TrimSpace(string(runBuildCommand(c, repo, "git", "ls-files", fixtureProviderDirectory))), "\n")
	c.Assert(len(paths) >= 5, qt.IsTrue)
	for _, path := range paths {
		relative, ok := strings.CutPrefix(path, fixtureProviderDirectory)
		c.Assert(ok, qt.IsTrue)
		data, err := os.ReadFile(filepath.Join(repo, path))
		c.Assert(err, qt.IsNil)
		c.Assert(copyRoot.MkdirAll(filepath.Dir(relative), 0o700), qt.IsNil)
		c.Assert(copyRoot.WriteFile(relative, data, 0o600), qt.IsNil)
	}
	const sdk = "ptah.run/provider-sdk"
	version := strings.TrimSpace(string(runBuildCommand(c, repo, "go", "list", "-m", "-f", "{{.Version}}", sdk)))
	c.Assert(version, qt.Not(qt.Equals), "")
	runBuildCommand(c, dir, "go", "mod", "edit", "-dropreplace="+sdk, "-require="+sdk+"@"+version)
	runBuildCommand(c, dir, "go", "mod", "tidy")
	modules := strings.Fields(string(runBuildCommand(c, dir, "go", "list", "-deps", "-f", "{{with .Module}}{{.Path}}{{end}}", "./cmd/"+command)))
	c.Assert(modules, qt.Contains, sdk)
	c.Assert(modules, qt.Not(qt.Contains), hostModule)
	var linkFlags []string
	if release.Stripped {
		linkFlags = append(linkFlags, "-s", "-w")
	}
	if release.Version != "" {
		linkFlags = append(linkFlags, "-X", fixtureVersionSymbol+"="+release.Version)
	}
	binary := filepath.Join(output, "provider"+ExecutableSuffix)
	build := []string{"build", "-trimpath", "-o", binary}
	if len(linkFlags) > 0 {
		build = append(build, "-ldflags="+strings.Join(linkFlags, " "))
	}
	runBuildCommand(c, dir, "go", append(build, "./cmd/"+command)...)
	launchOnce(c, binary)
	return binary
}

// launchOnce runs a new executable once, with no environment and no
// arguments, so the operating system's check of a file it has never launched
// happens here rather than inside the provider startup timeout of the command
// under test. Without a host the fixture stops at its first check, and how it
// stops does not matter; only a launch that failed is reported.
//
// On macOS the first launch of a new file waits for the system's malware
// check: measured under a load average of about 50, a fresh copy of the
// devdb-lint fixture took 0.85 to 6.7 s to reach main on its first launch and
// 0.02 s on its second. A first launch longer than the host's ten-second
// startup timeout fails the command before the provider runs at all.
func launchOnce(c *qt.C, binary string) {
	c.Helper()
	command := exec.CommandContext(c.Context(), binary)
	command.Env = make([]string, 0)
	err := command.Run()
	_, exited := errors.AsType[*exec.ExitError](err)
	c.Assert(err == nil || exited, qt.IsTrue, qt.Commentf("launch %s: %v", binary, err))
}

// hostModule is the module path of Ptah itself, which an independent provider
// must not link.
const hostModule = "ptah.run"

// fixtureVersionSymbol is the fixture variable that holds its release version.
const fixtureVersionSymbol = "example.com/ptah-fixture-provider/backend.version"

func runBuildCommand(c *qt.C, dir, program string, args ...string) []byte {
	c.Helper()
	command := exec.CommandContext(c.Context(), program, args...)
	command.Dir = dir
	command.Env = append(os.Environ(), "GOWORK=off")
	output, err := command.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s %v: %s", program, args, output))
	return output
}
