//go:build integration

package integration_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/internal/testprocess"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	transport "ptah.run/provider-sdk/runtime"
)

func TestIndependentProviderProcess(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	bytes, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	checksum := sha256.Sum256(bytes)
	options := transport.Options{Executable: binary, SHA256: hex.EncodeToString(checksum[:]), ProviderID: "example.org/fixture", RequiredFeatures: []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature}}

	t.Run("inspect render execute verify", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		session := open(c, client, "")
		c.Assert(session.GetDefaultSchema(), qt.Equals, "main")
		c.Assert(session.GetIdentifiers().GetTableNames(), qt.Equals, protocol.IdentifierRules_ASCII_CASE_INSENSITIVE)
		c.Assert(client.Description().GetEngines()[0].GetIdentifiers().GetColumnNames(), qt.Equals, protocol.IdentifierRules_ASCII_CASE_INSENSITIVE)
		before, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNil)
		c.Assert(before.GetTables(), qt.HasLen, 0)
		rendered, err := client.Render(c.Context(), &protocol.RenderRequest{Engine: "fixture", Changes: []*protocol.Change{{Id: "create", Object: &protocol.Reference{Kind: "table", Name: "items"}, Operation: &protocol.Change_CreateTable{CreateTable: &protocol.Table{Columns: []*protocol.Column{{Name: "id", Type: "INTEGER", PrimaryKey: true}, {Name: "value", Type: "TEXT", Nullable: true}}}}}}})
		c.Assert(err, qt.IsNil)
		result, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: session.Id, RequestId: "apply", Units: rendered.GetUnits()})
		c.Assert(err, qt.IsNil)
		c.Assert(result.GetOutcome(), qt.Equals, protocol.Execution_APPLIED)
		after, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNil)
		c.Assert(after.GetTables(), qt.HasLen, 1)
		c.Assert(after.Tables[0].Identity.Name, qt.Equals, "items")
		c.Assert(after.Tables[0].Columns, qt.HasLen, 2)
		c.Assert(after.Tables[0].Columns[0].PrimaryKey, qt.IsTrue)
		c.Assert(client.CloseSession(c.Context(), session.Id), qt.IsNil)
		c.Assert(client.CloseSession(c.Context(), session.Id), qt.IsNil)
		_, err = client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNotNil)
		client.Close()
		client.Close()
	})

	t.Run("nullable primary key refuses rendering", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		result, err := client.Render(c.Context(), &protocol.RenderRequest{Engine: "fixture", Changes: []*protocol.Change{{Id: "create", Object: &protocol.Reference{Kind: "table", Name: "items"}, Operation: &protocol.Change_CreateTable{CreateTable: &protocol.Table{Columns: []*protocol.Column{{Name: "id", Type: "INTEGER", PrimaryKey: true, Nullable: true}}}}}}})
		c.Assert(err, qt.IsNotNil)
		c.Assert(result, qt.IsNil)
	})

	t.Run("crash after committed write is unknown", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		session := open(c, client, "crash-after")
		_, err := client.Execute(c.Context(), execution(session.Id))
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		fresh := start(c, options)
		reopened, err := fresh.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(session.Database), "/")}).String()})
		c.Assert(err, qt.IsNil)
		after, err := fresh.Inspect(c.Context(), &protocol.InspectRequest{SessionId: reopened.Id})
		c.Assert(err, qt.IsNil)
		c.Assert(after.GetTables(), qt.HasLen, 1)
		c.Assert(after.Tables[0].Identity.Name, qt.Equals, "first")
	})

	t.Run("partial result preserves confirmed prefix", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		session := open(c, client, "partial")
		result, err := client.Execute(c.Context(), execution(session.Id))
		c.Assert(err, qt.ErrorIs, provider.ErrExecution)
		c.Assert(result.GetAppliedCount(), qt.Equals, uint32(1))
		after, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNil)
		c.Assert(after.GetTables(), qt.HasLen, 1)
	})

	t.Run("incomplete inspection refuses comparison input", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		session := open(c, client, "incomplete")
		schema, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNotNil)
		c.Assert(schema, qt.IsNil)
	})

	t.Run("cancellation leaves connection usable", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		slow := open(c, client, "slow-inspect")
		ctx, cancel := context.WithTimeout(c.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := client.Inspect(ctx, &protocol.InspectRequest{SessionId: slow.Id})
		c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
		fast := open(c, client, "")
		_, err = client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: fast.Id})
		c.Assert(err, qt.IsNil)
	})

	t.Run("cancellation after write is unknown", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		session := open(c, client, "delay-after")
		ctx, cancel := context.WithCancel(c.Context())
		defer cancel()
		completed := make(chan error, 1)
		go func() { _, err := client.Execute(ctx, execution(session.Id)); completed <- err }()
		c.Assert(await(c.Context(), func() bool { _, err := os.Stat(session.Database + ".applied"); return err == nil }), qt.IsNil)
		cancel()
		c.Assert(<-completed, qt.ErrorIs, provider.ErrOutcomeUnknown)
		after, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.Id})
		c.Assert(err, qt.IsNil)
		c.Assert(after.GetTables(), qt.HasLen, 1)
	})

	t.Run("environment is explicitly selected", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv("PTAH_FIXTURE_HOST_SECRET", "secret")
		client := start(c, options)
		session := open(c, client, "")
		c.Assert(session.GetId(), qt.Not(qt.Equals), "")
		selected := options
		selected.Environment = []string{"PTAH_FIXTURE_HOST_SECRET=secret"}
		other := start(c, selected)
		_, err := other.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "secret-address"})
		c.Assert(err, qt.IsNotNil)
		c.Assert(err.Error(), qt.Not(qt.Contains), "secret")
	})

	t.Run("message size is bounded", func(t *testing.T) {
		c := qt.New(t)
		client := start(c, options)
		result, err := client.Render(c.Context(), &protocol.RenderRequest{Engine: "fixture", Changes: []*protocol.Change{{
			Id: "large", Object: &protocol.Reference{Kind: "table", Name: strings.Repeat("x", transport.MaxMessageBytes)},
			Operation: &protocol.Change_CreateTable{CreateTable: &protocol.Table{Columns: []*protocol.Column{{Name: "id", Type: "INTEGER", PrimaryKey: true}}}},
		}}})
		c.Assert(err, qt.ErrorMatches, `provider render failed \(ResourceExhausted\)`)
		c.Assert(result, qt.IsNil)
	})

	t.Run("provider ends when host is killed", func(t *testing.T) {
		c := qt.New(t)
		hostBinary := buildFixture(c, "host")
		pidFile := filepath.Join(c.TempDir(), "provider.pid")
		command := exec.CommandContext(c.Context(), hostBinary, binary, pidFile)
		input, err := command.StdinPipe()
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { _ = input.Close() })
		output, err := command.StdoutPipe()
		c.Assert(err, qt.IsNil)
		c.Assert(command.Start(), qt.IsNil)
		c.Cleanup(func() { _ = command.Process.Kill(); _ = command.Wait() })
		ready, err := bufio.NewReader(output).ReadString('\n')
		c.Assert(err, qt.IsNil)
		c.Assert(ready, qt.Equals, "ready\n")
		pidBytes, err := os.ReadFile(pidFile)
		c.Assert(err, qt.IsNil)
		pid, err := strconv.Atoi(string(pidBytes))
		c.Assert(err, qt.IsNil)
		c.Assert(testprocess.Running(pid), qt.IsTrue)
		c.Cleanup(func() { stopProcess(pid) })
		c.Assert(command.Process.Kill(), qt.IsNil)
		c.Assert(command.Wait(), qt.IsNotNil)
		c.Assert(await(c.Context(), func() bool { return !testprocess.Running(pid) }), qt.IsNil)
	})

	t.Run("unauthenticated bootstrap is refused", func(t *testing.T) {
		c := qt.New(t)
		command := exec.CommandContext(c.Context(), binary)
		command.Env = []string{"PTAH_PROVIDER_BOOTSTRAP=ptah-provider-experimental-1"}
		output, err := command.CombinedOutput()
		c.Assert(err, qt.IsNotNil)
		c.Assert(string(output), qt.Contains, "bootstrap requires authenticated transport")
	})

	t.Run("invalid checksum prevents startup", func(t *testing.T) {
		c := qt.New(t)
		wrong := options
		wrong.SHA256 = strings.Repeat("0", 64)
		wrong.AllowUnpinned = true
		client, err := startProvider(c.Context(), wrong)
		c.Assert(err, qt.ErrorIs, transport.ErrStartup)
		c.Assert(err, qt.ErrorMatches, `.*run the executable from a shell: a provider that refuses its own description prints the reason and exits`)
		c.Assert(client, qt.IsNil)
	})

	t.Run("a required feature the provider lacks is named", func(t *testing.T) {
		c := qt.New(t)
		demanding := options
		demanding.RequiredFeatures = append(slices.Clone(options.RequiredFeatures), "example.absent")
		client, err := startProvider(c.Context(), demanding)
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(err, qt.ErrorMatches, `.*required feature "example.absent" is unavailable`)
		c.Assert(client, qt.IsNil)
	})

	t.Run("only an explicit unpinned launch accepts an omitted checksum", func(t *testing.T) {
		c := qt.New(t)
		unpinned := options
		unpinned.SHA256 = ""
		client, err := startProvider(c.Context(), unpinned)
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(client, qt.IsNil)

		unpinned.AllowUnpinned = true
		running := start(c, unpinned)
		c.Assert(running.Description().GetProviderId(), qt.Equals, options.ProviderID)
	})

	t.Run("identity mismatch prevents sessions", func(t *testing.T) {
		c := qt.New(t)
		wrong := options
		wrong.ProviderID = "example.org/another-provider"
		client, err := startProvider(c.Context(), wrong)
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(client, qt.IsNil)
	})
}

// buildFixture builds a fixture program against the in-tree SDK, not against
// the published tag the fixture's go.mod pins. The client in these tests is the
// SDK under test, and a client and a provider negotiate only at the exact same
// protocol revision, so a fixture built from the tag stops negotiating as soon
// as a change moves the revision. A workspace file in a temporary directory
// joins the fixture module and the in-tree SDK for this build alone: the
// fixture's go.mod and go.sum stay as committed, no workspace file enters the
// tree, and the host's own tests keep building the fixture from its pinned tag.
func fixtureSDK(c *qt.C) string {
	c.Helper()
	_, source, _, ok := runtime.Caller(0)
	c.Assert(ok, qt.IsTrue)
	sdk, err := filepath.Abs(filepath.Join(filepath.Dir(source), ".."))
	c.Assert(err, qt.IsNil)
	return sdk
}

func buildFixture(c *qt.C, program string) string {
	c.Helper()
	return cachedFixture(c, "fixture/"+program, func(output string) string {
		sdk := fixtureSDK(c)
		dir := filepath.Join(sdk, "testdata", "fixture")
		return buildFixtureModule(c, program, dir, "./cmd/"+program, sdk, output)
	})
}

// buildSDKFixture compiles an unreleased SDK proof without changing the
// independent fixture module's published pin or adding a committed replace.
func buildSDKFixture(c *qt.C, program string) string {
	c.Helper()
	return cachedFixture(c, "sdk/"+program, func(output string) string {
		sdk := fixtureSDK(c)
		dir, err := filepath.EvalSymlinks(c.TempDir())
		c.Assert(err, qt.IsNil)
		c.Assert(os.CopyFS(dir, os.DirFS(filepath.Join(sdk, "testdata", "fixture"))), qt.IsNil)
		// The SDK proof supplies its own command, including main.go. Remove the
		// copied fixture command before installing it because CopyFS does not
		// replace files that already exist.
		c.Assert(os.RemoveAll(filepath.Join(dir, "cmd", program)), qt.IsNil)
		c.Assert(os.CopyFS(filepath.Join(dir, "cmd", program), os.DirFS(filepath.Join(sdk, "integration", "testdata", program))), qt.IsNil)
		return buildFixtureModule(c, program, dir, "./cmd/"+program, sdk, output)
	})
}

// buildFixtureModule builds target of the module in dir into the directory
// output, against the in-tree SDK, and runs the executable once before it
// returns it; see cachedFixture.
func buildFixtureModule(c *qt.C, program, dir, target, sdk, output string) string {
	c.Helper()
	workspace := filepath.Join(c.TempDir(), "go.work")
	initialize := exec.CommandContext(c.Context(), "go", "work", "init", dir, sdk)
	initialize.Dir = filepath.Dir(workspace)
	initialize.Env = append(os.Environ(), "GOWORK=")
	combined, err := initialize.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("fixture workspace: %s", combined))
	binary := filepath.Join(output, program+".exe")
	command := exec.CommandContext(c.Context(), "go", "build", "-o", binary, target)
	command.Dir = dir
	command.Env = append(os.Environ(), "GOWORK="+workspace)
	combined, err = command.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("fixture build: %s", combined))
	warmFixture(c, binary)
	return binary
}

// fixtureCache holds the fixture executables this test binary has built, by
// program and by the module it was built from, in a directory TestMain
// creates and removes. Every test that starts a fixture asks for one, and
// building one per test put a link and a new executable on disk before
// nearly every start. In run 47461012174 on windows-latest the two tests
// that timed out had each built a program the test before them had just
// built, and started it within a second of the build; in the same minute a
// build and start that took under two seconds elsewhere in the run took five
// to ten. One build per program leaves one new executable per program for the
// operating system to page in and scan, and warmFixture runs it once before
// any start is timed.
var fixtureCache struct {
	sync.Mutex
	dir   string
	built map[string]string
}

// TestMain gives the fixture cache its directory for the length of the run.
func TestMain(m *testing.M) {
	os.Exit(runWithFixtureCache(m))
}

// runWithFixtureCache runs the tests with a fixture cache in a temporary
// directory, and removes the directory when they end.
func runWithFixtureCache(m *testing.M) int {
	dir, err := os.MkdirTemp("", "ptah-sdk-fixtures-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fixtureCache.dir, fixtureCache.built = dir, make(map[string]string)
	// Each test closes the providers it started, so nothing holds an
	// executable open here; a directory a stray process keeps on Windows is
	// left to the temporary directory's own cleanup.
	defer func() { _ = os.RemoveAll(dir) }()
	return m.Run()
}

// cachedFixture returns the executable built under key, and builds it with
// build into a directory of its own on the first request.
func cachedFixture(c *qt.C, key string, build func(output string) string) string {
	c.Helper()
	fixtureCache.Lock()
	defer fixtureCache.Unlock()
	if binary, ok := fixtureCache.built[key]; ok {
		return binary
	}
	output, err := os.MkdirTemp(fixtureCache.dir, "fixture-")
	c.Assert(err, qt.IsNil)
	binary := build(output)
	fixtureCache.built[key] = binary
	return binary
}

// warmFixture runs a fixture executable once, outside any start bound. With
// no authenticated transport to serve on, the program refuses and exits at
// once; the run exists so that the first execution of a new file, which the
// operating system reads in full and an antivirus scanner may examine, is not
// timed as part of a test's start. Its refusal is the documented behavior of
// runtime.Serve without a host, which the bootstrap tests assert.
func warmFixture(c *qt.C, binary string) {
	c.Helper()
	ctx, cancel := context.WithTimeout(c.Context(), fixtureStartupTimeout)
	defer cancel()
	warm := exec.CommandContext(ctx, binary) // #nosec G204 -- the test built this executable
	combined, err := warm.CombinedOutput()
	c.Assert(ctx.Err(), qt.IsNil, qt.Commentf("the first run of %s did not end: %v %s", binary, err, combined))
}

// fixtureStartupTimeout bounds each start of a fixture provider in this
// package, in place of the runtime's default of ten seconds. A fixture start
// on windows-latest takes under a second, but in about one job in ninety the
// runner slows for a few minutes and starts run past ten seconds, while the
// Ubuntu leg of the same run does not slow (stokaro/ptah#7029). A host starts
// an installed provider, and nothing measured shows one near the default, so
// the runtime keeps it.
const fixtureStartupTimeout = time.Minute

// startProvider starts a fixture provider within fixtureStartupTimeout.
func startProvider(ctx context.Context, options transport.Options) (*transport.Client, error) {
	options.StartupTimeout = fixtureStartupTimeout
	return transport.Start(ctx, options)
}

// start starts a fixture provider that must start, and closes it when the test
// ends. It logs how long the start ran, so the log of a verbose run measures
// every start, and a failure says it too, which tells a slow start from a
// refusal.
func start(c *qt.C, options transport.Options) *transport.Client {
	c.Helper()
	begun := time.Now()
	client, err := startProvider(c.Context(), options)
	c.Logf("the start ran for %s", time.Since(begun))
	c.Assert(err, qt.IsNil, qt.Commentf("the start ran for %s", time.Since(begun)))
	c.Cleanup(client.Close)
	return client
}

func open(c *qt.C, client *transport.Client, fault string) *protocol.Session {
	c.Helper()
	address := &url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(filepath.Join(c.TempDir(), "database.db")), "/"), RawQuery: url.Values{"fault": {fault}}.Encode()}
	// TempDir registers its cleanup above. Terminate the process before that
	// cleanup runs, because Windows refuses to remove an open database file.
	c.Cleanup(client.Close)
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: address.String()})
	c.Assert(err, qt.IsNil)
	return session
}

func execution(session string) *protocol.ExecuteRequest {
	return &protocol.ExecuteRequest{SessionId: session, RequestId: "request", Units: []*protocol.Unit{
		{ChangeId: "first", Body: &protocol.Unit_Sql{Sql: `CREATE TABLE "first" ("id" INTEGER NOT NULL);`}},
		{ChangeId: "second", Body: &protocol.Unit_Sql{Sql: `CREATE TABLE "second" ("id" INTEGER NOT NULL);`}},
	}}
}

func await(ctx context.Context, ready func() bool) error {
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if ready() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for process state")
		case <-ticker.C:
		}
	}
}

func stopProcess(pid int) {
	process, err := os.FindProcess(pid)
	if err == nil {
		_ = process.Kill()
	}
}
