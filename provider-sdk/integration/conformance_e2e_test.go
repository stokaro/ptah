//go:build integration

package integration_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// fixtureTable is the table the conformance runs create and drop.
func fixtureTable() *protocol.Reference {
	return &protocol.Reference{Kind: "table", Name: "conformance_items"}
}

func createFixtureTable() *protocol.Change {
	return &protocol.Change{Id: "create", Object: fixtureTable(), Operation: &protocol.Change_CreateTable{CreateTable: &protocol.Table{Columns: []*protocol.Column{
		{Name: "id", Type: "INTEGER", PrimaryKey: true}, {Name: "value", Type: "TEXT", Nullable: true},
	}}}}
}

// fixtureDatabase is the address of a database file of the fixture engine in
// a directory of its own.
func fixtureDatabase(c *qt.C) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "conformance.db")
	return (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(path), "/")}).String()
}

func digestOf(c *qt.C, path string) string {
	c.Helper()
	content, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// fixtureRequiredFeatures are the features the conformance runs of the
// fixture provider require.
func fixtureRequiredFeatures() []string {
	return []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature}
}

// fixtureCalls are the offline calls the conformance runs of the fixture
// provider send: a rendering it accepts and one it refuses.
func fixtureCalls() []conformance.Call {
	return []conformance.Call{
		{Name: "render-create", Request: &protocol.RenderRequest{Engine: "fixture", Changes: []*protocol.Change{createFixtureTable()}}},
		{Name: "render-nullable-key", Request: &protocol.RenderRequest{Engine: "fixture", Changes: []*protocol.Change{{
			Id: "create", Object: fixtureTable(), Operation: &protocol.Change_CreateTable{CreateTable: &protocol.Table{Columns: []*protocol.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true, Nullable: true},
			}}},
		}}}, Refused: true},
	}
}

// fixtureChanges are the changes the live conformance runs of the fixture
// provider apply and revert.
func fixtureChanges() []conformance.Change {
	return []conformance.Change{{
		Name:   "items",
		Apply:  conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{createFixtureTable()}}},
		Revert: conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{{Id: "drop", Object: fixtureTable(), Operation: &protocol.Change_DropTable{DropTable: &protocol.Empty{}}}}}},
	}}
}

// fixtureConformance is the configuration that checks a fixture provider
// executable, offline and against a database file.
func fixtureConformance(c *qt.C, binary string) conformance.Config {
	c.Helper()
	return conformance.Config{
		Target:           conformance.Executable(binary, digestOf(c, binary)),
		ProviderID:       "example.org/fixture",
		RequiredFeatures: fixtureRequiredFeatures(),
		Calls:            fixtureCalls(),
		Live:             &conformance.Live{Address: fixtureDatabase(c), Changes: fixtureChanges()},
	}
}

// The independent fixture provider passes the suite through its executable,
// offline and against a database file. It makes no claim about reasons or
// transactions, so those checks do not apply to it.
func TestConformanceOfTheFixtureProvider(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	config := fixtureConformance(c, binary)

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(report.Target, qt.Equals, "executable")
	c.Assert(report.Provider.ID, qt.Equals, "example.org/fixture")
}

// buildConformanceCommand builds the suite's command from the in-tree SDK, once
// for the package.
func buildConformanceCommand(c *qt.C) string {
	c.Helper()
	return cachedFixture(c, "the conformance command", func(output string) string {
		command := filepath.Join(output, "ptah-provider-conformance.exe")
		build := exec.CommandContext(c.Context(), "go", "build", "-o", command, "./cmd/ptah-provider-conformance")
		build.Dir = fixtureSDK(c)
		build.Env = append(os.Environ(), "GOWORK=off")
		combined, err := build.CombinedOutput()
		c.Assert(err, qt.IsNil, qt.Commentf("%s", combined))
		return command
	})
}

// The command runs the same suite against an executable and prints the
// machine-readable report; a provider that describes another identity fails
// it, and the command exits 1.
func TestConformanceCommand(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	command := buildConformanceCommand(c)
	for _, test := range []struct {
		name       string
		providerID string
		exit       int
		failed     []string
	}{
		{name: "the identity the fixture describes", providerID: "example.org/fixture", exit: 0},
		{name: "another identity", providerID: "example.org/other", exit: 1, failed: []string{"description.identity"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := exec.CommandContext(c.Context(), command, "-json", "-executable", binary, "-provider-id", test.providerID, "-require", provider.InspectFeature)
			run.Env = append(os.Environ(), "PTAH_CONFORMANCE_ADDRESS="+fixtureDatabase(c))

			stdout, err := run.Output()

			c.Assert(run.ProcessState.ExitCode(), qt.Equals, test.exit, qt.Commentf("%v: %s", err, stdout))
			var report conformance.Report
			c.Assert(json.Unmarshal(stdout, &report), qt.IsNil)
			var failed []string
			for _, result := range report.Failures() {
				failed = append(failed, result.ID)
			}
			c.Assert(failed, qt.DeepEquals, test.failed)
			c.Assert(report.Suite, qt.Equals, "ptah-provider-conformance")
		})
	}
}

// The fixture file's live.in_process_locks takes the lock from two sessions
// of one process. The fixture engine is a database file that a second
// process opens while the first holds a session of it, so the lock check
// fails: the mode is for an engine one process holds at a time, and the suite
// checks that it is one before it skips the second process.
func TestConformanceCommandInProcessLocks_FailurePath(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	command := buildConformanceCommand(c)
	fixtures := filepath.Join(c.TempDir(), "fixtures.json")
	c.Assert(os.WriteFile(fixtures, []byte(`{"live":{"in_process_locks":true}}`), 0o600), qt.IsNil)
	run := exec.CommandContext(c.Context(), command, "-json", "-executable", binary, "-provider-id", "example.org/fixture",
		"-require", provider.InspectFeature, "-fixtures", fixtures)
	run.Env = append(os.Environ(), "PTAH_CONFORMANCE_ADDRESS="+fixtureDatabase(c))

	stdout, err := run.Output()

	c.Assert(run.ProcessState.ExitCode(), qt.Equals, 1, qt.Commentf("%v: %s", err, stdout))
	var report conformance.Report
	c.Assert(json.Unmarshal(stdout, &report), qt.IsNil)
	c.Assert(report.Failures(), qt.DeepEquals, []conformance.Result{{ID: "live.locks", Status: conformance.Failed,
		Detail: "a second process opened the database while a session of the first held it; Live.InProcessLocks is for an engine whose database one process holds at a time"}})
}

// The command starts the provider with the arguments and in the working
// directory it is given, as a manifest entry would. The sdk-address-base
// program refuses to start without the configuration file its --config names,
// relative to its working directory, so the start is the measurement: it
// passes in the directory that holds the file and fails in the test's own.
func TestConformanceCommandLaunchesWithArgumentsAndAWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-address-base")
	command := buildConformanceCommand(c)
	working := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(working, "provider.conf"), []byte("conformance\n"), 0o600), qt.IsNil)
	t.Chdir(c.TempDir())
	for _, test := range []struct {
		name   string
		launch []string
		want   conformance.Status
	}{
		{name: "in the directory that holds the configuration", launch: []string{"-arg", "--config", "-arg", "provider.conf", "-working-directory", working}, want: conformance.Passed},
		{name: "in the test's working directory", launch: []string{"-arg", "--config", "-arg", "provider.conf"}, want: conformance.Failed},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			arguments := append([]string{"-json", "-executable", binary, "-provider-id", "example.org/fixture", "-require", provider.InspectFeature}, test.launch...)
			run := exec.CommandContext(c.Context(), command, arguments...)

			stdout, err := run.Output()

			var report conformance.Report
			c.Assert(json.Unmarshal(stdout, &report), qt.IsNil, qt.Commentf("%v: %s", err, stdout))
			c.Assert(report.Results[0].ID, qt.Equals, "bootstrap.start")
			c.Assert(report.Results[0].Status, qt.Equals, test.want, qt.Commentf("%s", report.Results[0].Detail))
		})
	}
}

// fixtureArguments are the command's arguments for the fixture provider's
// program and a fixture file of content.
func fixtureArguments(c *qt.C, program, content string) []string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "fixtures.json")
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return []string{"-json", "-executable", buildFixture(c, program), "-provider-id", "example.org/fixture", "-require", provider.InspectFeature, "-fixtures", path}
}

// liveReport runs the command with a live database of its own, and returns
// its exit code and report.
func liveReport(c *qt.C, run *exec.Cmd) (int, *conformance.Report) {
	c.Helper()
	run.Env = append(os.Environ(), "PTAH_CONFORMANCE_ADDRESS="+fixtureDatabase(c))
	stdout, err := run.Output()
	var report conformance.Report
	c.Assert(json.Unmarshal(stdout, &report), qt.IsNil, qt.Commentf("%v: %s", err, stdout))
	return run.ProcessState.ExitCode(), &report
}

// The fixture file states the reply of a call and a table after a change,
// and the command compares both.
func TestConformanceCommandExpectations(t *testing.T) {
	c := qt.New(t)
	command := buildConformanceCommand(c)
	const create = `{"changes":[{"id":"create","object":{"kind":"table","name":"items"},"createTable":{"columns":[{"name":"id","type":"INTEGER","primaryKey":true}]}}]}`
	fixtures := func(engine, column string) string {
		return `{"calls":[{"name":"create","method":"Render","request":{"engine":"fixture",` + strings.TrimPrefix(create, "{") +
			`,"reply":{"complete":true,"units":[{"changeId":"create","sql":"CREATE TABLE \"items\" (\"id\" ` + engine + ` NOT NULL PRIMARY KEY);"}]}}],` +
			`"live":{"changes":[{"name":"items","apply":{"render":` + create + `},` +
			`"revert":{"render":{"changes":[{"id":"drop","object":{"kind":"table","name":"items"},"dropTable":{}}]}},` +
			`"tables":[{"identity":{"engine":"fixture","kind":"table","name":"items"},"normalizedIdentity":{"engine":"fixture","kind":"table","name":"items"},` +
			`"columns":[{"name":"id","type":"` + column + `","primaryKey":true}]}]}]}}`
	}
	for _, test := range []struct {
		name, content string
		exit          int
		want          []conformance.Result
	}{
		{name: "both met", content: fixtures("INTEGER", "INTEGER")},
		{name: "neither met", content: fixtures("TEXT", "TEXT"), exit: 1, want: []conformance.Result{
			{ID: "calls.create", Status: conformance.Failed, Detail: `the reply is not the expected one: units[0].sql is ` +
				`"CREATE TABLE \"items\" (\"id\" INTEGER NOT NULL PRIMARY KEY);", not "CREATE TABLE \"items\" (\"id\" TEXT NOT NULL PRIMARY KEY);"`},
			{ID: "live.changes.items", Status: conformance.Failed, Detail: `after the change, table "items" is not the expected one: columns[0].type is "INTEGER", not "TEXT"`}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			arguments := fixtureArguments(c, "provider", test.content)
			exit, report := liveReport(c, exec.CommandContext(c.Context(), command, arguments...))
			c.Assert(report.Failures(), qt.DeepEquals, test.want)
			c.Assert(exit, qt.Equals, test.exit)
		})
	}
}

// The fixture file names session-bound reads without a session ID, which the
// command fills in for the session it opens: in the request, or in its scope.
func TestConformanceCommandLiveCalls(t *testing.T) {
	c := qt.New(t)
	command := buildConformanceCommand(c)

	arguments := fixtureArguments(c, "devdb", `{"live":{"calls":[
		{"name":"objects","method":"ListDevObjects","request":{}},
		{"name":"history","method":"ReadHistory","request":{"scope":{"table":"revisions","format":"NATIVE"},"maxRevisions":10}},
		{"name":"select","method":"RunStatement","request":{"requestId":"select","sql":"SELECT 1","access":"READ_ONLY","maxRows":1}},
		{"name":"broken","method":"RunStatement","request":{"requestId":"broken","sql":"SELECT 1","access":"READ_ONLY","maxRows":1},"refused":true}
	]}}`)

	exit, report := liveReport(c, exec.CommandContext(c.Context(), command, arguments...))

	c.Assert(exit, qt.Equals, 1)
	calls := slices.DeleteFunc(slices.Clone(report.Results), func(result conformance.Result) bool { return !strings.HasPrefix(result.ID, "live.calls") })
	c.Assert(calls, qt.DeepEquals, []conformance.Result{
		{ID: "live.calls.objects", Status: conformance.Passed},
		{ID: "live.calls.history", Status: conformance.Passed},
		{ID: "live.calls.select", Status: conformance.Passed},
		{ID: "live.calls.broken", Status: conformance.Failed, Detail: "RunStatement answered a request it must refuse"},
	})
}

// exercisedDetail runs the suite and returns what it names as not put to use.
func exercisedDetail(c *qt.C, config conformance.Config) string {
	c.Helper()
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	position := slices.IndexFunc(report.Results, func(result conformance.Result) bool { return result.ID == "services.exercised" })
	return report.Results[position].Detail
}

// A read that covers the owners of a database completely used
// schema.common-access, although the database holds nothing to own.
func TestConformanceCountsACompleteReadOfNoOwner(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "common-objects")
	target := conformance.ExecutableWith(binary, digestOf(c, binary), conformance.Launch{Environment: []string{"FIXTURE_VIEW_OWNER=ada"}})

	detail := exercisedDetail(c, conformance.Config{Target: target, ProviderID: "example.org/fixture", RequiredFeatures: fixtureRequiredFeatures(),
		Live: &conformance.Live{Address: fixtureDatabase(c)}})

	c.Assert(detail, qt.Contains, "PrepareCommonObjects received no request but an empty one")
	c.Assert(detail, qt.Not(qt.Contains), provider.CommonAccessFeature)
}

// A typed argument of a live call uses sessions.typed-arguments, which has no
// RPC of its own and no target_features to name it.
func TestConformanceCommandCountsATypedArgumentAsUsed(t *testing.T) {
	c := qt.New(t)
	command := buildConformanceCommand(c)
	for _, test := range []struct {
		name, arguments string
		unused          int
	}{
		{name: "a call that binds one", arguments: `,"typedArguments":[{"type":{"scalar":"INT64"},"value":{"int64Value":"1"}}]`},
		{name: "a call that binds none", unused: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			arguments := fixtureArguments(c, "typed-arguments", `{"live":{"calls":[{"name":"select","method":"RunStatement",`+
				`"request":{"requestId":"select","sql":"SELECT 1","access":"READ_ONLY","maxRows":1`+test.arguments+`}}]}}`)

			_, report := liveReport(c, exec.CommandContext(c.Context(), command, arguments...))

			c.Assert(report.Results, qt.Contains, conformance.Result{ID: "live.calls.select", Status: conformance.Passed})
			position := slices.IndexFunc(report.Results, func(result conformance.Result) bool { return result.ID == "services.exercised" })
			c.Assert(strings.Count(report.Results[position].Detail, provider.TypedArgumentsFeature), qt.Equals, test.unused)
		})
	}
}

func TestConformanceCommandInvalidInput_FailurePath(t *testing.T) {
	c := qt.New(t)
	command := buildConformanceCommand(c)
	for _, tc := range []struct {
		name, fixture, want string
		args                []string
	}{
		{"stray", "{}", "true", []string{"-json", "true", "-require", "unknown"}},
		{"subcommand", "{}", "models", []string{"models"}},
		{"trailing", "{} {}", "trailing", nil},
		{"both", `{"live":{"changes":[{"name":"bad","apply":{"render":{},"units":[{}]}}]}}`, "render and units", nil},
		{"reply of another message", `{"calls":[{"name":"bad","method":"Render","request":{},"reply":{"tables":[]}}]}`, "decode the Render reply", nil},
		{"live call without a session", `{"live":{"calls":[{"name":"bad","method":"Render","request":{}}]}}`, "a RenderRequest is not bound to a session; put it in the offline calls", nil},
		{"live call with a session ID", `{"live":{"calls":[{"name":"bad","method":"ReadHistory","request":{"scope":{"sessionId":"s"}}}]}}`, "states a session ID", nil},
		{"refused with a reply", `{"calls":[{"name":"bad","method":"Render","request":{},"refused":true,"reply":{}}]}`, "expects both a refusal and a reply", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(c.TempDir(), "fixtures.json")
			c.Assert(os.WriteFile(path, []byte(tc.fixture), 0o600), qt.IsNil)
			args := append([]string{"-executable", command, "-provider-id", "example.org/fixture", "-fixtures", path}, tc.args...)
			run := exec.CommandContext(c.Context(), command, args...)
			out, err := run.CombinedOutput()
			c.Assert(err, qt.IsNotNil)
			c.Assert(run.ProcessState.ExitCode(), qt.Equals, 2, qt.Commentf("%s", out))
			c.Assert(string(out), qt.Contains, tc.want)
		})
	}
}

// A provider that panics where it must refuse ends its process. The report
// names the call that ended it, and a later check says that it was gone.
func TestConformanceTellsACrashFromARefusal_FailurePath(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	config := fixtureConformance(c, binary)
	config.Target = conformance.ExecutableWith(binary, digestOf(c, binary), conformance.Launch{Environment: []string{"FIXTURE_CRASH_ON_REFUSAL=render"}})

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	details := make(map[string]string)
	for _, result := range report.Failures() {
		details[result.ID] = result.Detail
	}
	c.Assert(details["calls.render-nullable-key"], qt.Equals, "Render failed where it must refuse: the provider's process ended during the call\n"+
		"Render failed under a host that lists no two-way feature: the provider's process ended during the call")
	c.Assert(details["live.inspect"], qt.Contains, "the provider's process had already ended before the call")
	c.Assert(details["calls.render-create"], qt.Equals, "")
}

// The same holds for a live unit the database refuses: the crash is in the
// detail of the call that ended the process.
func TestConformanceNamesACrashOnARefusedUnit_FailurePath(t *testing.T) {
	c := qt.New(t)
	binary := buildFixture(c, "provider")
	config := fixtureConformance(c, binary)
	config.Target = conformance.ExecutableWith(binary, digestOf(c, binary), conformance.Launch{Environment: []string{"FIXTURE_CRASH_ON_REFUSAL=execute"}})
	config.Live.Refused = []*protocol.Unit{{ChangeId: "missing", Body: &protocol.Unit_Sql{Sql: `DROP TABLE "missing";`}}}

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failures(), qt.HasLen, 1, qt.Commentf("%v", report.Err()))
	c.Assert(report.Failures()[0].ID, qt.Equals, "live.refused")
	c.Assert(report.Failures()[0].Detail, qt.Contains, "refused unit 0 has no confirmed outcome: Execute refused: the provider's process ended during the call\n")
}

func TestConformanceRejectsStaleSession_FailurePath(t *testing.T) {
	c := qt.New(t)
	config := fixtureConformance(c, buildFixture(c, "provider"))
	config.Live.Address += "?fault=serve-stale"
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failures(), qt.HasLen, 1, qt.Commentf("%v", report.Err()))
	c.Assert(report.Failures()[0].ID, qt.Equals, "live.restart")
}
