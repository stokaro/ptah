//go:build integration

package providercli_test

import (
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // registers the "sqlite" driver the test seeds each app.db with

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/internal/providerconfig"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/testutils"
)

// twoDirectories is a project directory, where Ptah runs, and a provider
// directory, which a manifest entry may start the provider in. Each holds a
// fixture.conf and an app.db whose one table is named for the directory, so
// the file a provider reads or opens says which directory it resolved against.
type twoDirectories struct{ project, provider, manifest, pid string }

func newTwoDirectories(c *qt.C) twoDirectories {
	c.Helper()
	root := c.TempDir()
	layout := twoDirectories{project: filepath.Join(root, "project"), provider: filepath.Join(root, "provider"),
		manifest: filepath.Join(root, "providers.json"), pid: filepath.Join(root, "provider.pid")}
	for _, directory := range []string{layout.project, layout.provider} {
		name := filepath.Base(directory)
		c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(directory, "fixture.conf"), []byte(name+"-configuration\n"), 0o600), qt.IsNil)
		db, err := sql.Open("sqlite", filepath.Join(directory, "app.db"))
		c.Assert(err, qt.IsNil)
		_, err = db.ExecContext(c.Context(), `CREATE TABLE "`+name+`_items" ("id" INTEGER NOT NULL PRIMARY KEY)`)
		c.Assert(err, qt.IsNil)
		c.Assert(db.Close(), qt.IsNil)
	}
	return layout
}

// selectProvider writes the manifest with spec as its one entry, serving the
// fixture engine, and has the provider record its process ID.
func (l twoDirectories) selectProvider(c *qt.C, spec providerhost.Spec) {
	c.Helper()
	spec.Environment = append(slices.Clone(spec.Environment), "PTAH_FIXTURE_PID_FILE="+l.pid)
	manifest, err := json.Marshal(providerconfig.Configuration{FormatVersion: providerconfig.FormatVersion,
		Providers: []providerconfig.Installation{{Spec: spec, Engines: []providerconfig.Engine{{ID: "fixture"}}}}})
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(l.manifest, manifest, 0o600), qt.IsNil)
}

func (l twoDirectories) assertStopped(c *qt.C) {
	c.Helper()
	data, err := os.ReadFile(l.pid)
	c.Assert(err, qt.IsNil)
	pid, err := strconv.Atoi(string(data))
	c.Assert(err, qt.IsNil)
	c.Assert(awaitProviderCLI(c.Context(), func() bool { return !testutils.ProcessRunning(pid) }), qt.IsNil)
}

// workingDirectorySpec is the working-directory fixture as a manifest entry
// that passes it its configuration file and starts it in the provider
// directory. The fixture is built before the test changes directory, because
// the build reads the module from the working directory.
func workingDirectorySpec(c *qt.C, layout twoDirectories) providerhost.Spec {
	c.Helper()
	spec := fixtureSpec(c, "working-directory")
	spec.Args = []string{"--config", "fixture.conf"}
	spec.WorkingDirectory = layout.provider
	return spec
}

// TestProviderManifestStartsTheProviderInItsWorkingDirectory runs ptah in the
// project directory with a manifest entry that starts the provider in the
// provider directory. The provider reads the fixture.conf its arguments name
// from its own directory, and the relative address fixture://./app.db still opens
// the project's database.
func TestProviderManifestStartsTheProviderInItsWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	layout := newTwoDirectories(c)
	spec := workingDirectorySpec(c, layout)
	layout.selectProvider(c, spec)
	t.Chdir(layout.project)

	out, stderr, code := executeProviderCLI(c.Context(), []string{"schema", "inspect", "--provider-config", layout.manifest,
		"--db-url", "fixture://./app.db", "--format", "json"})
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(out, qt.Contains, "project_items")
	c.Assert(out, qt.Not(qt.Contains), "provider_items")
	layout.assertStopped(c)

	out, stderr, code = executeProviderCLI(c.Context(), []string{"providers", "check", "--provider-config", layout.manifest,
		"--provider-engine", "fixture", "--json"})
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	var report struct {
		Args             []string              `json:"args"`
		WorkingDirectory string                `json:"working_directory"`
		Provider         providerhost.Metadata `json:"provider"`
	}
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Args, qt.DeepEquals, []string{"--config", "fixture.conf"})
	c.Assert(report.WorkingDirectory, qt.Equals, layout.provider)
	c.Assert(report.Provider.SemanticIdentity, qt.Matches, `.*-provider-configuration`)
	c.Assert(report.Provider.Features, qt.Contains, "database.address-base-directory")
	layout.assertStopped(c)

	out, stderr, code = executeProviderCLI(c.Context(), []string{"providers", "check", "--provider-config", layout.manifest,
		"--provider-engine", "fixture"})
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(out, qt.Contains, "("+spec.Executable+", args: --config fixture.conf, working directory: "+layout.provider+")")
	layout.assertStopped(c)
}

// TestProviderResolvesAndOpensOneDatabaseFromItsWorkingDirectory starts the
// provider in the provider directory through the host. The database context
// resolved for fixture://./app.db, as planning resolves one, and the session a
// connection to the same address opens later name the same file: the
// project's.
func TestProviderResolvesAndOpensOneDatabaseFromItsWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	layout := newTwoDirectories(c)
	spec := workingDirectorySpec(c, layout)
	t.Chdir(layout.project)
	host, err := providerhost.Start(c.Context(), spec)
	c.Assert(err, qt.IsNil)
	c.Cleanup(host.Close)
	runtime, err := engine.New(host.Provider())
	c.Assert(err, qt.IsNil)

	resolved, err := runtime.ResolveDatabaseContext(c.Context(), schemaext.DatabaseContextRequest{Target: "fixture", Address: "fixture://./app.db"})
	c.Assert(err, qt.IsNil)
	c.Assert(resolved.Database, qt.Equals, filepath.Join(layout.project, "app.db"))

	observed, err := connectTransactionAddress(c, host, "fixture://./app.db").Reader().ReadSchema()
	c.Assert(err, qt.IsNil)
	c.Assert(observed.DatabasePath, qt.Equals, resolved.Database)
	c.Assert(tableNames(observed.Tables), qt.DeepEquals, []string{"project_items"})
}

// TestProviderManifestWorkingDirectoryRequiresTheAddressBaseFeature gives the
// base fixture, which does not list database.address-base-directory, a
// working directory. Ptah refuses it once the provider has described itself,
// before any address reaches it, so the database file is never created.
func TestProviderManifestWorkingDirectoryRequiresTheAddressBaseFeature(t *testing.T) {
	c := qt.New(t)
	layout := newTwoDirectories(c)
	spec := fixtureSpec(c, "provider")
	spec.WorkingDirectory = layout.provider
	layout.selectProvider(c, spec)
	database := filepath.Join(layout.project, "new.db")
	address := (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(database), "/")}).String()

	_, stderr, code := executeProviderCLI(c.Context(), []string{"schema", "inspect", "--provider-config", layout.manifest,
		"--db-url", address, "--format", "json"})
	c.Assert(code, qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "does not list database.address-base-directory, so it cannot start in a working directory of its own")
	layout.assertStopped(c)
	_, err := os.Stat(database)
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}

// TestProviderManifestRefusesAMissingWorkingDirectory names a working
// directory that does not exist. The check refuses it with its own diagnostic
// before the provider starts, as it refuses a missing executable.
func TestProviderManifestRefusesAMissingWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	layout := newTwoDirectories(c)
	spec := workingDirectorySpec(c, layout)
	spec.WorkingDirectory = filepath.Join(layout.provider, "absent")
	layout.selectProvider(c, spec)

	out, _, code := executeProviderCLI(c.Context(), []string{"providers", "check", "--provider-config", layout.manifest,
		"--provider-engine", "fixture", "--json"})
	c.Assert(code, qt.Not(qt.Equals), 0)
	var report struct {
		Status     string `json:"status"`
		Diagnostic struct {
			Code string `json:"code"`
		} `json:"diagnostic"`
	}
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Status, qt.Equals, "failed")
	c.Assert(report.Diagnostic.Code, qt.Equals, "provider_working_directory_missing")
	_, err := os.Stat(layout.pid)
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}

func tableNames(tables []catalog.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.Name)
	}
	return names
}
