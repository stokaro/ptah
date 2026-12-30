//go:build integration

package providercli_test

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providercatalog"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/providerinstall"
	"ptah.run/internal/providerrelease"
	"ptah.run/internal/testutils"
)

func executableDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func trustedExecutable(c *qt.C, path, providerID string) providerhost.Spec {
	c.Helper()
	data, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	return providerhost.Spec{Executable: path, ProviderID: providerID, SHA256: executableDigest(data)}
}

func fixtureReleaseSpec(c *qt.C, name string, release testutils.FixtureRelease) providerhost.Spec {
	c.Helper()
	return trustedExecutable(c, testutils.BuildFixtureProviderRelease(c, name, release), "example.org/fixture")
}

func fixtureSpec(c *qt.C, command string, environment ...string) providerhost.Spec {
	c.Helper()
	spec := fixtureReleaseSpec(c, command, testutils.FixtureRelease{})
	spec.Environment = environment
	return spec
}

func sqliteStrings(c *qt.C, path, query string, args ...any) []string {
	c.Helper()
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(), query, args...)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var values []string
	for rows.Next() {
		var value string
		c.Assert(rows.Scan(&value), qt.IsNil)
		values = append(values, value)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return values
}

func tables(c *qt.C, path string) []string {
	c.Helper()
	return sqliteStrings(c, path, `SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY name`)
}

func sqliteColumns(c *qt.C, path, table string) []string {
	c.Helper()
	return sqliteStrings(c, path, "SELECT name FROM pragma_table_info(?) ORDER BY cid", table)
}

func assertProcessStopped(c *qt.C, pidFile string) {
	c.Helper()
	data, err := os.ReadFile(pidFile)
	c.Assert(err, qt.IsNil)
	pid, err := strconv.Atoi(string(data))
	c.Assert(err, qt.IsNil)
	c.Assert(awaitProviderCLI(c.Context(), func() bool { return !testutils.ProcessRunning(pid) }), qt.IsNil)
}

// installOfficial installs a fixture in a fresh store with the official
// provider's executable name, platform directory and digest record.
func installOfficial(c *qt.C, engine, fixture string) {
	c.Helper()
	// The build runs the go command, which reads HOME, so it comes before the
	// user cache moves to an empty directory.
	binary, err := os.ReadFile(testutils.BuildFixtureProvider(c, fixture))
	c.Assert(err, qt.IsNil)
	isolateStore(c)
	entry, found := providercatalog.Lookup(engine)
	c.Assert(found, qt.IsTrue)
	store, err := providerinstall.DefaultRoot()
	c.Assert(err, qt.IsNil)
	platform := providerrelease.Running()
	executable := "ptah-plugin-" + engine + testutils.ExecutableSuffix
	dir := providerinstall.Dir(store, entry.ProviderID, "0.1.0", platform)
	c.Assert(os.MkdirAll(dir, 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, executable), binary, 0o700), qt.IsNil) // #nosec G306 G703 -- a store under the test's own temporary directory, executable by its owner
	c.Assert(providerinstall.WriteRecord(store, platform, providerinstall.Record{
		Schema: providerinstall.RecordSchema, ProviderID: entry.ProviderID, Version: "0.1.0",
		MinContract: providerrelease.HostContract(), Engines: []string{engine}, SHA256: executableDigest(binary),
		Executable: "0.1.0/" + platform.OS + "_" + platform.Arch + "/" + executable,
	}), qt.IsNil)
}
