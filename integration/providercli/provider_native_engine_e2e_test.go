//go:build integration

package providercli_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerconfig"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/testutils"
)

// docfixCLI runs the native CLI against the docfix fixture: an engine with no
// table and no SQL, whose store is a local file and whose migrations are
// files of its own format. Its address is a seed list net/url refuses, so
// every command proves that the host finds the owner of the address by its
// scheme.
type docfixCLI struct {
	dir, manifestPath, pidPath, storePath string
}

// docfixSchemaV1 and docfixSchemaV2 declare collections in top-level HCL
// blocks, each capacity a number. 1e3 is a number HCL writes with an
// exponent, which the provider reads as its exact decimal text.
const (
	docfixSchemaV1 = "collection \"orders\" {\n  capacity = 1e3\n}\n\ncollection \"app\" \"events\" {\n  capacity = 10\n}\n"
	docfixSchemaV2 = "collection \"orders\" {\n  capacity = 2000\n}\n\ncollection \"app\" \"audit\" {\n  capacity = 5\n}\n"
)

// docfixFormat is the migration format the engine declares.
const docfixFormat = "docfix.json"

// docfixUnkeptLog is the line a migration run writes once: the provider
// offers no migration metadata, so the engine keeps no migration log, and the
// run neither tries to write one nor reports entries lost.
const docfixUnkeptLog = "The docfix engine keeps no migration log, so this run records none"

// docfixUnvalidated is the line a command writes once when it plans without
// the engine's check of the declaration as a whole, which docfix, as a
// document store's provider may, does not offer.
const docfixUnvalidated = "warning: the docfix engine offers no schema validation, so nothing checked the declaration as a whole " +
	"before planning; the engine refuses an object it cannot hold only when the plan runs\n"

// docfixShapes are the two ways the fixture reports a collection: in the
// session's store, as a kind a scope selection names, and in no store, as a
// declaration names it, with its knowledge a region of the session's store
// and its group a namespace path. events is how a plan labels the collection
// app.events: by its schema, or by its path with no database.
var docfixShapes = []struct {
	name        string
	environment []string
	events      string
}{
	{name: "collections a scope selection names", events: "app.events"},
	{name: "collections no scope selection names", environment: []string{"FIXTURE_UNSELECTED=1"}, events: `[namespace=["app"]] events`},
}

// newDocfixCLI writes a manifest that starts the fixture with environment
// added to its own.
func newDocfixCLI(c *qt.C, environment ...string) docfixCLI {
	c.Helper()
	binary := testutils.BuildFixtureProvider(c, "docfix")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	digest := sha256.Sum256(data)
	dir := c.TempDir()
	f := docfixCLI{dir: dir, manifestPath: filepath.Join(dir, "providers.json"), pidPath: filepath.Join(dir, "provider.pid"), storePath: filepath.Join(dir, "store.json")}
	spec := providerhost.Spec{Executable: binary, SHA256: hex.EncodeToString(digest[:]), ProviderID: "example.com/docfix",
		Environment: append([]string{"PTAH_FIXTURE_PID_FILE=" + f.pidPath}, environment...)}
	manifest, err := json.Marshal(providerconfig.Configuration{FormatVersion: providerconfig.FormatVersion,
		Providers: []providerconfig.Installation{{Spec: spec, Engines: []providerconfig.Engine{{ID: "docfix"}}}}})
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(f.manifestPath, manifest, 0o600), qt.IsNil)
	return f
}

// address is the store's address with the credentials given, which may be
// empty: two hosts, the second an IPv6 address, and the store's path.
func (f docfixCLI) address(credentials string) string {
	return "docfix://" + credentials + "a:1,[::1]:2/?path=" + url.QueryEscape(filepath.ToSlash(f.storePath))
}

// write writes a file under the test's directory and returns its path.
func (f docfixCLI) write(c *qt.C, name, content string) string {
	c.Helper()
	path := filepath.Join(f.dir, name)
	c.Assert(os.MkdirAll(filepath.Dir(path), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// run runs one command with the manifest selected and waits for the provider
// to stop.
func (f docfixCLI) run(c *qt.C, args ...string) (stdout, stderr string, exitCode int) {
	c.Helper()
	stdout, stderr, exitCode = executeProviderCLI(c.Context(), append(slices.Clone(args), "--provider-config", f.manifestPath))
	f.assertStopped(c)
	return stdout, stderr, exitCode
}

// runWithoutProvider runs a command that starts no provider.
func (f docfixCLI) runWithoutProvider(c *qt.C, args ...string) (stdout, stderr string, exitCode int) {
	c.Helper()
	return executeProviderCLI(c.Context(), args)
}

func (f docfixCLI) success(c *qt.C, args ...string) string {
	c.Helper()
	stdout, stderr, code := f.run(c, args...)
	c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", stdout, stderr))
	return stdout
}

func (f docfixCLI) assertStopped(c *qt.C) {
	c.Helper()
	data, err := os.ReadFile(f.pidPath)
	c.Assert(err, qt.IsNil)
	pid, err := strconv.Atoi(string(data))
	c.Assert(err, qt.IsNil)
	c.Assert(awaitProviderCLI(c.Context(), func() bool { return !testutils.ProcessRunning(pid) }), qt.IsNil)
}

// apply applies the schema to the store. A change of a collection runs
// outside any transaction, so the apply runs with --tx-mode none.
func (f docfixCLI) apply(c *qt.C, schema string) {
	c.Helper()
	path := f.write(c, "apply.hcl", schema)
	f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", path, "--tx-mode", "none", "--auto-approve")
}

// docfixStore is the store file as the fixture writes it.
type docfixStore struct {
	Collections map[string]struct {
		Schema   string `json:"schema"`
		Name     string `json:"name"`
		Capacity int64  `json:"capacity"`
		Shape    string `json:"shape"`
		Instance string `json:"instance"`
	} `json:"collections"`
	Histories map[string][]struct {
		Version   string `json:"version"`
		State     string `json:"state"`
		Direction string `json:"direction"`
	} `json:"histories"`
}

// collections reads the store back: each collection as schema.name=capacity,
// or name=capacity outside a schema, sorted.
func (f docfixCLI) collections(c *qt.C) []string {
	c.Helper()
	store := f.store(c)
	var held []string
	for _, stored := range store.Collections {
		held = append(held, strings.TrimPrefix(stored.Schema+"."+stored.Name, ".")+"="+strconv.FormatInt(stored.Capacity, 10))
	}
	slices.Sort(held)
	return held
}

// revisions reads the revision history back: each revision as
// version:state:direction.
func (f docfixCLI) revisions(c *qt.C) []string {
	c.Helper()
	var held []string
	for _, revision := range f.store(c).Histories["\x00schema_migrations"] {
		held = append(held, revision.Version+":"+revision.State+":"+revision.Direction)
	}
	return held
}

func (f docfixCLI) store(c *qt.C) docfixStore {
	c.Helper()
	data, err := os.ReadFile(f.storePath)
	c.Assert(err, qt.IsNil)
	var store docfixStore
	c.Assert(json.Unmarshal(data, &store), qt.IsNil)
	return store
}

// migrationFiles lists the files of a migration directory, sorted.
func migrationFiles(c *qt.C, dir string) []string {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// TestDocfixSchemaApply_HappyPath applies a schema of collections to an engine
// without SQL, reads the store back, and plans again with no change. The
// provider converts observed values to desired ones only and offers no schema
// validation, so each plan goes without both, and says once that nothing
// checked the declaration as a whole. The read pairs each collection with its
// declaration whichever store it names the collection in.
func TestDocfixSchemaApply_HappyPath(t *testing.T) {
	for _, shape := range docfixShapes {
		t.Run(shape.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c, shape.environment...)
			schema := f.write(c, "schema.hcl", docfixSchemaV1)

			planned, plannedErr, code := f.run(c, "schema", "plan", "--db-url", f.address(""), "--schema-file", schema, "--dry-run")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", planned, plannedErr))
			c.Assert(strings.Count(plannedErr, docfixUnvalidated), qt.Equals, 1)
			applied, appliedErr, code := f.run(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--auto-approve")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", applied, appliedErr))
			c.Assert(strings.Count(appliedErr, docfixUnvalidated), qt.Equals, 1)

			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
			replanned := f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")
			c.Assert(replanned, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// TestDocfixMigrations_HappyPath generates a migration in the engine's own
// format, covers it in ptah.sum, applies it, reports it, and rolls it back,
// reading the store back after each step. Generating the rollback reads each
// collection's prior state in the store the plan read, whichever store the
// read names the collection in.
func TestDocfixMigrations_HappyPath(t *testing.T) {
	for _, shape := range docfixShapes {
		t.Run(shape.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c, shape.environment...)
			f.apply(c, docfixSchemaV1)
			dir := filepath.Join(f.dir, "migrations")
			schema := f.write(c, "schema.hcl", docfixSchemaV2)

			generated, generatedErr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "reshape")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", generated, generatedErr))
			c.Assert(strings.Count(generatedErr, docfixUnvalidated), qt.Equals, 1)

			files := migrationFiles(c, dir)
			c.Assert(files, qt.HasLen, 2)
			version, _, _ := strings.Cut(files[0], "_")
			c.Assert(files, qt.DeepEquals, []string{version + "_reshape.down." + docfixFormat, version + "_reshape.up." + docfixFormat})
			c.Assert(generated, qt.Contains, filepath.Join(dir, files[1]))
			up, err := os.ReadFile(filepath.Join(dir, files[1]))
			c.Assert(err, qt.IsNil)
			c.Assert(string(up), qt.Contains, `"format": "docfix.json/1"`)
			c.Assert(string(up), qt.Contains, `"op": "create"`)
			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})

			hashed, _, code := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", dir)
			c.Assert(code, qt.Equals, 0)
			c.Assert(hashed, qt.Contains, "2 migration file(s) hashed")
			sum, err := os.ReadFile(filepath.Join(dir, "ptah.sum"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(sum), qt.Contains, files[1]+" h1:")

			pending := f.success(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", dir)
			c.Assert(pending, qt.Contains, "Pending Migrations: 1")

			// A dry run sends the provider no unit: the store and its history stay
			// as they were.
			f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive", "--dry-run")
			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
			c.Assert(f.revisions(c), qt.HasLen, 0)

			// The address carries the password the fixture accepts, and the banner
			// shows it redacted with both hosts kept.
			applied, appliedErr, code := f.run(c, "migrations", "up", "--db-url", f.address("app:fixture@"), "--migrations-dir", dir, "--allow-destructive")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", applied, appliedErr))
			c.Assert(strings.Count(appliedErr, docfixUnkeptLog), qt.Equals, 1)
			c.Assert(applied+appliedErr, qt.Not(qt.Contains), "migration log table")
			c.Assert(applied+appliedErr, qt.Not(qt.Contains), "The migration log lost")
			c.Assert(applied, qt.Contains, "Database: docfix://app:***@a:1,[::1]:2/?path=")
			c.Assert(applied, qt.Not(qt.Contains), ":fixture@")
			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.audit=5", "orders=2000"})
			c.Assert(f.revisions(c), qt.DeepEquals, []string{version + ":APPLIED:UP"})

			status := f.success(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", dir)
			c.Assert(status, qt.Contains, "Applied Migrations: 1")
			c.Assert(status, qt.Contains, "Pending Migrations: 0")
			synced := f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")
			c.Assert(synced, qt.Contains, "Schema is synced, no changes to be made.")

			f.success(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm", "--dry-run")
			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.audit=5", "orders=2000"})
			c.Assert(f.revisions(c), qt.DeepEquals, []string{version + ":APPLIED:UP"})

			rolledBack, rolledBackErr, code := f.run(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", rolledBack, rolledBackErr))
			c.Assert(strings.Count(rolledBackErr, docfixUnkeptLog), qt.Equals, 1)
			c.Assert(rolledBack+rolledBackErr, qt.Not(qt.Contains), "migration log table")
			c.Assert(rolledBack+rolledBackErr, qt.Not(qt.Contains), "The migration log lost")
			c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
			c.Assert(f.revisions(c), qt.HasLen, 0)
		})
	}
}

// docfixDropEvents is an up file that drops app.events.
const docfixDropEvents = `{"format":"docfix.json/1","direction":"up","units":[{"schema":"app","name":"events","operation":{"op":"drop"}}]}` + "\n"

// TestDocfixMigrations_HappyPath_ADownWithNoUnits rolls back a migration
// whose down file holds no units, its author's statement that the migration
// has no rollback: the revision goes and the store keeps what the up file
// did.
func TestDocfixMigrations_HappyPath_ADownWithNoUnits(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	f.apply(c, docfixSchemaV1)
	dir := filepath.Join(f.dir, "migrations")
	f.write(c, "migrations/0000000001_drop.up.docfix.json", docfixDropEvents)
	f.write(c, "migrations/0000000001_drop.down.docfix.json", `{"format":"docfix.json/1","direction":"down","units":[]}`+"\n")
	f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")
	c.Assert(f.collections(c), qt.DeepEquals, []string{"orders=1000"})

	f.success(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm")

	c.Assert(f.collections(c), qt.DeepEquals, []string{"orders=1000"})
	c.Assert(f.revisions(c), qt.HasLen, 0)
}

// TestDocfixMigrationSum_HappyPath_ALeftoverCopy adds a merge tool's copy of a
// native migration file after ptah.sum covered the directory. The hash, which
// knows no engine, and the run read the copy as the same leftover: the sum
// still holds, the run applies the migration, and the hash writes the same
// sum again.
func TestDocfixMigrationSum_HappyPath_ALeftoverCopy(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	f.apply(c, docfixSchemaV1)
	dir := filepath.Join(f.dir, "migrations")
	f.write(c, "migrations/0000000001_drop.up.docfix.json", docfixDropEvents)
	f.write(c, "migrations/0000000001_drop.down.docfix.json", `{"format":"docfix.json/1","direction":"down","units":[]}`+"\n")
	_, _, code := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", dir)
	c.Assert(code, qt.Equals, 0)
	hashed, err := os.ReadFile(filepath.Join(dir, "ptah.sum"))
	c.Assert(err, qt.IsNil)
	f.write(c, "migrations/0000000001_drop.up.docfix.json.orig", `{"format":"docfix.json/1","direction":"up","units":[]}`+"\n")

	f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")
	_, _, rehashCode := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", dir)

	c.Assert(f.collections(c), qt.DeepEquals, []string{"orders=1000"})
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:APPLIED:UP"})
	c.Assert(rehashCode, qt.Equals, 0)
	rehashed, err := os.ReadFile(filepath.Join(dir, "ptah.sum"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(rehashed), qt.Equals, string(hashed))
}

// TestDocfixMigrationSum_FailurePath_ANearMiss adds a file with no direction
// before the engine's format beside a migration of that format after ptah.sum
// covered the directory. The hash and the validation, which know no engine,
// refuse it by name as the run does, and the sum stays as it was.
func TestDocfixMigrationSum_FailurePath_ANearMiss(t *testing.T) {
	for _, command := range []string{"hash", "validate"} {
		t.Run(command, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c)
			dir := filepath.Join(f.dir, "migrations")
			f.write(c, "migrations/0000000001_drop.up.docfix.json", docfixDropEvents)
			_, _, hashCode := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", dir)
			c.Assert(hashCode, qt.Equals, 0)
			hashed, err := os.ReadFile(filepath.Join(dir, "ptah.sum"))
			c.Assert(err, qt.IsNil)
			f.write(c, "migrations/0000000002_more.docfix.json", docfixDropEvents)

			_, stderr, code := f.runWithoutProvider(c, "migrations", command, "--migrations-dir", dir)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(stderr, qt.Contains, "migration file no migration grammar reads: 0000000002_more.docfix.json. ")
			kept, err := os.ReadFile(filepath.Join(dir, "ptah.sum"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(kept), qt.Equals, string(hashed))
		})
	}
	t.Run("up", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		dir := filepath.Join(f.dir, "migrations")
		f.write(c, "migrations/0000000001_drop.up.docfix.json", docfixDropEvents)
		f.write(c, "migrations/0000000002_more.docfix.json", docfixDropEvents)

		_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration file no migration grammar reads: 0000000002_more.docfix.json. ")
		c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
	})
}

// TestDocfixMigrationSum_FailurePath changes one byte of a native migration
// file after ptah.sum covered it, and the directory no longer validates.
func TestDocfixMigrationSum_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	dir := filepath.Join(f.dir, "migrations")
	up := f.write(c, "migrations/0000000001_init.up.docfix.json", `{"format":"docfix.json/1","units":[]}`+"\n")
	f.write(c, "migrations/0000000001_init.down.docfix.json", `{"format":"docfix.json/1","units":[]}`+"\n")
	_, _, code := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", dir)
	c.Assert(code, qt.Equals, 0)
	c.Assert(os.WriteFile(up, []byte(`{"format":"docfix.json/1","units":[] }`+"\n"), 0o600), qt.IsNil)

	stdout, stderr, code := f.runWithoutProvider(c, "migrations", "validate", "--migrations-dir", dir)

	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stdout+stderr, qt.Contains, "changed: 0000000001_init.up.docfix.json")
}

// TestDocfixNativeEngine_FailurePath runs the refusals an engine without SQL
// meets, each by name, and the store is left as it was.
func TestDocfixNativeEngine_FailurePath(t *testing.T) {
	t.Run("a migration file of a format no engine declares", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.write(c, "migrations/0000000001_init.up.other.bin", "{}\n")

		_, stderr, code := f.run(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"))

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, `migration file of a format that is neither SQL nor declared by the selected engine: `+
			`0000000001_init.up.other.bin (format "other.bin"). The selected engine declares "docfix.json".`)
	})
	t.Run("a near miss of a migration file name", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		f.write(c, "migrations/0000000001_drop.UP.docfix.json", docfixDropEvents)

		_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"), "--allow-destructive")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration file no migration grammar reads: 0000000001_drop.UP.docfix.json. ")
		c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
	})
	t.Run("a timestamp version a run would apply", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		f.write(c, "migrations/20260101000000_drop.up.docfix.json", docfixDropEvents)

		_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"), "--allow-destructive")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration file no migration grammar reads: 20260101000000_drop.up.docfix.json. ")
		c.Assert(stderr, qt.Contains, "with a ten-digit version")
		c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
	})
	t.Run("a timestamp version a hash would cover", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.write(c, "migrations/20260101000000_drop.up.docfix.json", docfixDropEvents)

		_, stderr, code := f.runWithoutProvider(c, "migrations", "hash", "--migrations-dir", filepath.Join(f.dir, "migrations"))

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration file no migration grammar reads: 20260101000000_drop.up.docfix.json. ")
		_, err := os.Stat(filepath.Join(f.dir, "migrations", "ptah.sum"))
		c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	})
	t.Run("an empty down file", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		dir := filepath.Join(f.dir, "migrations")
		f.write(c, "migrations/0000000001_drop.up.docfix.json", docfixDropEvents)
		f.write(c, "migrations/0000000001_drop.down.docfix.json", " \n")
		f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")

		_, stderr, code := f.run(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration 1 has an empty down file (0000000001_drop.down.docfix.json)")
		c.Assert(f.collections(c), qt.DeepEquals, []string{"orders=1000"})
		c.Assert(f.revisions(c), qt.HasLen, 1)
	})
	t.Run("a native migration in an Atlas-format directory", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.write(c, "migrations/0000000001_init.up.docfix.json", "{}\n")
		f.write(c, "migrations/0000000001_init.down.docfix.json", "{}\n")

		_, stderr, code := f.run(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"), "--dir-format", "atlas")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "migration files of a format that is not SQL in an Atlas-format directory: "+
			`0000000001_init.down.docfix.json (format "docfix.json"), 0000000001_init.up.docfix.json (format "docfix.json")`)
	})
	t.Run("a native migration the data-safety gate cannot judge", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		f.write(c, "migrations/0000000001_drop.up.docfix.json",
			`{"format":"docfix.json/1","direction":"up","units":[{"schema":"app","name":"events","operation":{"op":"drop"}}]}`+"\n")
		f.write(c, "migrations/0000000001_drop.down.docfix.json",
			`{"format":"docfix.json/1","direction":"down","units":[{"schema":"app","name":"events","operation":{"op":"create","capacity":10}}]}`+"\n")

		_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"))

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "the data-safety gate reads SQL migrations and cannot judge a migration of a native format: "+
			`0000000001_drop.up.docfix.json (format "docfix.json"); review them and rerun with --allow-destructive`)
		c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
	})
	t.Run("lint on an engine that splits no SQL", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.write(c, "migrations/0000000001_init.up.sql", "CREATE TABLE t (id int);\n")
		f.write(c, "migrations/0000000001_init.down.sql", "DROP TABLE t;\n")

		_, stderr, code := f.run(c, "migrations", "lint", "--dev-url", f.address(""), "--migrations-dir", filepath.Join(f.dir, "migrations"))

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "lint reads SQL statements, and the docfix engine splits none")
	})
	t.Run("a capacity that is no number", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		schema := f.write(c, "bad.hcl", "collection \"orders\" {\n  capacity = \"many\"\n}\n")

		_, stderr, code := f.run(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, schema+`:2,3-11: collection attribute "capacity" must be a number`)
	})
	t.Run("a unit the format cannot write", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		schema := f.write(c, "unwritable.hcl", "collection \"unwritable\" {\n  capacity = 3\n}\n")
		dir := filepath.Join(f.dir, "migrations")
		c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)

		_, stderr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "boom")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, `the provider cannot write unit 1 of the up migration in format "docfix.json": `+
			"the docfix.json format reserves the collection name unwritable")
		c.Assert(migrationFiles(c, dir), qt.HasLen, 0)
	})
	t.Run("a file the provider writes empty", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		f.apply(c, docfixSchemaV1)
		schema := f.write(c, "schema.hcl", docfixSchemaV2)
		dir := filepath.Join(f.dir, "migrations")
		c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)

		_, stderr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "blank")

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, `wrote the up migration in format "docfix.json" as an empty file, which a rollback refuses as a file nobody wrote`)
		c.Assert(migrationFiles(c, dir), qt.HasLen, 0)
	})
	t.Run("the log of an engine that keeps none", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)

		_, stderr, code := f.run(c, "migrations", "log", "--db-url", f.address(""))

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "this migrator keeps no operation log: the docfix engine keeps none, "+
			"because its provider offers no migration metadata")
	})
	t.Run("a password the store refuses", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c)
		dir := filepath.Join(f.dir, "migrations")
		c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)

		stdout, stderr, code := f.run(c, "migrations", "status", "--db-url", f.address("alice:wrong-secret@"), "--migrations-dir", dir)

		c.Assert(code, qt.Not(qt.Equals), 0)
		c.Assert(stderr, qt.Contains, "provider open session failed")
		c.Assert(stdout+stderr, qt.Not(qt.Contains), "wrong-secret")
	})
}
