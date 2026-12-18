//go:build integration

package providercli_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/dbschema"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/readscope"
	"ptah.run/internal/testutils"
)

// notDescribedLine is the header line a document made from a read carries for
// the kind the fixture's engine declares and every read records.
const notDescribedLine = "// ptah:not-described fixture_stream reason=unsupported provenance=derived-from-target"

// notDescribedFixture is the CLI over a fixture database holding one table,
// items, served by the provider whose engine declares kind and whose every
// read records it as not described, in the form of FIXTURE_NOT_DESCRIBED. An
// empty kind declares none and lists no feature.
func notDescribedFixture(c *qt.C, kind string) providerCLI {
	c.Helper()
	spec := fixtureReleaseSpec(c, "constraints", testutils.FixtureRelease{})
	spec.Environment = append(spec.Environment, "FIXTURE_CONSTRAINT_MODE=text", "FIXTURE_NOT_DESCRIBED="+kind)
	f := newProviderCLI(c, spec)
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	_, err = db.ExecContext(c.Context(), `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY)`)
	c.Assert(err, qt.IsNil)
	return f
}

// A read records the kind its engine declares, whatever the database holds,
// and a document made from the read says so: the header of `schema inspect`
// carries the line, and its JSON lists the record among what the read does not
// describe.
func TestProviderNotDescribedKindReachesTheDocument_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		format string
		want   string
	}{
		{name: "an HCL export", format: "hcl", want: `(?s).*` + notDescribedLine + `\n.*`},
		{name: "JSON", format: "json", want: `(?s).*"kind": "fixture_stream",\s+"name": "",\s+"reason": "unsupported",\s+"provenance": "derived-from-target".*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := notDescribedFixture(c, "fixture_stream")

			stdout, stderr, code := f.run(c, c.Context(), "inspect", "--format", test.format)

			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Matches, test.want)
			c.Assert(stdout, qt.Contains, "items")
		})
	}
}

// A provider whose engine declares no kind records nothing, and the document
// names no such kind.
func TestProviderNotDescribedWithoutAKind_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := notDescribedFixture(c, "")

	stdout, stderr, code := f.run(c, c.Context(), "inspect", "--format", "hcl")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, `table "items"`)
	c.Assert(stdout, qt.Not(qt.Contains), "fixture_stream")
}

// The host reads the line back: an HCL export of the read is a schema the host
// takes, and a plan of it against the same database has nothing to change.
// A host that did not know the kind would refuse the header by name.
func TestProviderNotDescribedHeaderReadsBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := notDescribedFixture(c, "fixture_stream")
	exported, stderr, code := f.run(c, c.Context(), "inspect", "--format", "hcl")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(exported, qt.Contains, notDescribedLine)
	path := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(exported), 0o600), qt.IsNil)

	stdout, stderr, code := f.run(c, c.Context(), "apply", "--schema-file", path, "--tx-mode", "none", "--dry-run")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s%s", stdout, stderr))
	c.Assert(stdout+stderr, qt.Contains, "Schema is synced, no changes to be made.")
}

// A drift check over an exact exported schema still has to say that the
// provider's change-stream-like kind was outside its comparison.
func TestProviderNotDescribedKindAppearsInDrift(t *testing.T) {
	c := qt.New(t)
	f := notDescribedFixture(c, "fixture_stream")
	exported := f.success(c, "inspect", "--format", "hcl")
	path := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(exported), 0o600), qt.IsNil)

	stdout, stderr, code := f.run(c, c.Context(), "drift", "--schema-file", path, "--format", "json")
	var report struct {
		Drift       bool                      `json:"drift"`
		Failed      bool                      `json:"failed"`
		NotCompared []catalog.UnmodeledObject `json:"not_compared"`
	}
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(report.Drift, qt.IsFalse)
	c.Assert(report.Failed, qt.IsFalse)
	c.Assert(report.NotCompared, qt.DeepEquals, []catalog.UnmodeledObject{{
		Kind: "fixture stream", Reason: "the provider does not describe this object kind",
	}})
}

// A kind the engine declares belongs to it alone, so the host refuses one that
// is a common kind before it reads anything.
func TestProviderNotDescribedCommonKind_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := notDescribedFixture(c, "view")

	stdout, stderr, code := f.run(c, c.Context(), "inspect", "--format", "hcl")

	c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("%s", stdout))
	c.Assert(stderr, qt.Matches, `(?s).*invalid provider registration: coverage kind "view" is a common kind and cannot be an owner's.*`)
	c.Assert(stdout, qt.Not(qt.Contains), `table "items"`)
}

// snapshotReadOfNotDescribed reads the fixture database marked as a snapshot,
// as a checkpoint reads the schema its replay built, from the provider whose
// every read records fixture_stream as not described with provenance.
func snapshotReadOfNotDescribed(c *qt.C, reason, provenance string) (*catalog.Database, error) {
	c.Helper()
	spec := fixtureReleaseSpec(c, "constraints", testutils.FixtureRelease{})
	spec.Environment = append(spec.Environment, "FIXTURE_CONSTRAINT_MODE=text", "FIXTURE_NOT_DESCRIBED=fixture_stream",
		"FIXTURE_NOT_DESCRIBED_REASON="+reason, "FIXTURE_NOT_DESCRIBED_PROVENANCE="+provenance)
	f := newProviderCLI(c, spec)
	host, err := providerhost.Start(c.Context(), spec)
	c.Assert(err, qt.IsNil)
	c.Cleanup(host.Close)
	ctx, err := dbschema.WithNativeConnections(c.Context(), host.Connections())
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(ctx, f.address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(connection.Close(), qt.IsNil) })
	return dbschema.ReadSchemaWithSchemasContext(readscope.Snapshot(ctx), connection, nil)
}

// A read written as a snapshot passes a kind the provider records as one it
// cannot read when the record is derived from the target: it says the engine
// can hold such objects, not that this database holds one, as the Spanner
// provider records every change stream on every read. The read keeps the
// record, as the same read without the mark does in
// [TestProviderNotDescribedKindReachesTheDocument_HappyPath].
func TestProviderNotDescribedKindSnapshotRead_HappyPath(t *testing.T) {
	c := qt.New(t)

	observed, err := snapshotReadOfNotDescribed(c, "unsupported", "derived-from-target")

	c.Assert(err, qt.IsNil)
	record, recorded := observed.NotDescribed.Limit("fixture_stream")
	c.Assert(recorded, qt.IsTrue)
	c.Assert(record, qt.DeepEquals, coverage.Object{Kind: "fixture_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget})
	c.Assert(observed.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject{{
		Kind: "fixture stream", Reason: "the provider does not describe this object kind",
	}})
}

// A read written as a snapshot refuses a kind the provider observed in this
// database and cannot read, since the file would leave out every object of the
// kind the database holds, and a kind derived from the target that the
// provider did not inspect, since the provider did not look at a kind this
// engine can hold.
func TestProviderNotDescribedKindSnapshotRead_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, reason, provenance, wantPart string
	}{
		{name: "observed and unreadable", reason: "unsupported", provenance: "observed",
			wantPart: `the fixture_stream objects \(the provider cannot read it\)`},
		{name: "derived from the target and not inspected", reason: "not-inspected", provenance: "derived-from-target",
			wantPart: `the fixture_stream objects \(the provider did not inspect it\)`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			observed, err := snapshotReadOfNotDescribed(c, test.reason, test.provenance)

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, `(?s).*a snapshot of the database would leave out what the read could not establish: `+
				test.wantPart+`.*`)
			c.Assert(observed, qt.IsNil)
		})
	}
}

// checkpointOfNotDescribed writes a checkpoint of the fixture migration
// directory, replayed on the dev database of the provider whose every read
// records the kind fixture_stream with reason, derived from the target, and
// returns the command's diagnostics, its exit code and the written up file,
// which is empty when none was written.
func checkpointOfNotDescribed(c *qt.C, reason string) (diagnostics string, code int, written string) {
	c.Helper()
	dir := c.TempDir()
	spec := devdbSpec(c, dir)
	spec.Environment = append(spec.Environment, "FIXTURE_NOT_DESCRIBED=fixture_stream", "FIXTURE_NOT_DESCRIBED_REASON="+reason)
	f := devCLI{providerCLI: newProviderCLI(c, spec), dir: dir}
	migrations := hashedMigrations(c)
	before, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
	c.Assert(err, qt.IsNil)

	_, diagnostics, code = executeProviderCLI(c.Context(), []string{
		"migrations", "checkpoint", "--provider-config", f.manifestPath, "--shadow-db", "docker://fixture/1",
		"--migrations-dir", migrations,
	})

	f.assertStopped(c)
	after, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	for _, path := range after[len(before):] {
		data, err := os.ReadFile(path) // #nosec G304 -- the checkpoint the command wrote into the test's own directory
		c.Assert(err, qt.IsNil)
		written += string(data)
	}
	return diagnostics, code, written
}

// A checkpoint replayed on an engine whose provider cannot read a kind it can
// hold writes what the replay built and says what it leaves out: a note names
// the kind, and the file carries the not-described line a document made from
// the read carries, so a later reader of the file does not take the absence
// of such an object for a removal.
func TestProviderCheckpointReportsAKindTheProviderCannotRead_HappyPath(t *testing.T) {
	c := qt.New(t)

	diagnostics, code, written := checkpointOfNotDescribed(c, "unsupported")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(diagnostics, qt.Contains, "note: the checkpoint does not describe fixture_stream objects, which the provider "+
		"cannot read on this engine: an object of those kinds the history creates is not in the file\n")
	c.Assert(written, qt.Contains, "-- ptah:not-described fixture_stream reason=unsupported provenance=derived-from-target\n")
	c.Assert(written, qt.Contains, `CREATE TABLE "records" ("id" INTEGER);`)
}

// A checkpoint refuses a kind the provider did not inspect, derived from the
// target or not, and writes no file.
func TestProviderCheckpointReportsAKindTheProviderCannotRead_FailurePath(t *testing.T) {
	c := qt.New(t)

	diagnostics, code, written := checkpointOfNotDescribed(c, "not-inspected")

	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(diagnostics, qt.Contains, "the fixture_stream objects (the provider did not inspect it)")
	c.Assert(written, qt.Equals, "")
}

// describeCheckpoint describes the SQL file text as a schema, replayed on a
// dev database of the provider started with environment, and returns the
// description, the diagnostics, the exit code and the path the file was
// written to.
func describeCheckpoint(c *qt.C, text string, environment ...string) (described, diagnostics string, code int, path string) {
	c.Helper()
	// The command names the file by its resolved path, and on macOS the
	// temporary directory sits behind the /var symlink.
	checkpointDir, err := filepath.EvalSymlinks(c.TempDir())
	c.Assert(err, qt.IsNil)
	path = filepath.Join(checkpointDir, "checkpoint.sql")
	c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	dir := c.TempDir()
	spec := devdbSpec(c, dir)
	spec.Environment = append(spec.Environment, environment...)
	f := devCLI{providerCLI: newProviderCLI(c, spec), dir: dir}

	described, diagnostics, code = executeProviderCLI(c.Context(), []string{
		"schema", "inspect", "--provider-config", f.manifestPath, "--schema-file", path, "--dev-url", "docker://fixture/1",
		"--format", "hcl",
	})

	f.assertStopped(c)
	return described, diagnostics, code, path
}

// checkpointHeader is the line a checkpoint carries for the kind the
// fixture's provider cannot read.
const checkpointHeader = "-- ptah:not-described fixture_stream reason=unsupported provenance=derived-from-target\n"

// A later reader of the checkpoint reads its header as the file's account of
// itself: a provider whose engine declares fixture_stream takes the file,
// though none of its reads records the kind, and the document made from the
// dev replay carries the header's record. No read records the kind, so the
// same file without the header renders no such line. Without the record the
// document would say the replay read every kind, and a plan of it against a
// database would take the absence of a fixture_stream object for a removal.
func TestProviderCheckpointHeaderReadsBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	diagnostics, code, written := checkpointOfNotDescribed(c, "unsupported")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(written, qt.Contains, checkpointHeader)

	described, diagnostics, code, _ := describeCheckpoint(c, written, "FIXTURE_NOT_DESCRIBED=fixture_stream",
		"FIXTURE_NOT_DESCRIBED_READS=none")
	headless, headlessDiagnostics, headlessCode, _ := describeCheckpoint(c, strings.Replace(written, checkpointHeader, "", 1),
		"FIXTURE_NOT_DESCRIBED=fixture_stream", "FIXTURE_NOT_DESCRIBED_READS=none")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(described, qt.Contains, `table "records"`)
	c.Assert(described, qt.Contains, notDescribedLine+"\n")
	c.Assert(headlessCode, qt.Equals, 0, qt.Commentf("%s", headlessDiagnostics))
	c.Assert(headless, qt.Contains, `table "records"`)
	c.Assert(headless, qt.Not(qt.Contains), "fixture_stream")
}

// A reader that does not know the kind the header names refuses the
// checkpoint by its path rather than read it as a file that describes every
// kind, and the same file without the header is taken. Without the header read
// the refusal is gone, and a reader takes the absence of a fixture_stream
// object from the file for a removal.
func TestProviderCheckpointHeaderReadsBack_FailurePath(t *testing.T) {
	c := qt.New(t)
	diagnostics, code, written := checkpointOfNotDescribed(c, "unsupported")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(written, qt.Contains, checkpointHeader)

	refused, refusal, refusedCode, path := describeCheckpoint(c, written)
	headless, diagnostics, headlessCode, _ := describeCheckpoint(c, strings.Replace(written, checkpointHeader, "", 1))

	c.Assert(refusedCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", refused))
	c.Assert(refusal, qt.Contains, "read SQL schema file "+path+`: unknown coverage kind "fixture_stream"`)
	c.Assert(refused, qt.Equals, "")
	c.Assert(headlessCode, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(headless, qt.Contains, `table "records"`)
}
