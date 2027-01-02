package migrationsdrift_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// stallingTarget is the URL of a PostgreSQL target whose server accepts the
// connection and never answers, so a run reporting it waits until it is
// canceled. cancel runs once the client has sent its first message, which is
// after the run has reported every target before this one, and while the
// client waits for the answer.
func stallingTarget(c *qt.C, cancel context.CancelFunc) string {
	c.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		// The startup or SSL request begins with its length and a version
		// code, eight bytes in all.
		_, _ = io.ReadFull(conn, make([]byte, 8))
		cancel()
		// The client closes its end when the cancel reaches it.
		_, _ = io.Copy(io.Discard, conn)
		_ = conn.Close()
	}()
	c.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return "postgres://drift:drift@" + listener.Addr().String() + "/app?sslmode=disable"
}

// runCanceled runs the report with ctx, which the test cancels, and returns
// both streams and the exit status.
func runCanceled(c *qt.C, ctx context.Context, args ...string) (stdout, stderr string, code int) {
	c.Helper()
	cmd := root.NewRootCommand()
	var out, diagnostics bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&diagnostics)
	code = root.RunContext(ctx, cmd, args...)
	return out.String(), diagnostics.String(), code
}

// A JSON run the operator stops prints the targets it finished, with the
// reason it stopped as the document's error, and tries no target after the
// one it was reporting. Without that, the reports of the finished targets are
// lost and the run prints only the failure.
func TestMigrationsDrift_FailurePathPrintsTheTargetsItFinishedWhenCanceled(t *testing.T) {
	c := qt.New(t)
	first, last := newTarget(c, "1"), newTarget(c, "1")
	ctx, cancel := context.WithCancel(context.Background())
	c.Cleanup(cancel)
	path := forEachProject(c, first.shadowURL, first.url, stallingTarget(c, cancel), last.url)

	stdout, stderr, code := runCanceled(c, ctx, "migrations", "drift", "--format=json", "--config", path, "--env", "tenants",
		"--migrations-dir", first.dir)

	c.Assert(code, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	var got migrationsdrift.TargetsDocument
	c.Assert(json.Unmarshal([]byte(stdout), &got), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(got.Env, qt.Equals, "tenants")
	c.Assert(got.Targets, qt.HasLen, 1)
	c.Assert(summarize(c, got.Targets[0]), qt.DeepEquals,
		targetSummary{Instance: 1, URL: first.url, Outcome: migrator.DriftClean, Pending: []string{"2"}})
	c.Assert(got.Error, qt.IsNotNil)
	c.Assert(got.Error.Message, qt.Matches, `(?s)error connecting to database: .*context canceled.*`)
}

// Each line a target writes to standard error begins with the target's
// heading, so a warning that comes once per target says which database it is
// about. The integrity override is such a warning: each target verifies the
// directory it replays.
func TestMigrationsDrift_HappyPathNamesTheTargetOfEachDiagnostic(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR", "1")
	first, second := newTarget(c, "1"), newTarget(c, "1")
	_, err := migratesum.WriteWithFormat(first.dir, migrationfile.DirFormatPtah)
	c.Assert(err, qt.IsNil)
	first.write(c, "0000000002_users_email.up.sql", "-- the index\n"+driftMigrations["0000000002_users_email.up.sql"])
	path := forEachProject(c, first.shadowURL, first.url, second.url)

	stdout, stderr, code := run(c, "migrations", "drift", "--format=json", "--config", path, "--env", "tenants",
		"--migrations-dir", first.dir)

	c.Assert(code, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stderr, qt.Equals, unverifiedWarning(`Instance 1 of env "tenants": `+first.url+": ")+
		unverifiedWarning(`Instance 2 of env "tenants": `+second.url+": "))
}

// unverifiedWarning is the warning a target whose directory fails its sum
// check writes under PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR, each line starting
// with prefix.
func unverifiedWarning(prefix string) string {
	return prefix + "warning: PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR is set; ptah.sum verification was SKIPPED and " +
		"this run is executing migration SQL that no reviewed checksum covers:\n" +
		prefix + "migration directory does not match ptah.sum:\n" +
		prefix + "  changed: 0000000002_users_email.up.sql\n"
}

// A selector that matched on one target took effect there, so the run does
// not warn about it, though another target holds nothing it names.
func TestMigrationsDrift_HappyPathKeepsQuietOfASelectorOneTargetMatched(t *testing.T) {
	c := qt.New(t)
	first := newTarget(c, "1", "CREATE TABLE scratch (id INTEGER PRIMARY KEY)")
	second := newTarget(c, "1")
	path := forEachProject(c, first.shadowURL, first.url, second.url)

	_, summaries, code := targetsReport(c, path, "--migrations-dir", first.dir, "--exclude", "scratch")

	c.Assert(code, qt.Equals, 0)
	c.Assert(summaries, qt.DeepEquals, []targetSummary{
		{Instance: 1, URL: first.url, Outcome: migrator.DriftClean, Pending: []string{"2"}},
		{Instance: 2, URL: second.url, Outcome: migrator.DriftClean, Pending: []string{"2"}},
	})
}

// A selector no target matched took effect nowhere: the run warns about it
// once, after the last target, rather than once for each target.
func TestMigrationsDrift_HappyPathWarnsOnceOfASelectorNoTargetMatched(t *testing.T) {
	c := qt.New(t)
	first, second := newTarget(c, "1"), newTarget(c, "1")
	path := forEachProject(c, first.shadowURL, first.url, second.url)

	stdout, stderr, code := run(c, "migrations", "drift", "--config", path, "--env", "tenants",
		"--migrations-dir", first.dir, "--exclude", "nothing_here")

	c.Assert(code, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stderr, qt.Equals, `Warning: the --exclude selection matched no objects on any target: "nothing_here".`+"\n")
	c.Assert(stdout, qt.Matches, `(?s).*\nSummary: 2 targets: 2 without drift, 0 with drift, 0 not compared\.\n`)
}
