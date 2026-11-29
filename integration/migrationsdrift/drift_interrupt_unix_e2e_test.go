//go:build integration && unix

package migrationsdrift_test

// Unix only: the interrupt is delivered with Process.Signal, and Windows
// cannot send SIGINT or SIGTERM to another process.

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5"

	"ptah.run/internal/clirun"
)

// driftLockPollingQuery counts the sessions of one database other than the
// asking one whose last statement asked for the advisory lock without
// waiting. A report waiting on a held lock asks again and again, so its
// session shows the query; the session holding the lock took it with
// pg_advisory_lock and does not.
const driftLockPollingQuery = `
SELECT count(*) FROM pg_stat_activity
WHERE datname = $1 AND query LIKE '%pg_try_advisory_lock%' AND pid <> pg_backend_pid()`

// An interrupted drift report exits with the signal's status on both
// surfaces: 130 for SIGINT, which a CI cancel sends, and 143 for SIGTERM,
// which timeout sends. The compatibility surface narrows a failure to 1, and
// its drift verb gives 1 to drift, so without the native status there a
// pipeline reads a check that never ran as drift. Each run waits on the
// migration lock a session of the test holds, and the signal is sent once
// the server shows the report asking for that lock.
func TestMigrationsDriftE2E_FailurePathInterruptedRunExitsWithTheSignalStatus(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		sig    syscall.Signal
		want   int
	}{
		{name: "ptah-compat migrate drift, SIGINT", target: clirun.Compat, sig: syscall.SIGINT, want: 130},
		{name: "ptah-compat migrate drift, SIGTERM", target: clirun.Compat, sig: syscall.SIGTERM, want: 143},
		{name: "ptah migrations drift, SIGINT", target: clirun.Ptah, sig: syscall.SIGINT, want: 130},
		{name: "ptah migrations drift, SIGTERM", target: clirun.Ptah, sig: syscall.SIGTERM, want: 143},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			project := newCompatDriftProject(c, postgresDrift)
			url, database := project.database(c)
			project.run(c, 0, "migrate", "apply", "--url", url, "--dir", "file://migrations")
			holdDriftLock(c, url, "ptah_migrate")
			args := map[clirun.Target][]string{
				clirun.Compat: {"migrate", "drift", "--url", url, "--dev-url", project.shadow,
					"--dir", "file://migrations", "--lock-timeout", "2m"},
				clirun.Ptah: {"migrations", "drift", "--db-url", url, "--shadow-db", project.shadow,
					"--migrations-dir", filepath.Join(project.dir, "migrations"), "--revision-format", "atlas",
					"--dir-format", "atlas", "--migration-lock-timeout", "2m"},
			}[test.target]

			code, stderr := interruptedDrift(c, project, url, database, test.target, test.sig, args...)

			c.Assert(code, qt.Equals, test.want, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stderr, qt.Contains, "interrupt received")
		})
	}
}

// interruptedDrift starts target with args in the project directory and the
// drift verb enabled, waits until the server shows it asking for the lock on
// database, sends sig, and returns the exit status and what it printed on
// standard error.
func interruptedDrift(
	c *qt.C,
	project compatDriftProject,
	url, database string,
	target clirun.Target,
	sig syscall.Signal,
	args ...string,
) (int, string) {
	c.Helper()
	var stdout, stderr bytes.Buffer
	// #nosec G204 -- the program is the binary clirun.Build compiled from this module, and args come from the test.
	cmd := exec.CommandContext(c.Context(), clirun.Build(c, target), args...)
	cmd.Dir = project.dir
	cmd.Env = append(os.Environ(), "PTAH_ATLAS_MIGRATE_DRIFT=1")
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	c.Assert(cmd.Start(), qt.IsNil)
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	awaitLockPolling(c, url, database, exited)
	c.Assert(cmd.Process.Signal(sig), qt.IsNil)
	waitErr := <-exited

	exitErr, ok := errors.AsType[*exec.ExitError](waitErr)
	c.Assert(ok, qt.IsTrue, qt.Commentf("the command did not exit with a status: %v\nstdout:\n%s\nstderr:\n%s",
		waitErr, stdout.String(), stderr.String()))
	return exitErr.ExitCode(), stderr.String()
}

// awaitLockPolling polls until a session of database asks for the advisory
// lock, which a report waiting on the held lock does. A process that exits
// first fails the test.
func awaitLockPolling(c *qt.C, url, database string, exited chan error) {
	c.Helper()
	conn, err := pgx.Connect(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer func() { _ = conn.Close(c.Context()) }()
	deadline := time.After(time.Minute)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var polling int
		c.Assert(conn.QueryRow(c.Context(), driftLockPollingQuery, database).Scan(&polling), qt.IsNil)
		if polling > 0 {
			return
		}
		select {
		case err := <-exited:
			c.Fatalf("the report exited before it asked for the lock: %v", err)
		case <-deadline:
			c.Fatalf("no session of %s asked for the lock within a minute", database)
		case <-ticker.C:
		}
	}
}
