//go:build integration

package dbtest_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// isolatedRuns are the two ways a run gives each case a database of its own:
// profiling, and a case that asks for parallel. Both drop the database the
// same way when the case ends.
var isolatedRuns = []struct {
	name     string
	profile  *dbtest.ProfileOptions
	parallel bool
}{
	{name: "profiled", profile: &dbtest.ProfileOptions{}},
	{name: "parallel", parallel: true},
}

// foreignSession connects to the database of the case whose running statement
// carries marker, names its session marker, runs statements, and stays
// connected until release closes. It is the session a test or an operator
// opens in a case's database, which PostgreSQL will not drop a database under.
func foreignSession(ctx context.Context, serverURL, marker string, statements []string, release <-chan struct{}) error {
	server, err := dbschema.ConnectToDatabase(ctx, serverURL)
	if err != nil {
		return fmt.Errorf("connect to the server: %w", err)
	}
	defer server.Close()
	database, err := caseDatabase(ctx, server, marker)
	if err != nil {
		return err
	}
	caseURL, err := withDatabase(serverURL, database)
	if err != nil {
		return err
	}
	connection, err := dbschema.ConnectToDatabase(ctx, caseURL)
	if err != nil {
		return fmt.Errorf("connect to the case database: %w", err)
	}
	defer connection.Close()
	session, err := connection.Conn(ctx)
	if err != nil {
		return fmt.Errorf("open a session: %w", err)
	}
	defer session.Close()
	for _, statement := range append([]string{"SET application_name = '" + marker + "'"}, statements...) {
		if _, err := session.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("%s: %w", statement, err)
		}
	}
	select {
	case <-release:
	case <-ctx.Done():
	}
	return nil
}

// sessionConnected waits until the session marker names is connected to the
// case's database.
func sessionConnected(marker string) string {
	return "/* " + marker + " */ " + waitFor("the session "+marker,
		`EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND application_name = '`+marker+`')`)
}

// TestRunMigrationTest_ACaseDatabaseIsDroppedWithASessionConnected keeps a
// session of the run's own role connected to the case's database while the
// run drops it. A plain DROP DATABASE refuses while another session is
// connected, and the database stays on the server; the drop ends the session
// and removes the database.
func TestRunMigrationTest_ACaseDatabaseIsDroppedWithASessionConnected(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, run := range isolatedRuns {
				t.Run(run.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)
					role, roleURL := createRole(c, serverURL, "CREATEDB")
					marker := "ptah-test-foreign-" + randomHex(c)
					release := make(chan struct{})
					foreign := background(func(ctx context.Context) error {
						return foreignSession(ctx, roleURL, marker, nil, release)
					})

					report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
						Runtime: must.Must(builtin.New()),
						DBURL:   roleURL,
						Profile: run.profile,
						Cases: []dbtest.Case{{Name: "connected", Parallel: run.parallel, Steps: []dbtest.Step{
							{Name: "create", Exec: "CREATE TABLE t (id integer)"},
							{Name: "wait for the session", Exec: sessionConnected(marker)},
							{Name: "change", Profile: true, Exec: "ALTER TABLE t ADD COLUMN x integer"},
						}}},
					})
					close(release)

					c.Assert(<-foreign, qt.IsNil)
					c.Assert(err, qt.IsNil)
					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
					c.Assert(report.Cases[0].Warnings, qt.HasLen, 0)
					c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
				})
			}
		})
	}
}

// TestRunMigrationTest_ACanceledCaseDatabaseIsDroppedWithASessionConnected is
// the run the drop failed on first: the case's statement waits on a lock a
// session in the case's database holds, the run is canceled, and the session
// is still connected when the run drops the database.
func TestRunMigrationTest_ACanceledCaseDatabaseIsDroppedWithASessionConnected(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, run := range isolatedRuns {
				t.Run(run.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)
					role, roleURL := createRole(c, serverURL, "CREATEDB")
					marker := "ptah-test-foreign-" + randomHex(c)
					waiting := "ptah-test-waiting-" + randomHex(c)
					release := make(chan struct{})
					foreign := background(func(ctx context.Context) error {
						return foreignSession(ctx, roleURL, marker,
							[]string{"BEGIN", "LOCK TABLE public.t IN ACCESS SHARE MODE"}, release)
					})
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					canceled := background(func(ctx context.Context) error {
						return cancelWhen(ctx, roleURL, waiting, "wait_event_type = 'Lock'", cancel)
					})

					_, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
						Runtime: must.Must(builtin.New()),
						DBURL:   roleURL,
						Profile: run.profile,
						Cases: []dbtest.Case{{Name: "canceled", Parallel: run.parallel, Steps: []dbtest.Step{
							{Name: "create", Exec: "CREATE TABLE t (id integer)"},
							{Name: "wait for the lock", Exec: "/* " + marker + " */ " + waitFor("the session's lock",
								`EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
									WHERE a.application_name = '`+marker+`' AND l.relation = 'public.t'::regclass AND l.granted)`)},
							{Name: "change", Profile: true, Exec: "/* " + waiting + " */ ALTER TABLE t ADD COLUMN x integer"},
						}}},
					})
					close(release)

					c.Assert(<-foreign, qt.IsNil)
					c.Assert(<-canceled, qt.IsNil)
					c.Assert(err, qt.ErrorIs, context.Canceled)
					c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
					c.Assert(observerSessionsOf(c, serverURL, role), qt.Equals, 0)
				})
			}
		})
	}
}

// TestRunMigrationTest_ACaseDatabaseThatCannotBeDroppedIsAWarning keeps a
// superuser's session connected to the case's database. The run's role may
// not end it, so the database stays; the report says which, and the case keeps
// its verdict.
func TestRunMigrationTest_ACaseDatabaseThatCannotBeDroppedIsAWarning(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, run := range isolatedRuns {
				t.Run(run.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)
					role, roleURL := createRole(c, serverURL, "CREATEDB")
					marker := "ptah-test-foreign-" + randomHex(c)
					release := make(chan struct{})
					foreign := background(func(ctx context.Context) error {
						return foreignSession(ctx, serverURL, marker, nil, release)
					})

					report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
						Runtime: must.Must(builtin.New()),
						DBURL:   roleURL,
						Profile: run.profile,
						Cases: []dbtest.Case{{Name: "kept", Parallel: run.parallel, Steps: []dbtest.Step{
							{Name: "create", Exec: "CREATE TABLE t (id integer)"},
							{Name: "wait for the session", Exec: sessionConnected(marker)},
							{Name: "change", Profile: true, Exec: "ALTER TABLE t ADD COLUMN x integer"},
						}}},
					})
					close(release)

					c.Assert(<-foreign, qt.IsNil)
					c.Assert(err, qt.IsNil)
					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
					left := scratchDatabasesOf(c, serverURL, role)
					c.Assert(left, qt.HasLen, 1)
					c.Assert(report.Cases[0].Warnings, qt.HasLen, 1)
					c.Assert(report.Cases[0].Warnings[0], qt.Contains, "drop scratch database "+left[0]+": ")
					c.Assert(report.Text(), qt.Contains, "    WARNING  drop scratch database "+left[0]+": ")
					c.Assert(report.Warnings(), qt.HasLen, 1)
				})
			}
		})
	}
}

// TestRunMigrationTest_AnUndroppedDatabaseIsNamedWhenALaterCaseFails keeps a
// superuser's session connected to the first case's database, so its drop
// fails and becomes a warning, and cancels the run during the second case. A
// run that ends in an error returns no report, so the error is the only place
// that can name the database left on the server.
func TestRunMigrationTest_AnUndroppedDatabaseIsNamedWhenALaterCaseFails(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, run := range isolatedRuns {
				t.Run(run.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)
					role, roleURL := createRole(c, serverURL, "CREATEDB")
					marker := "ptah-test-foreign-" + randomHex(c)
					waiting := "ptah-test-waiting-" + randomHex(c)
					release := make(chan struct{})
					foreign := background(func(ctx context.Context) error {
						return foreignSession(ctx, serverURL, marker, nil, release)
					})
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					canceled := background(func(ctx context.Context) error {
						return cancelWhen(ctx, roleURL, waiting, "state = 'active'", cancel)
					})

					report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
						Runtime: must.Must(builtin.New()),
						DBURL:   roleURL,
						Profile: run.profile,
						Cases: []dbtest.Case{
							{Name: "kept", Steps: []dbtest.Step{
								{Name: "create", Exec: "CREATE TABLE t (id integer)"},
								{Name: "wait for the session", Exec: sessionConnected(marker)},
								{Name: "change", Profile: true, Exec: "ALTER TABLE t ADD COLUMN x integer"},
							}},
							{Name: "canceled", Parallel: run.parallel, Steps: []dbtest.Step{
								{Name: "wait", Exec: "/* " + waiting + " */ SELECT pg_sleep(60)"},
							}},
						},
					})
					close(release)

					c.Assert(<-foreign, qt.IsNil)
					c.Assert(<-canceled, qt.IsNil)
					c.Assert(report, qt.IsNil)
					c.Assert(err, qt.ErrorIs, context.Canceled)
					left := scratchDatabasesOf(c, serverURL, role)
					c.Assert(left, qt.HasLen, 1)
					c.Assert(err.Error(), qt.Contains, `warning: case "kept": drop scratch database `+left[0]+": ")
				})
			}
		})
	}
}
