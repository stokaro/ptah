//go:build integration

package dbtest_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// profiledServers are the PostgreSQL lines the profiling tests run on: the
// newest, a middle one, and the oldest profiling accepts.
var profiledServers = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "postgresql-16", engine: dbtarget.PostgreSQL16},
	{name: "postgresql-13", engine: dbtarget.PostgreSQL13},
}

// waitForObserverSample is a statement that returns only after the profile
// observer read pg_locks in a statement it started after this statement
// began, and finished that read. A lock the session holds when the statement
// starts is therefore in at least one sample, whatever the machine's timing:
// the test waits on the server's own record of the observer, not on a clock.
// It fails after a minute.
//
// An idle observer is not a finished sample. A sample runs several
// statements and only one of them reads pg_locks, so an observer idle
// between the others has not read the locks yet. An observer idle showing
// the pg_locks text is not one either: the first time pgx runs a statement on
// a session it prepares it in a round trip of its own, and between the two
// the session is idle showing a statement it has not executed. The read is
// finished once the observer has started a statement after it that reads
// something else. The statements are told apart by the text pg_locks, which
// only the profiler's locks query carries; another statement of the sample
// that gained it would let this wait end before the read.
const waitForObserverSample = `DO $$
DECLARE
	started timestamptz := clock_timestamp();
	read_started timestamptz;
BEGIN
	LOOP
		PERFORM pg_stat_clear_snapshot();
		IF read_started IS NULL THEN
			SELECT max(query_start) INTO read_started FROM pg_stat_activity
			WHERE application_name = 'ptah-profile-observer' AND datname = current_database()
				AND query LIKE '%pg_locks%' AND query_start > started;
		END IF;
		EXIT WHEN read_started IS NOT NULL AND EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE application_name = 'ptah-profile-observer' AND datname = current_database()
				AND query NOT LIKE '%pg_locks%' AND query_start > read_started);
		IF clock_timestamp() > started + interval '60 seconds' THEN
			RAISE EXCEPTION 'waited 60 seconds for a profile observer sample';
		END IF;
		PERFORM pg_sleep(0.005);
	END LOOP;
END $$`

// preparedTable is the preparation every rewrite case shares: a table with
// rows, made by a deterministic generator.
func preparedTable(rows string) []dbtest.Step {
	return []dbtest.Step{
		{Name: "create", Exec: "CREATE TABLE t (id integer PRIMARY KEY, v text NOT NULL)"},
		{Name: "rows", Exec: "INSERT INTO t SELECT g, md5(g::text) FROM generate_series(1, " + rows + ") g"},
	}
}

func profiledCase(name string, change dbtest.Step) dbtest.Case {
	change.Name, change.Profile = "change", true
	return dbtest.Case{Name: name, Steps: append(preparedTable("20000"), change)}
}

func runProfile(c *qt.C, serverURL string, profile *dbtest.ProfileOptions, cases ...dbtest.Case) *dbtest.Report {
	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		DBURL:   serverURL,
		Cases:   cases,
		Profile: profile,
	})
	c.Assert(err, qt.IsNil)
	return report
}

// TestProfile_RewriteEvidenceHasANoRewriteControl measures the evidence and its
// absence on the same table.
//
// A volatile default makes the server write every row again; a constant one is
// a catalog change since PostgreSQL 11. The control is what makes the first
// row a measurement: a collector that reported a rewrite for any ALTER TABLE
// would pass the first row and fail the second.
func TestProfile_RewriteEvidenceHasANoRewriteControl(t *testing.T) {
	tests := []struct {
		name        string
		change      string
		wantCount   int64
		wantTables  []string
		wantReasons []string
		wantStorage bool
		wantGrowth  bool
	}{
		{
			name:        "volatile default rewrites",
			change:      "ALTER TABLE t ADD COLUMN r integer DEFAULT (random() * 10)::integer",
			wantCount:   1,
			wantTables:  []string{"public.t"},
			wantReasons: []string{"column default"},
			wantStorage: true,
			wantGrowth:  true,
		},
		{
			name:       "constant default does not",
			change:     "ALTER TABLE t ADD COLUMN r integer DEFAULT 7",
			wantCount:  0,
			wantTables: nil,
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					report := runProfile(c, serverURL, &dbtest.ProfileOptions{},
						profiledCase(test.name, dbtest.Step{Exec: test.change}))

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
					profile := report.Cases[0].Profile
					c.Assert(profile.Steps, qt.HasLen, 1)
					rewrites := profile.Steps[0].Rewrites
					c.Assert(rewrites.State, qt.Equals, dbtest.MetricMeasured)
					c.Assert(rewrites.Count, qt.DeepEquals, new(test.wantCount))
					c.Assert(rewrittenTables(rewrites), qt.DeepEquals, test.wantTables)
					c.Assert(rewrittenReasons(rewrites), qt.DeepEquals, test.wantReasons)
					c.Assert(slices.Contains(profile.Steps[0].Storage.Changed, "public.t"), qt.Equals, test.wantStorage)
					sizes := profile.Steps[0].Sizes
					c.Assert(sizes.State, qt.Equals, dbtest.MetricMeasured)
					c.Assert(sizes.GrowthBytes, qt.IsNotNil)
					c.Assert(*sizes.GrowthBytes > 0, qt.Equals, test.wantGrowth)
				})
			}
		})
	}
}

// TestProfile_StorageChangesWithoutARewriteEvent separates the two pieces of
// evidence. The server announces a rewrite only from ALTER TABLE; CLUSTER,
// VACUUM FULL, TRUNCATE and REINDEX give a relation new storage without the
// event, and only the storage comparison sees them. A rebuilt index keeps its
// name and changes its ID, so it is matched by name within its table.
//
// The controls copy nothing. A constant default is a catalog change. A table
// swapped in under the name, renamed away or dropped and created again leaves
// every relation that existed before with the storage it had, so a comparison
// that followed the table's name to the new table would report a copy that
// never happened. Each row asserts the whole list, so an extra entry fails it.
func TestProfile_StorageChangesWithoutARewriteEvent(t *testing.T) {
	const create = "CREATE TABLE t (id integer PRIMARY KEY, v text NOT NULL)"
	copied := []string{"public.t_pkey (index)", "public.t", "public.t (TOAST)"}
	nothing := make([]string, 0)
	tests := []struct {
		name         string
		change       string
		wantRewrites int64
		wantChanged  []string
		wantRules    []string
	}{
		{name: "VACUUM FULL", change: "VACUUM FULL t", wantChanged: copied, wantRules: []string{"fail on storage change"}},
		{name: "CLUSTER", change: "CLUSTER t USING t_pkey", wantChanged: copied, wantRules: []string{"fail on storage change"}},
		{name: "TRUNCATE", change: "TRUNCATE t", wantChanged: copied, wantRules: []string{"fail on storage change"}},
		{name: "REINDEX", change: "REINDEX TABLE t",
			wantChanged: []string{"public.t_pkey (index)"}, wantRules: []string{"fail on storage change"}},
		{name: "REINDEX CONCURRENTLY", change: "REINDEX INDEX CONCURRENTLY t_pkey",
			wantChanged: []string{"public.t_pkey (index)"}, wantRules: []string{"fail on storage change"}},
		{name: "a key column type change", change: "ALTER TABLE t ALTER COLUMN id TYPE bigint", wantRewrites: 1,
			wantChanged: copied, wantRules: []string{"fail on storage change"}},
		{name: "a constant default", change: "ALTER TABLE t ADD COLUMN r integer DEFAULT 7", wantChanged: nothing},
		{
			name: "a table swapped in under the name",
			change: "CREATE TABLE t_new (id integer PRIMARY KEY, v text NOT NULL); " +
				"ALTER TABLE t RENAME TO t_old; ALTER TABLE t_new RENAME TO t",
			wantChanged: nothing,
		},
		{name: "a table renamed away and created again", change: "ALTER TABLE t RENAME TO t_old; " + create, wantChanged: nothing},
		{name: "a table dropped and created again", change: "DROP TABLE t; " + create, wantChanged: nothing},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					report := runProfile(c, serverURL,
						&dbtest.ProfileOptions{Limits: dbtest.ProfileLimits{FailOnStorageChange: true}},
						profiledCase(test.name, dbtest.Step{Exec: test.change}))

					step := report.Cases[0].Profile.Steps[0]
					c.Assert(step.Outcome, qt.Equals, "passed", qt.Commentf("report: %s", report.Text()))
					c.Assert(step.Rewrites.Count, qt.DeepEquals, new(test.wantRewrites))
					c.Assert(step.Rewrites.Tables, qt.IsNotNil)
					c.Assert(step.Rewrites.Tables, qt.HasLen, int(test.wantRewrites))
					c.Assert(step.Storage.State, qt.Equals, dbtest.MetricMeasured)
					c.Assert(step.Storage.Changed, qt.DeepEquals, test.wantChanged, qt.Commentf("report: %s", report.Text()))
					c.Assert(violationRules(report.Cases[0].Profile), qt.DeepEquals, test.wantRules)
				})
			}
		})
	}
}

func rewrittenTables(rewrites dbtest.RewriteProfile) []string {
	var tables []string
	for _, table := range rewrites.Tables {
		tables = append(tables, table.Table)
	}
	return tables
}

func rewrittenReasons(rewrites dbtest.RewriteProfile) []string {
	var reasons []string
	for _, table := range rewrites.Tables {
		reasons = append(reasons, table.Reasons...)
	}
	return reasons
}

// TestProfile_ABlockedStatementIsObservedWaiting holds a lock from another
// session and measures the statement that waits for it.
//
// The test synchronizes on the server: the case waits until pg_locks shows the
// blocker's lock, the blocker waits until pg_locks shows the waiter and the
// observer has finished a read of pg_locks started after that, and only then
// releases. Nothing waits on a clock.
func TestProfile_ABlockedStatementIsObservedWaiting(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			marker := "ptah-profile-blocked-" + randomHex(c)

			pids := make(chan int, 1)
			blocker := background(func(ctx context.Context) error {
				return holdLockUntilObservedWaiting(ctx, serverURL, marker, pids)
			})

			report := runProfile(c, serverURL, &dbtest.ProfileOptions{}, dbtest.Case{
				Name: "blocked",
				Steps: append(preparedTable("100"),
					dbtest.Step{Name: "wait for the blocker", Exec: "/* " + marker + " */ " + waitFor("the blocker's lock",
						`EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'public.t'::regclass
							AND granted AND pid <> pg_backend_pid())`)},
					dbtest.Step{Name: "change", Profile: true, Exec: "ALTER TABLE t ADD COLUMN x integer"},
				),
			})

			c.Assert(<-blocker, qt.IsNil)
			blockerPID := <-pids
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			locks := report.Cases[0].Profile.Steps[0].Locks
			c.Assert(locks.State, qt.Equals, dbtest.MetricMeasured)
			waited := findLock(locks, "AccessExclusiveLock", "public.t", false)
			c.Assert(waited, qt.IsNotNil, qt.Commentf("report: %s", report.Text()))
			c.Assert(waited.BlockedBy, qt.Contains, blockerPID)
			held := findLock(locks, "AccessShareLock", "public.t", true)
			c.Assert(held, qt.IsNotNil, qt.Commentf("report: %s", report.Text()))
			c.Assert(held.PID, qt.Equals, blockerPID)
		})
	}
}

// holdLockUntilObservedWaiting finds the case's database by the marker its
// waiting step carries, locks the table there, and releases the lock once the
// observer has sampled the statement waiting for it.
//
// Once it sees the waiting lock, it runs waitForObserverSample in the
// transaction that holds its own lock. The waiting lock stays while that
// transaction is open, so the pg_locks read the statement waits for saw the
// waiter, and saw this session block it. pg_locks.waitstart would say when
// the wait began, and it exists from PostgreSQL 14 only.
func holdLockUntilObservedWaiting(ctx context.Context, serverURL, marker string, pid chan<- int) error {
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

	var own int
	if err := session.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&own); err != nil {
		return fmt.Errorf("read the blocker's pid: %w", err)
	}
	pid <- own
	tx, err := session.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "LOCK TABLE public.t IN ACCESS SHARE MODE"); err != nil {
		return fmt.Errorf("lock the table: %w", err)
	}
	if err := pollUntil(ctx, "the waiting ALTER TABLE", func() (bool, error) {
		var waiting bool
		err := tx.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'public.t'::regclass AND NOT granted)`).Scan(&waiting)
		return waiting, err
	}); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, waitForObserverSample); err != nil {
		return fmt.Errorf("wait for an observer sample of the wait: %w", err)
	}
	return tx.Commit()
}

func findLock(locks dbtest.LockProfile, mode, relation string, granted bool) *dbtest.ObservedLock {
	index := slices.IndexFunc(locks.Locks, func(lock dbtest.ObservedLock) bool {
		return lock.Mode == mode && lock.Relation == relation && lock.Granted == granted
	})
	if index < 0 {
		return nil
	}
	return &locks.Locks[index]
}

// TestProfile_ALockIsTrackedThroughTheTransaction holds a lock taken by the
// first statement of a migration file through the second, and expects the
// trace to place it in the second.
//
// Statement duration is not lock duration: the ALTER TABLE completes at once,
// and its lock lasts until the file's transaction commits. A profile that
// stopped looking at the statement's end would report a short lock.
func TestProfile_ALockIsTrackedThroughTheTransaction(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			migrations := t.TempDir()
			writeMigration(c, migrations, "0000000001_table.up.sql",
				"CREATE TABLE t (id integer PRIMARY KEY);\nINSERT INTO t SELECT g FROM generate_series(1, 100) g;\n")
			writeMigration(c, migrations, "0000000001_table.down.sql", "DROP TABLE t;\n")
			writeMigration(c, migrations, "0000000002_hold.up.sql",
				"ALTER TABLE t ADD COLUMN x integer;\n"+waitForObserverSample+";\n")
			writeMigration(c, migrations, "0000000002_hold.down.sql", "ALTER TABLE t DROP COLUMN x;\n")

			report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
				Runtime:       must.Must(builtin.New()),
				DBURL:         serverURL,
				MigrationsDir: migrations,
				Profile:       &dbtest.ProfileOptions{},
				Cases: []dbtest.Case{{Name: "hold", Steps: []dbtest.Step{
					{Name: "baseline", MigrateTo: "1"},
					{Name: "change", MigrateTo: "2", Profile: true},
				}}},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			profile := report.Cases[0].Profile
			c.Assert(profile.Preparation.Baseline, qt.Equals, "1")
			step := profile.Steps[0]
			c.Assert(statementLabels(step), qt.DeepEquals,
				[]string{"0000000002_hold.up.sql#1", "0000000002_hold.up.sql#2"})
			held := findLock(step.Locks, "AccessExclusiveLock", "public.t", true)
			c.Assert(held, qt.IsNotNil, qt.Commentf("report: %s", report.Text()))
			c.Assert(held.Preexisting, qt.IsTrue)
			c.Assert(slices.ContainsFunc(held.SeenDuring, func(label string) bool {
				return strings.Contains(label, "0000000002_hold.up.sql#2")
			}), qt.IsTrue, qt.Commentf("seen during %v", held.SeenDuring))
		})
	}
}

// TestProfile_ASensitiveStatementIsReportedWithoutItsValues profiles a
// migration that marks a statement `-- atlas:sensitive`. The profile names each
// statement it timed, and shows the marked one without its value in the text
// and in the JSON document.
func TestProfile_ASensitiveStatementIsReportedWithoutItsValues(t *testing.T) {
	c := qt.New(t)
	migrations := t.TempDir()
	writeMigration(c, migrations, "0000000001_table.up.sql", "CREATE TABLE vault (word text);\n")
	writeMigration(c, migrations, "0000000001_table.down.sql", "DROP TABLE vault;\n")
	writeMigration(c, migrations, "0000000002_word.up.sql",
		"-- atlas:sensitive\nINSERT INTO vault VALUES ('s3cr%et/p@ss word');\nSELECT 1;\n")
	writeMigration(c, migrations, "0000000002_word.down.sql", "DELETE FROM vault;\n")

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime:       must.Must(builtin.New()),
		DBURL:         dbtarget.URL(c, dbtarget.PostgreSQL),
		MigrationsDir: migrations,
		Profile:       &dbtest.ProfileOptions{},
		Cases: []dbtest.Case{{Name: "word", Steps: []dbtest.Step{
			{Name: "baseline", MigrateTo: "1"},
			{Name: "change", MigrateTo: "2", Profile: true},
		}}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
	statements := report.Cases[0].Profile.Steps[0].Statements
	c.Assert(statements, qt.HasLen, 2)
	c.Assert(statements[0].Statement, qt.Equals, "INSERT INTO vault VALUES (***)")
	c.Assert(statements[1].Statement, qt.Equals, "SELECT 1")
	document, err := json.Marshal(report)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Text()+string(document), qt.Not(qt.Contains), "s3cr")
}

// TestProfile_ALockAStepLeavesHeldIsReportedAfterItsStatement runs a step
// that takes a lock inside a transaction it does not close. The sample taken
// after the step finds the session idle in that transaction with the lock
// still held, which is what a migration that leaves a transaction open looks
// like. The control closes the transaction in the same step: the lock is seen
// while the step runs and is gone when it ends. The open case rolls back in
// a separate step so the observer samples the held lock before cleanup.
func TestProfile_ALockAStepLeavesHeldIsReportedAfterItsStatement(t *testing.T) {
	tests := []struct {
		name      string
		change    string
		cleanup   []dbtest.Step
		wantAfter bool
	}{
		{name: "left open", change: "BEGIN; LOCK TABLE t IN SHARE MODE; " + waitForObserverSample,
			cleanup: []dbtest.Step{{Name: "release", Exec: "ROLLBACK"}}, wantAfter: true},
		{name: "committed", change: "BEGIN; LOCK TABLE t IN SHARE MODE; " + waitForObserverSample + "; COMMIT"},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					scenario := profiledCase(test.name, dbtest.Step{Exec: test.change})
					scenario.Steps = append(scenario.Steps, test.cleanup...)
					report := runProfile(c, serverURL, &dbtest.ProfileOptions{}, scenario)

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
					held := findLock(report.Cases[0].Profile.Steps[0].Locks, "ShareLock", "public.t", true)
					c.Assert(held, qt.IsNotNil, qt.Commentf("report: %s", report.Text()))
					c.Assert(held.HeldAfterStatement, qt.Equals, test.wantAfter, qt.Commentf("report: %s", report.Text()))
				})
			}
		})
	}
}

func writeMigration(c *qt.C, dir, name, body string) {
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
}

func statementLabels(step dbtest.StepProfile) []string {
	var labels []string
	for _, statement := range step.Statements {
		labels = append(labels, statement.Label)
	}
	return labels
}

// fingerprintMigration creates the table the fingerprint tests prepare. The
// server fills id from a sequence and created from the clock when an insert
// leaves them out.
const fingerprintMigration = `CREATE TABLE t (
	id      serial PRIMARY KEY,
	k       integer NOT NULL UNIQUE,
	v       text NOT NULL,
	created timestamptz NOT NULL DEFAULT clock_timestamp()
);
`

// Inserts the fingerprint tests prepare rows with. Every value is written by
// the insert, so the rows do not depend on when or where they were loaded.
const (
	explicitRows = `INSERT INTO t (id, k, v, created)
		SELECT g, g, md5(g::text), timestamptz '2026-01-01 00:00:00+00' + g * interval '1 second'
		FROM generate_series(1, 500) g`
	otherRows = `INSERT INTO t (id, k, v, created)
		SELECT g, g, md5((g * 2)::text), timestamptz '2026-01-01 00:00:00+00' + g * interval '1 second'
		FROM generate_series(1, 500) g`
)

// TestProfile_FixtureFingerprintsRepeat prepares rows in two runs, each after
// a baseline migration, and compares the fingerprints.
//
// The baseline writes revision rows that record when it ran, so they differ
// on every run; the fingerprint leaves those tables out and lists them, in the
// default revisions schema and in one the run names. Each run gets a database
// of its own, so rows land in different physical places, and rows inserted in
// another order land in another order; neither changes the fingerprint. A
// sequence value an insert consumes without writing a row is consumed the same
// way on every run.
//
// The rows that must differ are the controls. Different rows differ, which
// makes agreement mean something. A timestamp the server fills from the clock
// differs too: the fingerprint describes the stored rows, so a value the test
// leaves to a non-deterministic default shows as a difference rather than
// being hidden.
func TestProfile_FixtureFingerprintsRepeat(t *testing.T) {
	tests := []struct {
		name            string
		revisionsSchema string
		first, second   []string
		wantSame        bool
		wantExcluded    []string
	}{
		{
			name: "the same rows", first: []string{explicitRows}, second: []string{explicitRows}, wantSame: true,
			wantExcluded: []string{"public.schema_migrations", "public.schema_migrations_log"},
		},
		{
			name: "the same rows with the revision history in a schema of its own", revisionsSchema: "ptah_history",
			first: []string{explicitRows}, second: []string{explicitRows}, wantSame: true,
			wantExcluded: []string{"ptah_history.schema_migrations", "ptah_history.schema_migrations_log"},
		},
		{
			name: "the same rows in another order", first: []string{explicitRows},
			second: []string{explicitRows + " ORDER BY g DESC"}, wantSame: true,
			wantExcluded: []string{"public.schema_migrations", "public.schema_migrations_log"},
		},
		{
			name: "a sequence value consumed by a conflicting insert",
			first: []string{
				"INSERT INTO t (k, v, created) VALUES (1, 'a', '2026-01-01Z')",
				"INSERT INTO t (k, v, created) VALUES (1, 'b', '2026-01-01Z') ON CONFLICT (k) DO NOTHING",
				"INSERT INTO t (k, v, created) VALUES (2, 'c', '2026-01-01Z')",
			},
			second: []string{
				"INSERT INTO t (k, v, created) VALUES (1, 'a', '2026-01-01Z')",
				"INSERT INTO t (k, v, created) VALUES (1, 'b', '2026-01-01Z') ON CONFLICT (k) DO NOTHING",
				"INSERT INTO t (k, v, created) VALUES (2, 'c', '2026-01-01Z')",
			},
			wantSame:     true,
			wantExcluded: []string{"public.schema_migrations", "public.schema_migrations_log"},
		},
		{
			name: "different rows", first: []string{explicitRows}, second: []string{otherRows}, wantSame: false,
			wantExcluded: []string{"public.schema_migrations", "public.schema_migrations_log"},
		},
		{
			name:         "a timestamp the server fills from the clock",
			first:        []string{"INSERT INTO t (k, v) SELECT g, md5(g::text) FROM generate_series(1, 500) g"},
			second:       []string{"INSERT INTO t (k, v) SELECT g, md5(g::text) FROM generate_series(1, 500) g"},
			wantSame:     false,
			wantExcluded: []string{"public.schema_migrations", "public.schema_migrations_log"},
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					first := preparationOf(c, serverURL, test.revisionsSchema, test.first)
					second := preparationOf(c, serverURL, test.revisionsSchema, test.second)

					c.Assert(first.ExcludedTables, qt.DeepEquals, test.wantExcluded)
					c.Assert(second.ExcludedTables, qt.DeepEquals, test.wantExcluded)
					c.Assert(fingerprintedTables(second), qt.DeepEquals, []string{"public.t"})
					c.Assert(slices.Equal(first.Tables, second.Tables), qt.Equals, test.wantSame,
						qt.Commentf("first %v, second %v", first.Tables, second.Tables))
				})
			}
		})
	}
}

// preparationOf migrates a fresh case database to the baseline, runs inserts,
// and returns what the profile recorded about the prepared rows.
func preparationOf(c *qt.C, serverURL, revisionsSchema string, inserts []string) dbtest.ProfilePreparation {
	migrations := c.TempDir()
	writeMigration(c, migrations, "0000000001_t.up.sql", fingerprintMigration)
	writeMigration(c, migrations, "0000000001_t.down.sql", "DROP TABLE t;\n")
	steps := []dbtest.Step{{Name: "baseline", MigrateTo: "1"}}
	for _, insert := range inserts {
		steps = append(steps, dbtest.Step{Exec: insert})
	}
	steps = append(steps, dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN x integer", Profile: true})

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime:         must.Must(builtin.New()),
		DBURL:           serverURL,
		MigrationsDir:   migrations,
		RevisionsSchema: revisionsSchema,
		Profile:         &dbtest.ProfileOptions{},
		Cases:           []dbtest.Case{{Name: "fingerprint", Steps: steps}},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
	preparation := report.Cases[0].Profile.Preparation
	c.Assert(preparation.TablesState, qt.Equals, dbtest.MetricMeasured)
	return preparation
}

func fingerprintedTables(preparation dbtest.ProfilePreparation) []string {
	var tables []string
	for _, table := range preparation.Tables {
		tables = append(tables, table.Table)
	}
	return tables
}

// TestProfile_FingerprintsDoNotDependOnSessionSettings prepares the same rows
// as two roles whose sessions write timestamps in different time zones and
// date styles. A row's text form follows those settings, so the observer fixes
// them before it hashes; without that the two fingerprints differ.
func TestProfile_FingerprintsDoNotDependOnSessionSettings(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			_, plainURL := createRole(c, serverURL, "CREATEDB")
			styled, styledURL := createRole(c, serverURL, "CREATEDB")
			admin := must.Must(dbschema.ConnectToDatabase(context.Background(), serverURL))
			defer admin.Close()
			_, err := admin.Exec("ALTER ROLE " + styled + " SET TimeZone = 'Pacific/Chatham'")
			c.Assert(err, qt.IsNil)
			_, err = admin.Exec("ALTER ROLE " + styled + " SET DateStyle = 'SQL, DMY'")
			c.Assert(err, qt.IsNil)

			plain := preparationOf(c, plainURL, "", []string{explicitRows})
			other := preparationOf(c, styledURL, "", []string{explicitRows})

			c.Assert(fingerprintedTables(other), qt.DeepEquals, []string{"public.t"})
			c.Assert(other.Tables, qt.DeepEquals, plain.Tables)
		})
	}
}

// TestProfile_ARoleThatCannotCreateDatabasesIsRefusedBeforeAnyCase runs a
// profiled case as a role without CREATEDB. The run is refused by name before
// it creates anything, rather than failing on the first case's CREATE
// DATABASE. The tests below that run as a role with CREATEDB and without
// SUPERUSER are the control: the refusal keys on the privilege, not on the
// role being unprivileged.
func TestProfile_ARoleThatCannotCreateDatabasesIsRefusedBeforeAnyCase(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			role, roleURL := createRole(c, serverURL, "NOCREATEDB")

			report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
				Runtime: must.Must(builtin.New()),
				DBURL:   roleURL,
				Profile: &dbtest.ProfileOptions{},
				Cases:   []dbtest.Case{profiledCase("refused", dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN x integer"})},
			})

			c.Assert(err, qt.ErrorIs, dbtest.ErrProfileRefused)
			c.Assert(err, qt.ErrorMatches, `cannot profile this run: role "`+role+
				`" has neither CREATEDB nor SUPERUSER, and a profiled run creates a database for each case; `+
				`grant it with ALTER ROLE "`+role+`" CREATEDB`)
			c.Assert(report, qt.IsNil)
		})
	}
}

// TestProfile_UnavailableRewriteEvidenceIsNotAZero runs as a role that cannot
// create an event trigger.
//
// The rewrite still happens. A profile that reported zero rewrites here would
// be the false negative the metric states exist to prevent, so the state is
// unavailable, the reason names the cause, and the evidence that does not need
// the trigger -- the storage change -- is still there.
func TestProfile_UnavailableRewriteEvidenceIsNotAZero(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			_, roleURL := createRole(c, dbtarget.URL(c, server.engine), "CREATEDB")

			report := runProfile(c, roleURL, &dbtest.ProfileOptions{}, profiledCase("rewrite",
				dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT (random() * 10)::integer"}))

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			profile := report.Cases[0].Profile
			c.Assert(profile.Environment.Instrumentation, qt.HasLen, 0)
			step := profile.Steps[0]
			c.Assert(step.Rewrites.State, qt.Equals, dbtest.MetricUnavailable)
			c.Assert(step.Rewrites.Reason, qt.Contains, "superuser")
			c.Assert(step.Rewrites.Count, qt.IsNil)
			c.Assert(step.Storage.Changed, qt.Contains, "public.t")
			c.Assert(step.Locks.State, qt.Equals, dbtest.MetricMeasured)
			c.Assert(step.Sizes.State, qt.Equals, dbtest.MetricMeasured)
		})
	}
}

// TestProfile_ARequiredMetricThatIsUnavailableFailsTheCase is the failure
// policy: the same run as above, with the metric required by name or by the
// limit that reads it. Both rows change no table, so the only thing that can
// fail them is the requirement.
func TestProfile_ARequiredMetricThatIsUnavailableFailsTheCase(t *testing.T) {
	tests := []struct {
		name    string
		profile dbtest.ProfileOptions
	}{
		{name: "required by name", profile: dbtest.ProfileOptions{Require: []dbtest.ProfileMetric{dbtest.MetricRewrites}}},
		{name: "required by the rewrite limit", profile: dbtest.ProfileOptions{Limits: dbtest.ProfileLimits{FailOnRewrite: true}}},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					_, roleURL := createRole(c, dbtarget.URL(c, server.engine), "CREATEDB")

					report := runProfile(c, roleURL, &test.profile,
						profiledCase("rewrite", dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT 7"}))

					c.Assert(report.Failed(), qt.IsTrue)
					result := report.Cases[0]
					c.Assert(result.ProfileFailed, qt.IsTrue)
					c.Assert(violationRules(result.Profile), qt.DeepEquals, []string{"require rewrites"})
				})
			}
		})
	}
}

func violationRules(profile *dbtest.CaseProfile) []string {
	var rules []string
	for _, violation := range profile.Violations {
		rules = append(rules, violation.Rule)
	}
	return rules
}

// heldChange rewrites the table and holds the lock until the observer has
// sampled it, so every limit below has something observed to decide on. The step
// runs its statements one by one, so without the transaction the lock ends with
// the ALTER TABLE, and a sample that comes after it finds none.
var heldChange = dbtest.Step{Exec: "BEGIN;\nALTER TABLE t ADD COLUMN r integer DEFAULT (random() * 10)::integer;\n" +
	waitForObserverSample + ";\nCOMMIT"}

// TestProfile_LimitsFailTheCase_FailurePath is what a CI job fails on: each
// limit, exceeded, fails the case and keeps the report.
func TestProfile_LimitsFailTheCase_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		limits   dbtest.ProfileLimits
		wantRule string
	}{
		{name: "rewrite", limits: dbtest.ProfileLimits{FailOnRewrite: true}, wantRule: "fail on rewrite"},
		{name: "blocking", limits: dbtest.ProfileLimits{MaxBlocking: new(time.Duration(0))}, wantRule: "max blocking 0s"},
		{name: "growth", limits: dbtest.ProfileLimits{MaxGrowthBytes: new(int64(0))}, wantRule: "max growth 0 B"},
		{name: "storage", limits: dbtest.ProfileLimits{FailOnStorageChange: true}, wantRule: "fail on storage change"},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					report := runProfile(c, serverURL, &dbtest.ProfileOptions{Limits: test.limits},
						profiledCase("limit", heldChange))

					c.Assert(report.Failed(), qt.IsTrue, qt.Commentf("report: %s", report.Text()))
					result := report.Cases[0]
					c.Assert(result.ProfileFailed, qt.IsTrue)
					c.Assert(result.Steps[2].Passed, qt.IsTrue)
					c.Assert(violationRules(result.Profile), qt.Contains, test.wantRule,
						qt.Commentf("report: %s", report.Text()))
				})
			}
		})
	}
}

// TestProfile_LimitsFailTheCase_HappyPath is the control: the same limits,
// not exceeded, pass.
func TestProfile_LimitsFailTheCase_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		limits dbtest.ProfileLimits
		change dbtest.Step
	}{
		{name: "no rewrite", limits: dbtest.ProfileLimits{FailOnRewrite: true},
			change: dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT 7"}},
		{name: "blocking within the limit", limits: dbtest.ProfileLimits{MaxBlocking: new(time.Hour)}, change: heldChange},
		{name: "growth within the limit", limits: dbtest.ProfileLimits{MaxGrowthBytes: new(int64(1 << 30))}, change: heldChange},
		{name: "no storage change", limits: dbtest.ProfileLimits{FailOnStorageChange: true},
			change: dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT 7"}},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					report := runProfile(c, serverURL, &dbtest.ProfileOptions{Limits: test.limits},
						profiledCase("limit", test.change))

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
					c.Assert(report.Cases[0].Profile.Violations, qt.HasLen, 0)
				})
			}
		})
	}
}

// TestProfile_AFailedStepLeavesNothingBehind fails the profiled statement and
// expects the case's database and the observer session to be gone.
func TestProfile_AFailedStepLeavesNothingBehind(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			role, roleURL := createRole(c, serverURL, "CREATEDB")

			report := runProfile(c, roleURL, &dbtest.ProfileOptions{},
				profiledCase("fails", dbtest.Step{Exec: "ALTER TABLE missing ADD COLUMN x integer"}))

			c.Assert(report.Failed(), qt.IsTrue)
			c.Assert(report.Cases[0].Profile.Steps[0].Outcome, qt.Equals, "failed")
			c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
			c.Assert(observerSessionsOf(c, serverURL, role), qt.Equals, 0)
		})
	}
}

// TestProfile_ACaseThatStopsBeforeItsMarkedStepSaysSo fails a preparation
// step. The marked step never runs, so nothing is fingerprinted and no step is
// measured, and the profile says that rather than leaving the fingerprint
// state empty.
func TestProfile_ACaseThatStopsBeforeItsMarkedStepSaysSo(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)

			report := runProfile(c, serverURL, &dbtest.ProfileOptions{}, dbtest.Case{Name: "stops", Steps: []dbtest.Step{
				{Name: "fails", Exec: "INSERT INTO missing VALUES (1)"},
				{Name: "change", Profile: true, Exec: "SELECT 1"},
			}})

			c.Assert(report.Failed(), qt.IsTrue)
			profile := report.Cases[0].Profile
			c.Assert(profile.Steps, qt.HasLen, 0)
			c.Assert(profile.Preparation.TablesState, qt.Equals, dbtest.MetricUnavailable)
			c.Assert(report.Text(), qt.Contains,
				"PROFILE  no profiled step ran: the case stopped before its first marked step")
		})
	}
}

// TestProfile_TheCallersDatabaseIsNeverInstrumented runs a profiled case and
// reads the database --db-url names: the case's table and the profiler's
// schema went to a database of the case's own.
func TestProfile_TheCallersDatabaseIsNeverInstrumented(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)

			report := runProfile(c, serverURL, &dbtest.ProfileOptions{},
				profiledCase("isolated", dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN x integer"}))

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			callers := must.Must(dbschema.ConnectToDatabase(context.Background(), serverURL))
			defer callers.Close()
			var schemas, tables int
			c.Assert(callers.QueryRow(`SELECT
				(SELECT count(*) FROM pg_namespace WHERE nspname = 'ptah_profile'),
				(SELECT count(*) FROM pg_class WHERE relname = 't' AND relnamespace = 'public'::regnamespace)`).
				Scan(&schemas, &tables), qt.IsNil)
			c.Assert(schemas, qt.Equals, 0)
			c.Assert(tables, qt.Equals, 0)
		})
	}
}

// TestProfile_ACanceledRunLeavesNothingBehind cancels the run while the
// profiled statement executes, and expects the case's database and the
// observer session to be gone. The cancellation waits for the server to show
// the statement running.
func TestProfile_ACanceledRunLeavesNothingBehind(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			role, roleURL := createRole(c, serverURL, "CREATEDB")
			marker := "ptah-profile-cancel-" + randomHex(c)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			canceled := background(func(ctx context.Context) error {
				return cancelWhen(ctx, roleURL, marker, "state = 'active'", cancel)
			})

			_, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
				Runtime: must.Must(builtin.New()),
				DBURL:   roleURL,
				Profile: &dbtest.ProfileOptions{},
				Cases: []dbtest.Case{profiledCase("canceled",
					dbtest.Step{Exec: "/* " + marker + " */ SELECT pg_sleep(60)"})},
			})

			c.Assert(<-canceled, qt.IsNil)
			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
			c.Assert(observerSessionsOf(c, serverURL, role), qt.Equals, 0)
		})
	}
}

// cancelWhen cancels once the statement carrying marker is in the state
// condition describes, a predicate over pg_stat_activity, and cancels anyway
// when ctx ends first.
func cancelWhen(ctx context.Context, serverURL, marker, condition string, cancel context.CancelFunc) error {
	defer cancel()
	server, err := dbschema.ConnectToDatabase(ctx, serverURL)
	if err != nil {
		return fmt.Errorf("connect to the server: %w", err)
	}
	defer server.Close()
	return pollUntil(ctx, "the statement carrying "+marker, func() (bool, error) {
		var ready bool
		err := server.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE query LIKE '%' || $1 || '%' AND pid <> pg_backend_pid() AND `+condition+`)`, marker).Scan(&ready)
		return ready, err
	})
}

// A run nobody asked to profile measures the steps that carry limits of their
// own. A step that is only marked waits for the caller, in the same case too.
func TestProfile_OnlyAStepWithLimitsIsMeasuredWithoutTheOption(t *testing.T) {
	tests := []struct {
		name    string
		profile *dbtest.ProfileOptions
		want    []int
	}{
		{"without the option", nil, []int{3}},
		{"with the option", &dbtest.ProfileOptions{}, []int{2, 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases := []dbtest.Case{
				{Name: "both", Steps: []dbtest.Step{
					{Exec: "CREATE TABLE t (id integer PRIMARY KEY)"},
					{Exec: "ALTER TABLE t ADD COLUMN a text", Profile: true},
					{Exec: "ALTER TABLE t ADD COLUMN b text", ProfileLimits: &dbtest.ProfileLimits{FailOnStorageChange: true}},
				}},
			}

			report := runProfile(c, dbtarget.URL(c, dbtarget.PostgreSQL), tt.profile, cases...)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			measured := make([]int, 0, len(tt.want))
			for _, step := range report.Cases[0].Profile.Steps {
				measured = append(measured, step.Index)
			}
			c.Assert(measured, qt.DeepEquals, tt.want)
			// The caller's cases are as it wrote them.
			c.Assert(cases[0].Steps[1].Profile, qt.IsTrue)
		})
	}
}

// A case with limits needs a database that the run may instrument, and gets one of
// its own. The cases around it run in the caller's database in their order, so the
// last one finds the table of the first.
func TestProfile_ACaseWithLimitsLeavesTheOthersTheirDatabase(t *testing.T) {
	c := qt.New(t)
	limited := dbtest.Step{Name: "change", Exec: "ALTER TABLE only_here ADD COLUMN y integer", ProfileLimits: &dbtest.ProfileLimits{FailOnRewrite: true}}
	cases := []dbtest.Case{
		{Name: "first", Steps: []dbtest.Step{{Exec: "CREATE TABLE shared (x integer)"}}},
		{Name: "limited", Steps: []dbtest.Step{
			{Exec: "CREATE TABLE only_here (x integer)"}, limited,
			{Assert: &dbtest.Assertion{Query: "SELECT 1 FROM pg_class WHERE relname = 'shared'", RowCount: new(0)}},
		}},
		{Name: "last", Steps: []dbtest.Step{
			{Exec: "INSERT INTO shared VALUES (1)"},
			{Assert: &dbtest.Assertion{Query: "SELECT 1 FROM pg_class WHERE relname = 'only_here'", RowCount: new(0)}},
		}},
	}
	runtime, address := must.Must(builtin.New()), dbtarget.Scratch(c, dbtarget.PostgreSQL)

	report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: runtime, DBURL: address, Cases: cases})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases, qt.HasLen, 3)
	c.Assert(report.Cases[0].Profile, qt.IsNil)
	c.Assert(report.Cases[1].Name, qt.Equals, "limited")
	c.Assert(report.Cases[1].Profile.Steps, qt.HasLen, 1)
	c.Assert(report.Cases[2].Profile, qt.IsNil)

	// Without a case that shares the caller's database, the run does not touch it.
	// The schema would be there, had the run created it.
	untouched := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	schema, err := dbtest.RunSchemaTest(c.Context(), dbtest.SchemaOptions{
		Runtime: runtime, DBURL: untouched, Cases: cases[1:2],
		Desired: &schemamodel.Database{Tables: []schemamodel.Table{{StructName: "D", Name: "declared"}},
			Fields: []schemamodel.Field{{StructName: "D", Name: "id", Type: "INTEGER", Primary: true}}},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Failed(), qt.IsFalse, qt.Commentf("%s", schema.Text()))
	server := must.Must(sql.Open("pgx", untouched))
	defer server.Close()
	tables := 0
	c.Assert(server.QueryRowContext(c.Context(), "SELECT count(*) FROM pg_class WHERE relname = 'declared'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}
