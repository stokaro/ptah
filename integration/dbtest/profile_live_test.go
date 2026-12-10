//go:build integration

package dbtest_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// profiledServers are the PostgreSQL lines the profiling tests run on.
var profiledServers = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "postgresql-16", engine: dbtarget.PostgreSQL16},
}

// waitForObserverSample is a statement that returns only after the profile
// observer completed a lock sample it started after this statement began. A
// lock the session holds when the statement starts is therefore in at least
// one sample, whatever the machine's timing: the test waits on the server's
// own record of the observer, not on a clock.
const waitForObserverSample = `DO $$
DECLARE started timestamptz := clock_timestamp();
BEGIN
	LOOP
		PERFORM pg_stat_clear_snapshot();
		EXIT WHEN EXISTS (
			SELECT 1 FROM pg_stat_activity
			WHERE application_name = 'ptah-profile-observer'
				AND datname = current_database()
				AND state = 'idle'
				AND query_start > started);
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
					c.Assert(rewrites.Count, qt.Equals, test.wantCount)
					c.Assert(rewrittenTables(rewrites), qt.DeepEquals, test.wantTables)
					c.Assert(rewrittenReasons(rewrites), qt.DeepEquals, test.wantReasons)
					c.Assert(slices.Contains(rewrites.StorageChanged, "public.t"), qt.Equals, test.wantStorage)
					c.Assert(profile.Steps[0].Sizes.State, qt.Equals, dbtest.MetricMeasured)
					c.Assert(profile.Steps[0].Sizes.GrowthBytes > 0, qt.Equals, test.wantGrowth)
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
// observer has completed a sample since the wait began, and only then
// releases. Nothing waits on a clock.
func TestProfile_ABlockedStatementIsObservedWaiting(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			marker := "ptah-profile-blocked-" + randomHex(c)

			blocker := make(chan int, 1)
			go holdLockUntilObservedWaiting(serverURL, marker, blocker)

			report := runProfile(c, serverURL, &dbtest.ProfileOptions{}, dbtest.Case{
				Name: "blocked",
				Steps: append(preparedTable("100"),
					dbtest.Step{Name: "wait for the blocker", Exec: "/* " + marker + ` */ DO $$ BEGIN
						WHILE NOT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'public.t'::regclass
							AND granted AND pid <> pg_backend_pid()) LOOP PERFORM pg_sleep(0.005); END LOOP; END $$`},
					dbtest.Step{Name: "change", Profile: true, Exec: "ALTER TABLE t ADD COLUMN x integer"},
				),
			})

			blockerPID := <-blocker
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
func holdLockUntilObservedWaiting(serverURL, marker string, pid chan<- int) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := must.Must(dbschema.ConnectToDatabase(ctx, serverURL))
	defer server.Close()

	var database string
	poll(ctx, func() bool {
		return server.QueryRowContext(ctx, `SELECT datname FROM pg_stat_activity
			WHERE query LIKE '%' || $1 || '%' AND pid <> pg_backend_pid() LIMIT 1`, marker).Scan(&database) == nil
	})
	connection := must.Must(dbschema.ConnectToDatabase(ctx, withDatabase(serverURL, database)))
	defer connection.Close()
	session := must.Must(connection.Conn(ctx))
	defer session.Close()

	var own int
	_ = session.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&own)
	pid <- own
	tx := must.Must(session.BeginTx(ctx, nil))
	_, _ = tx.ExecContext(ctx, "LOCK TABLE public.t IN ACCESS SHARE MODE")
	poll(ctx, func() bool {
		var observed bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_locks l, pg_stat_activity o
			WHERE l.relation = 'public.t'::regclass AND NOT l.granted AND l.waitstart IS NOT NULL
				AND o.application_name = 'ptah-profile-observer' AND o.datname = current_database()
				AND o.state = 'idle' AND o.query_start > l.waitstart)`).Scan(&observed)
		_, _ = tx.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()")
		return err == nil && observed
	})
	_ = tx.Commit()
}

func poll(ctx context.Context, done func() bool) {
	for !done() && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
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

// withDatabase returns serverURL naming another database. It runs on the
// blocker's goroutine, which must not assert, so a URL that does not parse
// panics there; dbtarget has already parsed it.
func withDatabase(serverURL, database string) string {
	parsed := must.Must(url.Parse(serverURL))
	parsed.Path = "/" + database
	return parsed.String()
}

func randomHex(c *qt.C) string {
	raw := make([]byte, 6)
	_, err := rand.Read(raw)
	c.Assert(err, qt.IsNil)
	return hex.EncodeToString(raw)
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
			before := scratchDatabaseCount(c, serverURL)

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
			c.Assert(scratchDatabaseCount(c, serverURL), qt.Equals, before)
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
			c.Assert(step.Rewrites.StorageChanged, qt.Contains, "public.t")
			c.Assert(step.Locks.State, qt.Equals, dbtest.MetricMeasured)
			c.Assert(step.Sizes.State, qt.Equals, dbtest.MetricMeasured)
		})
	}
}

// TestProfile_ARequiredMetricThatIsUnavailableFailsTheCase is the failure
// policy: the same run as above, with the metric required.
func TestProfile_ARequiredMetricThatIsUnavailableFailsTheCase(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			_, roleURL := createRole(c, dbtarget.URL(c, server.engine), "CREATEDB")

			report := runProfile(c, roleURL,
				&dbtest.ProfileOptions{Require: []dbtest.ProfileMetric{dbtest.MetricRewrites}},
				profiledCase("rewrite", dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT 7"}))

			c.Assert(report.Failed(), qt.IsTrue)
			result := report.Cases[0]
			c.Assert(result.ProfileFailed, qt.IsTrue)
			c.Assert(violationRules(result.Profile), qt.DeepEquals, []string{"require rewrites"})
		})
	}
}

// createRole creates a login role that is not a superuser, with attributes
// such as CREATEDB or NOCREATEDB, and returns its name and serverURL
// connecting as it.
func createRole(c *qt.C, serverURL, attributes string) (role, roleURL string) {
	ctx := context.Background()
	server := must.Must(dbschema.ConnectToDatabase(ctx, serverURL))
	c.Cleanup(func() { _ = server.Close() })
	role = "ptah_profiler_" + randomHex(c)
	password := randomHex(c)
	_, err := server.ExecContext(ctx, "CREATE ROLE "+role+" LOGIN NOSUPERUSER "+attributes+" PASSWORD '"+password+"'")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _, _ = server.ExecContext(ctx, "DROP ROLE "+role) })
	parsed, err := url.Parse(serverURL)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(role, password)
	return role, parsed.String()
}

func violationRules(profile *dbtest.CaseProfile) []string {
	var rules []string
	for _, violation := range profile.Violations {
		rules = append(rules, violation.Rule)
	}
	return rules
}

// heldChange rewrites the table and holds the lock until the observer has
// sampled it, so every limit below has something observed to decide on.
var heldChange = dbtest.Step{Exec: "ALTER TABLE t ADD COLUMN r integer DEFAULT (random() * 10)::integer;\n" +
	waitForObserverSample}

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
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					serverURL := dbtarget.URL(c, server.engine)

					report := runProfile(c, serverURL, &dbtest.ProfileOptions{Limits: test.limits},
						profiledCase("limit", heldChange))

					c.Assert(report.Failed(), qt.IsTrue)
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
			before := scratchDatabaseCount(c, serverURL)

			report := runProfile(c, serverURL, &dbtest.ProfileOptions{},
				profiledCase("fails", dbtest.Step{Exec: "ALTER TABLE missing ADD COLUMN x integer"}))

			c.Assert(report.Failed(), qt.IsTrue)
			c.Assert(report.Cases[0].Profile.Steps[0].Outcome, qt.Equals, "failed")
			c.Assert(scratchDatabaseCount(c, serverURL), qt.Equals, before)
			c.Assert(observerSessions(c, serverURL), qt.Equals, 0)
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
			before := scratchDatabaseCount(c, serverURL)
			marker := "ptah-profile-cancel-" + randomHex(c)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go cancelWhenRunning(serverURL, marker, cancel)

			_, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
				Runtime: must.Must(builtin.New()),
				DBURL:   serverURL,
				Profile: &dbtest.ProfileOptions{},
				Cases: []dbtest.Case{profiledCase("canceled",
					dbtest.Step{Exec: "/* " + marker + " */ SELECT pg_sleep(60)"})},
			})

			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(scratchDatabaseCount(c, serverURL), qt.Equals, before)
			c.Assert(observerSessions(c, serverURL), qt.Equals, 0)
		})
	}
}

func cancelWhenRunning(serverURL, marker string, cancel context.CancelFunc) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Minute)
	defer stop()
	defer cancel()
	server := must.Must(dbschema.ConnectToDatabase(ctx, serverURL))
	defer server.Close()
	poll(ctx, func() bool {
		var running bool
		err := server.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE query LIKE '%' || $1 || '%' AND state = 'active' AND pid <> pg_backend_pid())`, marker).Scan(&running)
		return err == nil && running
	})
}

func observerSessions(c *qt.C, serverURL string) int {
	server := must.Must(dbschema.ConnectToDatabase(context.Background(), serverURL))
	defer server.Close()
	var count int
	c.Assert(server.QueryRow("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ptah-profile-observer'").
		Scan(&count), qt.IsNil)
	return count
}
