//go:build integration

package dbtest_test

import (
	"net/url"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

func TestProfile_EngineLockCollectors_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		target       dbtarget.Engine
		baseDatabase string
		statement    string
		lockType     string
		sizeState    dbtest.MetricState
	}{
		{
			name: "SQL Server", target: dbtarget.SQLServer, baseDatabase: "master",
			statement: "BEGIN TRANSACTION; SELECT id FROM t WITH (TABLOCKX, HOLDLOCK); WAITFOR DELAY '00:00:00.500'; COMMIT;",
			lockType:  "OBJECT", sizeState: dbtest.MetricMeasured,
		},
		{
			name: "MySQL", target: dbtarget.MySQL84FoldedServer, baseDatabase: "mysql",
			statement: "SELECT SLEEP(0.5) FROM t",
			lockType:  "metadata", sizeState: dbtest.MetricUnsupported,
		},
		{
			name: "MariaDB", target: dbtarget.MariaDB118FoldedServer, baseDatabase: "mysql",
			statement: "SELECT SLEEP(0.5) FROM t",
			lockType:  "metadata", sizeState: dbtest.MetricUnsupported,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			baseURL, err := atlasurl.WithDatabaseName(dbtarget.URL(c, test.target), test.baseDatabase)
			c.Assert(err, qt.IsNil)
			report := runProfile(c, baseURL, &dbtest.ProfileOptions{
				Interval: 10 * time.Millisecond, Require: []dbtest.ProfileMetric{dbtest.MetricLocks},
			}, dbtest.Case{Name: "observe a held lock", Steps: []dbtest.Step{
				{Name: "prepare table", Exec: "CREATE TABLE t (id int PRIMARY KEY)"},
				{Name: "prepare row", Exec: "INSERT INTO t VALUES (1)"},
				{Name: "hold lock", Exec: test.statement, Profile: true},
			}})
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			profile := report.Cases[0].Profile
			c.Assert(profile.Preparation.TablesState, qt.Equals, dbtest.MetricMeasured)
			step := profile.Steps[0]
			c.Assert(step.Sizes.State, qt.Equals, test.sizeState)
			c.Assert(step.Storage.State, qt.Equals, dbtest.MetricUnsupported)
			c.Assert(step.Rewrites.State, qt.Equals, dbtest.MetricUnsupported)
			c.Assert(slices.ContainsFunc(step.Locks.Locks, func(lock dbtest.ObservedLock) bool {
				return lock.LockType == test.lockType && lock.Preexisting && lock.Granted && lock.AtLeastNS > 0
			}), qt.IsTrue, qt.Commentf("%s", report.Text()))
		})
	}
}

func TestProfile_PostgresSpaceSamples_HappyPath(t *testing.T) {
	for _, test := range profiledServers {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report := runProfile(c, dbtarget.URL(c, test.engine), &dbtest.ProfileOptions{
				Interval: 10 * time.Millisecond, Require: []dbtest.ProfileMetric{dbtest.MetricPeakSpace, dbtest.MetricTemporarySpace},
			}, profiledCase("spill and sample", dbtest.Step{Exec: `
DO $$ BEGIN
  PERFORM set_config('work_mem', '64kB', true);
  PERFORM pg_sleep(0.003)
  FROM (SELECT repeat(md5(g::text), 32) AS data FROM generate_series(1, 20000) g ORDER BY data LIMIT 1000) sorted;
END $$`}))
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			step := report.Cases[0].Profile.Steps[0]
			c.Assert(step.PeakSpace.Bytes, qt.IsNotNil)
			c.Assert(*step.PeakSpace.Bytes > 0, qt.IsTrue)
			c.Assert(step.TemporarySpace.Bytes, qt.IsNotNil)
			c.Assert(*step.TemporarySpace.Bytes > 0, qt.IsTrue, qt.Commentf("%s", report.Text()))
			c.Assert([]dbtest.MetricState{dbtest.MetricUnsupported, dbtest.MetricUnavailable}, qt.Contains, step.WAL.State)
			c.Assert(step.WAL.Bytes, qt.IsNil)
		})
	}
}

func TestProfile_PostgresAttributedWAL_HappyPath(t *testing.T) {
	c := qt.New(t)
	postgresURL := dbtarget.URL(c, dbtarget.PostgreSQLProfileWAL)

	profile := &dbtest.ProfileOptions{Require: []dbtest.ProfileMetric{dbtest.MetricWAL}}
	report := runProfile(c, postgresURL, profile, profiledCase("generate WAL", dbtest.Step{
		Exec: "INSERT INTO t SELECT g, md5(g::text) FROM generate_series(20001, 21000) g",
	}), profiledCase("read only", dbtest.Step{Exec: "SELECT count(*) FROM t"}))

	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	write := report.Cases[0].Profile.Steps[0].WAL
	read := report.Cases[1].Profile.Steps[0].WAL
	c.Assert(write.State, qt.Equals, dbtest.MetricMeasured)
	c.Assert(write.Bytes, qt.IsNotNil)
	c.Assert(*write.Bytes > 0, qt.IsTrue)
	c.Assert(read.State, qt.Equals, dbtest.MetricMeasured)
	c.Assert(read.Bytes, qt.IsNotNil)
	c.Assert(*read.Bytes, qt.Equals, int64(0))
}

func TestProfile_MySQLFingerprintsRepeat(t *testing.T) {
	for _, test := range []struct {
		name   string
		target dbtarget.Engine
	}{
		{"MySQL", dbtarget.MySQL84FoldedServer}, {"MariaDB", dbtarget.MariaDB118FoldedServer},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			base, err := atlasurl.WithDatabaseName(dbtarget.URL(c, test.target), "mysql")
			c.Assert(err, qt.IsNil)
			runtime, err := builtin.New()
			c.Assert(err, qt.IsNil)
			migrations := c.TempDir()
			writeMigration(c, migrations, "0000000001_t.up.sql", "CREATE TABLE t(id INT PRIMARY KEY, created TIMESTAMP);")
			writeMigration(c, migrations, "0000000001_t.down.sql", "DROP TABLE t;")
			prepare := func(zone string) dbtest.ProfilePreparation {
				u, err := url.Parse(base)
				c.Assert(err, qt.IsNil)
				q := u.Query()
				q.Set("time_zone", "'"+zone+"'")
				u.RawQuery = q.Encode()
				report, err := dbtest.RunMigrationTest(t.Context(), dbtest.Options{
					Runtime: runtime, DBURL: u.String(), MigrationsDir: migrations, Profile: &dbtest.ProfileOptions{},
					Cases: []dbtest.Case{{Name: "fingerprint", Steps: []dbtest.Step{
						{Name: "baseline", MigrateTo: "1"},
						{Exec: "INSERT INTO t VALUES (1,FROM_UNIXTIME(1704067200))"},
						{Exec: "ALTER TABLE t ADD COLUMN x INT", Profile: true},
					}}},
				})
				c.Assert(err, qt.IsNil)
				c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
				result := report.Cases[0].Profile.Preparation
				c.Assert(result.TablesState, qt.Equals, dbtest.MetricMeasured)
				c.Assert(result.ExcludedTables, qt.DeepEquals, []string{"`schema_migrations`", "`schema_migrations_log`"})
				c.Assert(fingerprintedTables(result), qt.DeepEquals, []string{"`t`"})
				return result
			}
			c.Assert(prepare("+00:00").Tables, qt.DeepEquals, prepare("+05:00").Tables)
		})
	}
}
