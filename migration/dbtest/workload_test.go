package dbtest_test

import (
	"math"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/dbtest"
)

// trafficCase is a case whose one step carries the workload.
func trafficCase(workload dbtest.Workload) []dbtest.Case {
	return []dbtest.Case{{Name: "traffic", Steps: []dbtest.Step{{Exec: "SELECT 1", Workload: &workload}}}}
}

func reads(change func(*dbtest.Workload)) dbtest.Workload {
	workload := dbtest.Workload{Connections: 2, Rate: 10, Statements: []string{"SELECT 1"}}
	change(&workload)
	return workload
}

func TestParseCases_Workload(t *testing.T) {
	c := qt.New(t)

	cases, err := dbtest.ParseCases([]byte(`cases:
  - name: traffic
    steps:
      - migrate_to: latest
        workload:
          connections: 4
          rate: 0.5
          before: 1s
          after: 250ms
          statements:
            - SELECT 1
          limits: {max_errors: 0, max_wait: 100ms}
`))

	c.Assert(err, qt.IsNil)
	c.Assert(cases[0].Steps[0].Workload, qt.DeepEquals, &dbtest.Workload{
		Connections: 4, Rate: 0.5, Before: new(time.Second), After: new(250 * time.Millisecond),
		Statements: []string{"SELECT 1"},
		Limits:     &dbtest.WorkloadLimits{MaxErrors: new(0), MaxWait: new(100 * time.Millisecond)},
	})
}

// A workload that cannot run as it is written is refused before a database is
// reached, whatever the engine.
func TestRunMigrationTest_InvalidWorkload_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		workload dbtest.Workload
		want     string
	}{
		{"no connection", reads(func(w *dbtest.Workload) { w.Connections = 0 }), ".*workload: connections must be between 1 and 100, got 0"},
		{"too many connections", reads(func(w *dbtest.Workload) { w.Connections = 101 }), ".*connections must be between 1 and 100, got 101"},
		{"no rate", reads(func(w *dbtest.Workload) { w.Rate = 0 }), ".*rate must be between 0.001 and 10000 statements a second, got 0"},
		{"a rate that is not a number", reads(func(w *dbtest.Workload) { w.Rate = math.NaN() }), ".*rate must be between .*, got NaN"},
		{"too low a rate", reads(func(w *dbtest.Workload) { w.Rate = 1e-10 }), ".*rate must be between 0.001 and 10000 statements a second, got 1e-10"},
		{"too high a rate", reads(func(w *dbtest.Workload) { w.Rate = 10_001 }), ".*rate must be between .*, got 10001"},
		{"no statement", reads(func(w *dbtest.Workload) { w.Statements = nil }), ".*statements lists no statement"},
		{"an empty statement", reads(func(w *dbtest.Workload) { w.Statements = []string{"SELECT 1", " \n"} }), ".*statement 2 is empty"},
		{"a negative time before", reads(func(w *dbtest.Workload) { w.Before = new(-time.Second) }), ".*before must not be negative, got -1s"},
		{"a negative time after", reads(func(w *dbtest.Workload) { w.After = new(-time.Second) }), ".*after must not be negative, got -1s"},
		{"a negative number of errors", reads(func(w *dbtest.Workload) { w.Limits = &dbtest.WorkloadLimits{MaxErrors: new(-1)} }), ".*max_errors must not be negative, got -1"},
		{"no wait at all", reads(func(w *dbtest.Workload) { w.Limits = &dbtest.WorkloadLimits{MaxWait: new(time.Duration(0))} }), ".*max_wait must be above 0, got 0s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), Cases: trafficCase(tt.workload)})
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(report, qt.IsNil)
		})
	}
}

// A workload runs beside a change. The other steps and a cleanup make none.
func TestRunMigrationTest_WorkloadOnAnotherStep_FailurePath(t *testing.T) {
	workload := reads(func(*dbtest.Workload) {})
	exec := dbtest.Step{Exec: "SELECT 1"}
	tests := []struct {
		name string
		test dbtest.Case
		want string
	}{
		{"an assert", dbtest.Case{Steps: []dbtest.Step{{Assert: &dbtest.Assertion{Query: "SELECT 1", RowCount: new(1)}, Workload: &workload}}},
			".*step 1: a workload runs beside a migrate_to or exec step, and this is a step of another kind"},
		{"a log", dbtest.Case{Steps: []dbtest.Step{{Log: "here", Workload: &workload}}}, ".*a workload runs beside a migrate_to or exec step.*"},
		{"a cleanup", dbtest.Case{Steps: []dbtest.Step{exec}, Cleanup: []dbtest.Step{{Exec: "SELECT 1", Workload: &workload}}},
			".*cleanup step 1: a workload runs beside a change, and a cleanup step undoes the case rather than making one"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			tt.test.Name = "traffic"
			report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), Cases: []dbtest.Case{tt.test}})
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(report, qt.IsNil)
		})
	}
}

// An engine a workload does not run on is refused by name, from the URL alone.
func TestRun_WorkloadOnAnotherEngine_FailurePath(t *testing.T) {
	const prefix = `workload refused: test case "traffic", step 1: a workload runs on mysql and postgres, and `
	tests := []struct{ name, url, want string }{
		{"the default database", "", prefix + "the default ephemeral test database is SQLite"},
		{"SQLite", "sqlite://test.db", prefix + "the test database is sqlite"},
		{"MariaDB", "mariadb://user:secret@localhost:3306/app", prefix + "the test database is mariadb"},
		{"ClickHouse", "clickhouse://localhost:9000/app", prefix + "the test database is clickhouse"},
		{"SQL Server", "sqlserver://localhost:1433?database=app", prefix + "the test database is sqlserver"},
		{"no engine", "nosuch://user:secret@localhost/app", prefix + `the test database URL nosuch://user:\*\*\*@localhost/app names no engine Ptah knows`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases := trafficCase(reads(func(*dbtest.Workload) {}))

			migration, migrationErr := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), DBURL: tt.url, Cases: cases})
			schema, schemaErr := dbtest.RunSchemaTest(c.Context(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), DBURL: tt.url, Cases: cases})

			c.Assert(migrationErr, qt.ErrorIs, dbtest.ErrWorkloadRefused)
			c.Assert(migrationErr, qt.ErrorMatches, tt.want)
			c.Assert(migration, qt.IsNil)
			c.Assert(schemaErr, qt.ErrorMatches, tt.want)
			c.Assert(schema, qt.IsNil)
		})
	}
}
