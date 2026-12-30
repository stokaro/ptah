package integrationharness_test

import (
	"context"
	"io/fs"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/integrationharness"
)

func TestTestRunnerAddDatabaseWithCleanup_HappyPath(t *testing.T) {
	c := qt.New(t)
	runner := integrationharness.NewTestRunner(nil)

	err := runner.AddDatabaseWithCleanup(
		"mysql",
		"mysql://app:secret@tcp(localhost:3306)/ptah_test",
		"mysql://root:secret@tcp(127.0.0.1:3306)/ptah_test",
	)

	c.Assert(err, qt.IsNil)
}

func TestTestRunnerAddDatabaseWithCleanup_FailurePath(t *testing.T) {
	c := qt.New(t)
	runner := integrationharness.NewTestRunner(nil)

	err := runner.AddDatabaseWithCleanup(
		"mysql",
		"mysql://app:secret@tcp(localhost:3306)/ptah_test",
		"mysql://root:secret@tcp(localhost:3306)/other",
	)

	c.Assert(err, qt.ErrorMatches, "mysql cleanup URL must address the scenario database")
}

func TestRunnerReportsAPanicAndContinues(t *testing.T) {
	c := qt.New(t)
	runner := integrationharness.NewTestRunner(nil)
	runner.AddDatabase("zeta", "sqlite://:memory:")
	runner.AddDatabase("alpha", "sqlite://:memory:")
	runner.AddScenario(integrationharness.TestScenario{Name: "before", TestFunc: successfulScenario})
	runner.AddScenario(integrationharness.TestScenario{Name: "broken", TestFunc: func(context.Context, *dbschema.DatabaseConnection, fs.FS) error { panic("broken migration") }})
	runner.AddScenario(integrationharness.TestScenario{Name: "after", TestFunc: successfulScenario})
	c.Assert(runner.RunAll(c.Context()), qt.IsNil)
	report := runner.GetReport()
	c.Assert(report.FailedTests, qt.Equals, 2)
	c.Assert(report.PassedTests, qt.Equals, 4)
	c.Assert(report.Results[1].Name, qt.Equals, "broken_alpha")
	c.Assert(report.Results[1].Error, qt.Contains, "broken migration")
	c.Assert(report.Results[1].Error, qt.Contains, "framework_database_test.go")
	c.Assert(report.Results[2].Success, qt.IsTrue)
	c.Assert(report.Results[4].Name, qt.Equals, "broken_zeta")
}

func successfulScenario(context.Context, *dbschema.DatabaseConnection, fs.FS) error { return nil }

func TestRunnerFailsAScenarioAtItsDeadline(t *testing.T) {
	c := qt.New(t)
	runner := integrationharness.NewTestRunner(nil)
	runner.AddDatabase("db", "sqlite://:memory:")
	runner.AddScenario(integrationharness.TestScenario{Name: "blocked", Timeout: 100 * time.Millisecond, TestFunc: func(ctx context.Context, _ *dbschema.DatabaseConnection, _ fs.FS) error {
		<-ctx.Done()
		return nil
	}})
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Second)
	defer cancel()
	c.Assert(runner.RunAll(ctx), qt.IsNil)
	c.Assert(ctx.Err(), qt.IsNil)
	report := runner.GetReport()
	c.Assert(report.FailedTests, qt.Equals, 1)
	c.Assert(report.Results[0].Error, qt.Contains, "context deadline exceeded")
}
