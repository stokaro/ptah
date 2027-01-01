package integrationharness_test

import (
	"context"
	"io/fs"
	"slices"
	"strings"
	"sync/atomic"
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

// A scenario written for another engine is skipped with its reason. SQLite is
// none of the engines these are written for, so each one has to decline.
func TestRunnerSkipsAScenarioOfAnotherEngine(t *testing.T) {
	c := qt.New(t)
	names := []string{
		"dynamic_clickhouse_mergetree_engine",
		"dynamic_cockroachdb_common_subset",
		"dynamic_yugabytedb_common_subset",
		"dynamic_sqlserver_identity_schema_bracket_reserved_words",
		"dynamic_field_check_constraint_evolution",
		"dynamic_function_attribute_modification",
		"dynamic_functions_modification",
		"dynamic_rls_policy_modification",
		"dynamic_rls_functions_basic",
		"dynamic_roles_basic",
		"dynamic_roles_advanced",
		"dynamic_roles_modification",
		"dynamic_roles_rollback",
	}
	runner := integrationharness.NewTestRunner(nil)
	runner.AddDatabase("sqlite", "sqlite://:memory:")
	for _, scenario := range slices.DeleteFunc(integrationharness.GetAllScenarios(), func(scenario integrationharness.TestScenario) bool {
		return !slices.Contains(names, scenario.Name) && !strings.HasPrefix(scenario.Name, "dynamic_rls_functions_")
	}) {
		runner.AddScenario(scenario)
	}

	c.Assert(runner.RunAll(c.Context()), qt.IsNil)

	report := runner.GetReport()
	c.Assert(report.TotalTests, qt.Equals, 19)
	c.Assert(report.SkippedTests, qt.Equals, 19)
	for _, result := range report.Results {
		c.Assert(result.SkipReason, qt.Contains, "scenario does not apply to this engine: ", qt.Commentf("%s", result.Name))
	}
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

func TestRunnerDoesNotReuseDatabaseWhileWorkerIgnoresCancellation(t *testing.T) {
	c := qt.New(t)
	runner := integrationharness.NewTestRunner(nil)
	runner.AddDatabase("alpha", "sqlite://:memory:")
	runner.AddDatabase("beta", "sqlite://:memory:")
	release := make(chan struct{})
	defer close(release)
	var started atomic.Bool
	work := make(chan func(), 2)
	work <- func() { started.Store(true); <-release }
	work <- func() {}
	runner.AddScenario(integrationharness.TestScenario{
		Name: "blocked", Timeout: time.Second,
		TestFunc: func(context.Context, *dbschema.DatabaseConnection, fs.FS) error {
			(<-work)()
			return nil
		},
	})
	var following atomic.Int32
	runner.AddScenario(integrationharness.TestScenario{
		Name: "following",
		TestFunc: func(context.Context, *dbschema.DatabaseConnection, fs.FS) error {
			following.Add(1)
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(c.Context(), 10*time.Second)
	defer cancel()
	c.Assert(runner.RunAll(ctx), qt.IsNil)
	c.Assert(ctx.Err(), qt.IsNil)
	c.Assert(started.Load(), qt.IsTrue)
	report := runner.GetReport()
	c.Assert(report.FailedTests, qt.Equals, 2)
	c.Assert(report.PassedTests, qt.Equals, 2)
	c.Assert(report.Results[0].Error, qt.Contains, "context deadline exceeded")
	c.Assert(report.Results[1].Name, qt.Equals, "following_alpha")
	c.Assert(report.Results[1].Error, qt.Contains, "scenario blocked did not stop")
	c.Assert(report.Results[1].Skipped, qt.IsFalse)
	c.Assert(report.Results[2].Name, qt.Equals, "blocked_beta")
	c.Assert(report.Results[2].Success, qt.IsTrue)
	c.Assert(report.Results[3].Success, qt.IsTrue)
	c.Assert(following.Load(), qt.Equals, int32(1))
}
