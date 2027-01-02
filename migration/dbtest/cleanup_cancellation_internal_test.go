package dbtest

// White-box testing required: cleanup on a canceled run cannot be reached
// through the public API. RunMigrationTest connects before it runs any case, so
// a context canceled beforehand fails at "connect to ephemeral test database"
// and no case executes; a context canceled DURING a case needs a hook inside
// the step loop, and adding one to the public Step type would put a test's
// needs into an embedder's model. The property under test -- that teardown runs
// against a context detached from the cancellation rather than against the
// canceled one -- is only observable by calling the cleanup path directly.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/shadowdb"
)

// TestRunCaseCleanup_RunsOnACanceledContext is the fourth lifecycle path.
//
// Running teardown on the canceled context is the implementation an ordinary
// reading produces, and it is wrong in a way that looks right: every statement
// fails instantly, so the report shows a cleanup that ran and failed rather
// than one that never had a chance, and the database stays dirty either way.
//
// The assertion is therefore that the cleanup step PASSED. Nothing but a
// detached context can produce that, so the test cannot be satisfied by an
// implementation that merely reports the attempt.
func TestRunCaseCleanup_RunsOnACanceledContext(t *testing.T) {
	c := qt.New(t)

	database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-cleanup-*")
	c.Assert(err, qt.IsNil)
	defer database.Close()

	r := &runner{conn: database.Connection()}

	// The table exists, so a cleanup that actually reaches the database
	// succeeds and one that runs on a canceled context does not.
	passed, detail := r.execStep(context.Background(), Step{Exec: "CREATE TABLE leftover (id INTEGER)"})
	c.Assert(passed, qt.IsTrue, qt.Commentf("setup: %s", detail))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := CaseResult{Name: "canceled", Passed: true}
	r.runCaseCleanup(ctx, Case{
		Name:    "canceled",
		Cleanup: []Step{{Name: "drop it", Exec: "DROP TABLE leftover"}},
	}, &result)

	c.Assert(result.Steps, qt.HasLen, 1)
	c.Assert(result.Steps[0].Name, qt.Equals, "drop it")
	c.Assert(result.Steps[0].Kind, qt.Equals, StepKindCleanup)
	c.Assert(result.Steps[0].Passed, qt.IsTrue,
		qt.Commentf("detail: %s", result.Steps[0].Detail))
	c.Assert(result.CleanupFailed, qt.IsFalse)

	// The control: the statement really did run, so the assertion above is
	// about the teardown reaching the database rather than about a step that
	// reported success without doing anything.
	repeated, _ := r.execStep(context.Background(), Step{Exec: "DROP TABLE leftover"})
	c.Assert(repeated, qt.IsFalse)
}

// TestRunCaseCleanup_LeavesAnUncanceledContextAlone is the other half.
//
// The detachment exists for a canceled run and must not become the ordinary
// path: a cleanup on a healthy run should inherit the caller's deadline and
// cancellation, so an operator who interrupts a suite mid-teardown is still
// obeyed on everything that has not started.
func TestRunCaseCleanup_LeavesAnUncanceledContextAlone(t *testing.T) {
	c := qt.New(t)

	database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-cleanup-*")
	c.Assert(err, qt.IsNil)
	defer database.Close()

	r := &runner{conn: database.Connection()}
	result := CaseResult{Name: "healthy", Passed: true}

	ctx := t.Context()

	r.runCaseCleanup(ctx, Case{
		Name:    "healthy",
		Cleanup: []Step{{Name: "harmless", Exec: "SELECT 1"}},
	}, &result)

	c.Assert(result.Steps, qt.HasLen, 1)
	c.Assert(result.Steps[0].Passed, qt.IsTrue)
	c.Assert(ctx.Err(), qt.IsNil)
}

// leftovers says which of the tables a and b are there.
func leftovers(c *qt.C, r *runner) (tables []string) {
	c.Helper()
	for _, name := range []string{"a", "b"} {
		if found, _ := r.execStep(context.Background(), Step{Assert: &Assertion{Query: "SELECT * FROM " + name, RowCount: new(0)}}); found {
			tables = append(tables, name)
		}
	}
	return tables
}

// A cancellation that arrives during the cleanup leaves the other steps to run on a
// context of their own, and ends the run, so no case after this one starts.
func TestRunCase_ACancellationDuringTheCleanup(t *testing.T) {
	c := qt.New(t)
	database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-cleanup-*")
	c.Assert(err, qt.IsNil)
	defer database.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &runner{conn: database.Connection(), migrateTo: func(context.Context, string) (bool, string) {
		cancel()
		return false, "interrupted"
	}}

	result, err := r.runCase(ctx, Case{
		Name:    "canceled late",
		Steps:   []Step{{Exec: "CREATE TABLE a (x integer)"}, {Exec: "CREATE TABLE b (x integer)"}},
		Cleanup: []Step{{Exec: "DROP TABLE a"}, {Name: "undo", MigrateTo: "0"}, {Exec: "DROP TABLE b"}},
	})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err, qt.ErrorMatches, `clean up test case "canceled late": context canceled`)
	c.Assert(result.Warnings, qt.DeepEquals, []string{`cleanup step 2 "undo" failed: interrupted`})
	c.Assert(leftovers(c, &runner{conn: database.Connection()}), qt.HasLen, 0)
}

// A case that never started made nothing, and what its cleanup names belongs to
// somebody else.
func TestRunCase_ACaseThatNeverStartedIsNotCleanedUp(t *testing.T) {
	c := qt.New(t)
	database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-cleanup-*")
	c.Assert(err, qt.IsNil)
	defer database.Close()
	r := &runner{conn: database.Connection()}
	passed, detail := r.execStep(context.Background(), Step{Exec: "CREATE TABLE a (x integer)"})
	c.Assert(passed, qt.IsTrue, qt.Commentf("setup: %s", detail))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result, err := r.runCase(ctx, Case{
		Name:  "never started",
		Steps: []Step{{Exec: "CREATE TABLE b (x integer)"}}, Cleanup: []Step{{Exec: "DROP TABLE a"}},
	})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(result.Warnings, qt.HasLen, 0)
	c.Assert(leftovers(c, &runner{conn: database.Connection()}), qt.DeepEquals, []string{"a"})
}

// A run canceled in front of the first SQL step of a case has no session, and the
// step that would have set the search path did not run. DROP TABLE a means a table
// the case never made, so it does not run. A case that never needed a session keeps
// its SQL cleanup.
func TestRunCase_ACancellationBeforeTheFirstSQLStep(t *testing.T) {
	for _, tt := range []struct {
		name     string
		body     []Step
		warnings []string
		left     []string
	}{
		{
			name: "an SQL step that did not run", body: []Step{{MigrateTo: "1"}, {Exec: "CREATE TABLE b (x integer)"}}, left: []string{"a"},
			warnings: []string{"cleanup step 1 did not run: the run was canceled before the case had a session, " +
				"and another session has neither its search path, role and database nor its temporary tables"},
		},
		{name: "no SQL step", body: []Step{{MigrateTo: "1"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-cleanup-*")
			c.Assert(err, qt.IsNil)
			defer database.Close()
			passed, detail := (&runner{conn: database.Connection()}).execStep(context.Background(), Step{Exec: "CREATE TABLE a (x integer)"})
			c.Assert(passed, qt.IsTrue, qt.Commentf("setup: %s", detail))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &runner{conn: database.Connection(), migrateTo: func(context.Context, string) (bool, string) {
				cancel()
				return false, "interrupted"
			}}

			result, err := r.runCase(ctx, Case{Name: "canceled", Steps: tt.body, Cleanup: []Step{{Exec: "DROP TABLE a"}}})

			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(result.Warnings, qt.DeepEquals, tt.warnings)
			c.Assert(leftovers(c, &runner{conn: database.Connection()}), qt.DeepEquals, tt.left)
		})
	}
}

// TestExpectedFailure_AnInterruptionIsNotACaughtRefusal is the misclassification
// #2866 names, and it cannot be reached through the public API for the reason
// this file already gives: a context canceled before the run fails at connect,
// and one canceled during a step needs a hook the public Step type must not
// grow.
//
// A caught step passes because the DATABASE refused what it was asked. A
// canceled context is not that -- the statement may never have reached the
// server -- and counting it as the expected failure makes an interrupted suite
// report that all its refusals occurred, which is the worst possible answer
// from a run nobody watched.
func TestExpectedFailure_AnInterruptionIsNotACaughtRefusal(t *testing.T) {
	database, err := shadowdb.Open(context.Background(), "", "ptah-dbtest-interrupt-*")
	qt.New(t).Assert(err, qt.IsNil)
	defer database.Close()

	r := &runner{conn: database.Connection()}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name       string
		wantDetail string
	}{
		{name: "expect any error", wantDetail: "interrupted rather than the statement refused"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			passed, detail := r.assertAnyError(canceled, "SELECT * FROM missing_table")

			c.Assert(passed, qt.IsFalse)
			c.Assert(detail, qt.Contains, test.wantDetail)
		})
	}

	t.Run("error matches", func(t *testing.T) {
		c := qt.New(t)

		passed, detail := r.assertErrorMatches(canceled, "SELECT * FROM missing_table", "missing")

		c.Assert(passed, qt.IsFalse)
		c.Assert(detail, qt.Contains, "interrupted rather than the statement refused")
	})

	// The control: a real refusal on a healthy context still passes, so the
	// rule was not achieved by making every expected failure fail.
	t.Run("a real refusal still passes", func(t *testing.T) {
		c := qt.New(t)

		passed, detail := r.assertAnyError(context.Background(), "SELECT * FROM missing_table")

		c.Assert(passed, qt.IsTrue, qt.Commentf("detail: %s", detail))
		c.Assert(detail, qt.Contains, "error occurred")
	})
}
