package atlasschema

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/mysqldefiner"
	"ptah.run/migration/migrator"
)

// ApplyRun is one apply of a plan of SQL statements, on the session that holds
// the apply lock. [ApplyRun.Computed] and [ApplyRun.Saved] run the same checks in
// the same order, so a check added there refuses a computed and a saved plan on
// both command lines, in a dry run and before anybody is asked to approve.
//
// The fields are what the two command lines do differently. Every function
// except SchemaCheck, Confirm and Executing can be nil.
type ApplyRun struct {
	Conn *dbschema.DatabaseConnection
	// DryRun stops the run after the checks.
	DryRun bool
	// SchemaCheck runs the checks of the project that read the statements.
	SchemaCheck func(statements []string) error
	// ShowPlan prints the plan before the checks that can refuse it, and
	// ShowSound after the plan passed the checks of its own form.
	ShowPlan, ShowSound func() error
	// Lint refuses statements that the lint policy of the project rates as an
	// error.
	Lint func(ctx context.Context, statements []string) error
	// TransactionRefusal words a refusal of the transaction mode.
	TransactionRefusal func(error) error
	// Rehearse runs the statements on the dev database.
	Rehearse func(ctx context.Context, statements []string) error
	// Confirm asks for the approval. It answers true for a run that nobody
	// watches.
	Confirm func(ctx context.Context) (bool, error)
	// Recheck reads the target again after the approval and refuses a plan that
	// the target moved away from while a person read it.
	Recheck bool
	// Executing returns the context the statements run under, which carries what
	// records them.
	Executing func(ctx context.Context) context.Context
}

// planForm is what depends on whether the plan was computed by this run or
// saved by an earlier one.
type planForm interface {
	// statements are the statements to run, in order.
	statements() []string
	// sound refuses a plan that its own form rules out, such as an edit of
	// statements that an engine owner assessed.
	sound() error
	// transaction refuses statements the transaction mode cannot run.
	transaction() error
	// check refuses a statement the writer would refuse as it is sent.
	check(ctx context.Context) error
	// recheck refuses a plan the target moved away from.
	recheck(ctx context.Context) error
	execute(ctx context.Context) error
}

// EditedSQL returns the SQL of the plan and its statements. With edit, both are
// what edit made of them, and an edit that leaves no statement is refused. The
// statements of an edit are split by the rules of the engine session is on.
func (p ApplyRuntimePlan) EditedSQL(session catalog.ServerInfo, edit func(sqlText string) (string, error)) (string, []string, error) {
	sqlText, err := p.SQL()
	if err != nil {
		return "", nil, err
	}
	if edit == nil {
		statements, err := p.Statements()
		return sqlText, statements, err
	}
	if sqlText, err = edit(sqlText); err != nil {
		return "", nil, err
	}
	statements := SplitApplyStatements(sqlText, session)
	if len(statements) == 0 {
		return "", nil, errors.New("the edited plan contains no SQL statement. Nothing was applied")
	}
	return sqlText, statements, nil
}

// Computed applies a plan this run computed. statements are the statements of
// sqlText, which is the plan's SQL or an edit of it.
func (r ApplyRun) Computed(ctx context.Context, plan ApplyRuntimePlan, sqlText string, statements []string) (ApplyOutcome, error) {
	return r.run(ctx, &computedForm{plan: plan, sql: sqlText, sent: statements})
}

// Saved applies a plan file that passed [VerifyPlanTarget] or
// [ReadPlanStatements] on the same session.
func (r ApplyRun) Saved(
	ctx context.Context, plan PlanFile, mode migrator.MigrationTxMode, runtime PlanTargetRuntime,
) (ApplyOutcome, error) {
	return r.run(ctx, &savedForm{plan: plan, mode: mode, conn: r.Conn, runtime: runtime})
}

// run is the sequence of every SQL apply. Everything a real run refuses before
// it changes the target stands above the exit of the dry run, so both refuse a
// plan in the same words. Nothing that can refuse stands between the prompt and
// the first statement except the second read of the target: a check made only
// as a statement is sent would follow the approval and the apply log's first
// entry.
func (r ApplyRun) run(ctx context.Context, plan planForm) (ApplyOutcome, error) {
	if err := r.check(ctx, plan); err != nil {
		return "", err
	}
	if r.DryRun {
		return ApplyOutcomeDryRun, nil
	}
	approved, err := r.Confirm(ctx)
	if err != nil {
		return "", err
	}
	if !approved {
		return ApplyOutcomeCanceled, nil
	}
	if r.Recheck {
		if err := plan.recheck(ctx); err != nil {
			return "", err
		}
	}
	if err := plan.execute(r.Executing(ctx)); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	return ApplyOutcomeApplied, nil
}

func (r ApplyRun) check(ctx context.Context, plan planForm) error {
	statements := plan.statements()
	for _, step := range []func() error{
		func() error { return r.SchemaCheck(statements) },
		r.ShowPlan,
		plan.sound,
		r.ShowSound,
		func() error { return optional(ctx, r.Lint, statements) },
		func() error { return r.worded(plan.transaction()) },
		func() error { return mysqldefiner.Check(ctx, r.Conn, "", statements) },
		func() error { return optional(ctx, r.Rehearse, statements) },
		func() error {
			if err := plan.check(ctx); err != nil {
				return fmt.Errorf("apply schema changes: %w", err)
			}
			return nil
		},
	} {
		if step == nil {
			continue
		}
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// worded gives a refusal of the transaction mode the words of the command line.
func (r ApplyRun) worded(refusal error) error {
	if refusal == nil || r.TransactionRefusal == nil {
		return refusal
	}
	return r.TransactionRefusal(refusal)
}

func optional(ctx context.Context, check func(context.Context, []string) error, statements []string) error {
	if check == nil {
		return nil
	}
	return check(ctx, statements)
}

type computedForm struct {
	plan ApplyRuntimePlan
	sql  string
	sent []string
}

func (f *computedForm) statements() []string { return f.sent }

func (f *computedForm) sound() error { return f.plan.PreflightExecution(f.sql) }

func (f *computedForm) transaction() error { return f.plan.PreflightSQLTransaction(f.sent) }

func (f *computedForm) check(ctx context.Context) error { return f.plan.CheckStatements(ctx, f.sent) }

func (f *computedForm) recheck(ctx context.Context) error { return f.plan.RecheckTarget(ctx, f.sent) }

func (f *computedForm) execute(ctx context.Context) error { return f.plan.ExecuteSQL(ctx, f.sql) }

type savedForm struct {
	plan    PlanFile
	mode    migrator.MigrationTxMode
	conn    *dbschema.DatabaseConnection
	runtime PlanTargetRuntime
}

func (f *savedForm) statements() []string { return f.plan.StatementSQL() }

func (f *savedForm) sound() error { return f.plan.PreflightTransaction(f.mode, f.conn) }

func (f *savedForm) transaction() error {
	info := f.conn.Info()
	return PreflightApplyTransaction(info.Dialect, info.Capabilities, f.mode, f.statements())
}

func (f *savedForm) check(ctx context.Context) error {
	return CheckApplyStatements(ctx, f.conn, f.statements())
}

// recheck reads the plan against the target again, so the plan that runs is the
// one this read verified.
func (f *savedForm) recheck(ctx context.Context) error {
	verified, err := VerifyPlanTarget(ctx, f.conn, f.plan, f.runtime)
	if err != nil {
		return err
	}
	f.plan = verified
	return nil
}

func (f *savedForm) execute(ctx context.Context) error {
	f.conn.SchemaWriter().SetDryRun(false)
	return f.plan.Execute(ctx, f.conn, f.mode)
}
