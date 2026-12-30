package atlasscript

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/ddltx"
	"ptah.run/internal/txcontrol"
)

// Execer is the write half of a database connection: a transaction, or
// anything that behaves like one.
//
// An exec script runs inside a transaction, so this is what a step is handed
// rather than the pool. That is not a convenience -- a script whose third
// statement fails must leave the first two undone, and handing steps the pool
// would make each one its own committed unit.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Transactor opens the transaction an exec script runs in.
type Transactor interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// ErrConditionFalse stops a script because a condition did not hold.
//
// Its own error rather than a generic failure: a false condition is the script
// working -- a purge guarded by "only if there is something to purge" and
// finding nothing is a successful run with no work, not a fault. A caller that
// treats every non-nil error as a failure would page somebody for it.
var ErrConditionFalse = errors.New("condition is not satisfied")

// ExecOutcome is what one exec step did.
type ExecOutcome struct {
	Name string
	// Affected is the row count the driver reported, and -1 when it does not
	// report one. Distinguished rather than folded into 0, because "no rows
	// changed" and "the driver will not say" are different answers and only the
	// first can be asserted against expect_rows.
	Affected int64
	Elapsed  time.Duration
}

// RunExec runs an exec script inside one transaction.
//
// A failed script attempts rollback. Engines that can retain changes
// report each attempted step so the operator can check it before retrying.
func RunExec(ctx context.Context, db Transactor, script Script, opts RunOptions) ([]ExecOutcome, error) {
	if script.Kind != KindExec {
		return nil, fmt.Errorf(
			"script %q is a %s script; only exec scripts run here", script.Name, script.Kind)
	}
	if err := validateRowCounts(script, opts); err != nil {
		return nil, err
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("script %q: open transaction: %w", script.Name, err)
	}
	// Rolled back on every path that does not commit, including a panic. The
	// error is deliberately ignored: a rollback after a successful commit is
	// sql.ErrTxDone and means nothing went wrong.
	defer func() { _ = tx.Rollback() }()

	started := now()
	reportf(opts.Report, "Executing script %q (%s:%d):\n-- tx open\n",
		script.Name, script.Range.Filename, script.Range.Start.Line)

	outcomes, err := runExecSteps(ctx, tx, script, opts, now, attachBindings(constantContext(), script.bindings))
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("script %q: commit: %w", script.Name, err)
	}
	reportf(opts.Report, "-- tx commit\n-----\n-- %s\n-- %d statements\n",
		now().Sub(started), len(outcomes))
	return outcomes, nil
}

// runExecSteps runs a script's steps in order. evaluation is what their args
// read: nothing in an exec script, and the page in a loop's do body.
func runExecSteps(
	ctx context.Context, tx *sql.Tx, script Script, opts RunOptions, now func() time.Time,
	evaluation *hcl.EvalContext,
) ([]ExecOutcome, error) {
	outcomes := make([]ExecOutcome, 0, len(script.Steps))
	for index, step := range script.Steps {
		switch step.Kind {
		case StepBreak, StepContinue:
			stop, err := shouldStop(ctx, tx, step, opts, evaluation)
			if err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
			if stop {
				if step.Kind == StepBreak && opts.stop != nil {
					*opts.stop = true
				}
				return outcomes, nil
			}
		case StepCheck:
			if err := runCheck(ctx, tx, step, opts, now, evaluation); err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
		case StepOutput, StepLog:
			if err := writeMessage(opts, step, evaluation); err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
		case StepCondition, StepAssert:
			if err := runCondition(ctx, tx, step, opts, evaluation); err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
		case StepExec:
			outcome, err := runExecStep(ctx, tx, step, opts, now, evaluation)
			if err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
			if opts.Trace != nil {
				end := now()
				opts.Trace.Execs = append(opts.Trace.Execs, Statement{Name: step.Name, SQL: step.SQL, AffectedRows: outcome.Affected, Start: end.Add(-outcome.Elapsed), End: end})
			}
			outcomes = append(outcomes, outcome)
		case StepQuery:
			// A query inside an exec script is a read the author put there to
			// report on. It runs, and its rows go to the product like a query
			// script's do.
			if _, err := runQueryStep(ctx, tx, step, opts, now, evaluation); err != nil {
				return nil, failedSteps(tx, script.Steps[:index+1], opts, err)
			}
		}
	}
	return outcomes, nil
}

// runCondition stops the script when its first column of its first row is not
// true.
//
// An empty result set is false rather than an error: "SELECT id FROM users
// WHERE active = 0 LIMIT 1" returning nothing is exactly the guard working.
func runCondition(ctx context.Context, tx Querier, step Step, opts RunOptions, evaluation *hcl.EvalContext) (resultErr error) {
	defer func() { opts.Trace.verdict(step, resultErr) }()
	args, err := bindArgs(step.Args, evaluation)
	if err != nil {
		return fmt.Errorf("condition %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	rows, err := tx.QueryContext(ctx, step.SQL, args...)
	if err != nil {
		return fmt.Errorf("condition %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	defer func() { _ = rows.Close() }()

	satisfied := false
	if rows.Next() {
		satisfied, err = conditionValue(rows)
		if err != nil {
			return fmt.Errorf("condition %q (%s:%d): %w", step.Name, step.Range.Filename, step.Range.Start.Line, err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("condition %q: %w", step.Name, err)
	}

	if !satisfied && step.Kind == StepAssert {
		message, err := step.message(evaluation)
		if err != nil {
			return err
		}
		return fmt.Errorf("assert %q failed: %s", step.Name, message)
	}
	if !satisfied {
		reportf(opts.Report, "-- condition %q not satisfied (%s:%d)\n",
			step.Name, step.Range.Filename, step.Range.Start.Line)
		return fmt.Errorf("condition %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, ErrConditionFalse)
	}
	reportf(opts.Report, "-- condition %q ok (%s:%d)\n",
		step.Name, step.Range.Filename, step.Range.Start.Line)
	return nil
}

// conditionValue reads the first column and discards any explanation beside it.
func conditionValue(rows *sql.Rows) (bool, error) {
	cols, err := rows.Columns()
	if err != nil {
		return false, err
	}
	if len(cols) == 0 {
		return false, fmt.Errorf("condition returned no columns")
	}
	holders := make([]any, len(cols))
	var first any
	holders[0] = &first
	for i := 1; i < len(holders); i++ {
		holders[i] = new(any)
	}
	if err := rows.Scan(holders...); err != nil {
		return false, fmt.Errorf("scan: %w", err)
	}
	return truthy(first)
}

// Numeric text can exceed floating-point range. Only the mantissa determines
// whether a valid decimal is zero.
var decimalCondition = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$`)

// An invalid guard stops the command. Reporting it as a false condition would
// tell automation that the script completed successfully.
func truthy(value any) (bool, error) {
	var text string
	switch v := value.(type) {
	case nil:
		return false, fmt.Errorf("cannot read NULL as a boolean")
	case bool:
		return v, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return !reflect.ValueOf(v).IsZero(), nil
	case float32, float64:
		n := reflect.ValueOf(v).Float()
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			return n != 0, nil
		}
	case interface{ Sign() int }:
		return v.Sign() != 0, nil
	case string:
		text = v
	case []byte:
		text = string(v)
	}
	text = strings.ToLower(strings.TrimSpace(text))
	switch text {
	case "t", "true", "y", "yes", "on":
		return true, nil
	case "f", "false", "n", "no", "off":
		return false, nil
	}
	if match := decimalCondition.FindStringSubmatch(text); match != nil {
		return strings.ContainsAny(match[1], "123456789"), nil
	}
	return false, fmt.Errorf("cannot read %T as a boolean", value)
}

func runExecStep(
	ctx context.Context, tx Execer, step Step, opts RunOptions, now func() time.Time,
	evaluation *hcl.EvalContext,
) (ExecOutcome, error) {
	reportf(opts.Report, "-- exec %q (%s:%d)\n   -> %s\n",
		step.Name, step.Range.Filename, step.Range.Start.Line, step.SQL)

	started := now()
	args, err := bindArgs(step.Args, evaluation)
	if err != nil {
		return ExecOutcome{}, fmt.Errorf("exec %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	result, err := tx.ExecContext(ctx, step.SQL, args...)
	if err != nil {
		return ExecOutcome{}, fmt.Errorf("exec %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}

	outcome := ExecOutcome{Name: step.Name, Affected: -1, Elapsed: now().Sub(started)}
	if affected, err := result.RowsAffected(); err == nil && !opts.RowCountsUnreported {
		outcome.Affected = affected
	}
	reportf(opts.Report, "-- ok (%s) | %s\n", outcome.Elapsed, describeAffected(outcome.Affected))

	if step.ExpectRows != nil {
		if outcome.Affected < 0 {
			return ExecOutcome{}, unreportedRowCount(step)
		}
		if outcome.Affected != int64(*step.ExpectRows) {
			return ExecOutcome{}, fmt.Errorf(
				"exec %q (%s:%d): expected %d rows, changed %d",
				step.Name, step.Range.Filename, step.Range.Start.Line, *step.ExpectRows, outcome.Affected)
		}
	}
	return outcome, nil
}

func describeAffected(affected int64) string {
	if affected < 0 {
		return "row count not reported"
	}
	return fmt.Sprintf("%d rows affected", affected)
}

// A successful driver rollback says nothing about implicit commits or a
// statement that ended the transaction. Include the failing step because
// expect_rows is checked only after execution.
func failedSteps(tx *sql.Tx, attempted []Step, opts RunOptions, cause error) error {
	rollbackErr := tx.Rollback()
	uncertain := rollbackErr != nil || opts.Dialect != "" && ddltx.ClassOf(opts.Dialect) != ddltx.Transactional
	var names []string
	for _, step := range attempted {
		if step.Kind == StepOutput {
			continue
		}
		names = append(names, fmt.Sprintf("%s %q", step.Kind, step.Name))
		for _, statement := range sqlutil.SplitSQLStatementsForDialect(step.SQL, opts.Dialect) {
			if txcontrol.Controls(statement, opts.Dialect) {
				uncertain = true
			}
		}
	}
	if !uncertain {
		reportf(opts.Report, "-- tx rollback\n")
		return cause
	}
	if rollbackErr != nil {
		cause = errors.Join(cause, fmt.Errorf("rollback failed: %w", rollbackErr))
	}
	warning := fmt.Sprintf("changes may remain from %s. Check these steps before retrying", strings.Join(names, ", "))
	reportf(opts.Report, "-- %s\n", warning)
	// A condition failure with possible changes must not print "Nothing to do."
	if errors.Is(cause, ErrConditionFalse) {
		return fmt.Errorf("%v. %s", cause, warning)
	}
	return fmt.Errorf("%w. %s", cause, warning)
}

func validateRowCounts(script Script, opts RunOptions) error {
	if opts.RowCountsUnreported {
		for _, step := range script.Steps {
			if step.ExpectRows != nil {
				return unreportedRowCount(step)
			}
		}
	}
	return nil
}

func unreportedRowCount(step Step) error {
	return fmt.Errorf(
		"exec %q (%s:%d): expect_rows is %d, and this driver does not report a row count, so the assertion cannot be made",
		step.Name, step.Range.Filename, step.Range.Start.Line, *step.ExpectRows)
}
