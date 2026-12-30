package atlasscript

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"time"

	"github.com/hashicorp/hcl/v2"

	"ptah.run/internal/connector"
	"ptah.run/migration/migrator"
)

// Querier is the read half of a database connection.
//
// An interface rather than the connection type, because a query script needs
// nothing else and a narrow dependency is what lets the executor be tested
// without a server. QueryContext accepts writes too. The caller must supply
// an isolated read-only session as well as validating the statement.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Result is what one query step produced.
type Result struct {
	// Columns are the column names the database reported, in order.
	Columns []string
	// Rows are the values, masked, as strings. Strings because a report is
	// text: a mask rewrites a value into something that is no longer the
	// column's type, and carrying the original type after masking would invite
	// a consumer to read it back as one.
	Rows [][]string
	// Elapsed is how long the statement took.
	Elapsed time.Duration
}

// Driver answers what the target's driver did to a value it scanned, which
// decides what a loop binds back. An engine's [connector.Service] is one.
type Driver interface {
	RunsOutsideTransaction(query string) bool
	PreparesPages() bool
	RereadScanned(query string, page connector.ScannedPage) *connector.Reread
	BindScanned(databaseType string, value any) (any, error)
	BindText(databaseType string, value any) any
}

// RunOptions configures a run.
type RunOptions struct {
	// Trace collects step results for machine-readable reports.
	Trace *Trace
	stop  *bool
	// Dialect and ServerVersion select the query and rollback rules.
	Dialect       string
	ServerVersion string
	// ProviderReadOnly delegates query validation to a provider's read-only handle.
	ProviderReadOnly bool
	// Report receives the per-step report. Nil discards it, which is --quiet.
	Report io.Writer
	// Out receives query results and output messages.
	Out io.Writer
	// Now supplies the clock, so a test can assert on a report without its
	// timings changing between runs.
	Now func() time.Time
	// MaxBatches is an optional caller limit. Zero permits any advancing walk.
	MaxBatches int
	// RowCountsUnreported says the driver answers a write with a row count it
	// did not measure, so every exec step reads its count as not reported: the
	// report says so, and an expect_rows assertion is refused rather than
	// judged against the number. The caller knows its driver; a script cannot.
	RowCountsUnreported bool
	// Driver is the target's driver. A loop needs it to bind a page's values
	// back as the database holds them; nil reads every value as scanned
	// exactly.
	Driver Driver
}

// RunQuery runs a read-only script. Exec and loop scripts go through
// their transaction runners because they can change data.
func RunQuery(ctx context.Context, db Querier, script Script, opts RunOptions) ([]Result, error) {
	if script.Kind != KindQuery {
		return nil, fmt.Errorf(
			"script %q is a %s script; only query scripts run here, because exec and loop change data",
			script.Name, script.Kind)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	started := now()
	reportf(opts.Report, "Executing script %q (%s:%d):\n",
		script.Name, script.Range.Filename, script.Range.Start.Line)

	results := make([]Result, 0, len(script.Steps))
	statements := 0
	evaluation := attachBindings(constantContext(), script.bindings)
	for _, step := range script.Steps {
		if err := validateQueryStep(step, opts); err != nil {
			return nil, err
		}
		switch step.Kind {
		case StepOutput, StepLog:
			if err := writeMessage(opts, step, evaluation); err != nil {
				return nil, err
			}
			continue
		case StepQuery:
			result, err := runQueryStep(ctx, db, step, opts, now, evaluation)
			if err != nil {
				return nil, err
			}
			if len(step.rows) == 0 {
				results = append(results, result)
			}
			statements++
		case StepBreak:
			stop, err := shouldStop(ctx, db, step, opts, evaluation)
			if err != nil {
				return nil, err
			}
			if stop {
				return results, nil
			}
		default:
			// A condition decides whether the rest runs and an exec changes
			// data. Skipping either would run a partial script and report it as
			// a whole one, which is the failure mode a report exists to prevent.
			return nil, fmt.Errorf(
				"script %q has a %s step at %s:%d, which the query path does not run",
				script.Name, step.Kind, step.Range.Filename, step.Range.Start.Line)
		}
	}

	reportf(opts.Report, "-----\n-- %s\n-- %d statements\n", now().Sub(started), statements)
	return results, nil
}

func runQueryStep(
	ctx context.Context, db Querier, step Step, opts RunOptions, now func() time.Time,
	evaluation *hcl.EvalContext,
) (Result, error) {
	if len(step.rows) > 0 {
		return bindQuery(ctx, db, step, opts, evaluation)
	}
	reportf(opts.Report, "-- query %q (%s:%d)\n   -> %s\n",
		step.Name, step.Range.Filename, step.Range.Start.Line, step.SQL)

	started := now()
	args, err := bindArgs(step.Args, evaluation)
	if err != nil {
		return Result{}, fmt.Errorf("query %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	rows, err := db.QueryContext(ctx, step.SQL, args...)
	if err != nil {
		return Result{}, fmt.Errorf("query %q (%s:%d): %w",
			step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	defer func() { _ = rows.Close() }()

	columns, err := rows.Columns()
	if err != nil {
		return Result{}, fmt.Errorf("query %q: read columns: %w", step.Name, err)
	}

	masks, err := bindMasks(step.Masks, columns)
	if err != nil {
		return Result{}, fmt.Errorf("query %q: %w", step.Name, err)
	}

	result := Result{Columns: columns, Rows: make([][]string, 0)}
	for rows.Next() {
		values := make([]any, len(columns))
		holders := make([]any, len(columns))
		for index := range values {
			holders[index] = &values[index]
		}
		if err := rows.Scan(holders...); err != nil {
			return Result{}, fmt.Errorf("query %q: scan: %w", step.Name, err)
		}
		masked := make([]string, len(columns))
		for index, column := range columns {
			masked[index] = masks.Apply(column, renderValue(values[index]))
		}
		result.Rows = append(result.Rows, masked)
	}
	// Checked after the loop rather than only at the end of the function: a
	// result set that failed mid-read reports its error here, and returning the
	// rows read so far would be a truncated report that looks complete.
	if err := rows.Err(); err != nil {
		return Result{}, fmt.Errorf("query %q: %w", step.Name, err)
	}
	result.Elapsed = now().Sub(started)

	reportf(opts.Report, "-- ok (%s) | %d rows\n", result.Elapsed, len(result.Rows))
	opts.Trace.recordQuery(result, step)
	if err := writeResult(opts.Out, result, step.format); err != nil {
		return Result{}, fmt.Errorf("query %q: write CSV: %w", step.Name, err)
	}
	return result, nil
}

// renderValue turns a scanned value into the text a report carries.
//
// A NULL becomes the empty string rather than the word "NULL": the report is
// CSV, and a literal NULL is indistinguishable from a column whose value is the
// four characters. Bytes become their string form, which is what a driver hands
// back for a text column on several engines.
func renderValue(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case []byte:
		return string(typed)
	case string:
		return typed
	default:
		return fmt.Sprint(typed)
	}
}

// writeCSV writes a result as comma-separated rows.
func writeCSV(out io.Writer, result Result) error {
	if out == nil {
		return nil
	}
	writer := csv.NewWriter(out)
	if result.Columns != nil {
		if err := writer.Write(result.Columns); err != nil {
			return err
		}
	}
	return writer.WriteAll(result.Rows)
}

func writeMessage(opts RunOptions, step Step, eval *hcl.EvalContext) error {
	message, err := step.message(eval)
	if err != nil {
		return err
	}
	if opts.Trace != nil {
		if step.Kind == StepLog {
			opts.Trace.Messages = append(opts.Trace.Messages, message)
		} else {
			opts.Trace.Outputs = append(opts.Trace.Outputs, message)
		}
	}
	if step.Kind == StepLog {
		reportf(opts.Report, "%s\n", message)
		return nil
	}
	reportf(opts.Report, "-- output (%s:%d)\n", step.Range.Filename, step.Range.Start.Line)
	if opts.Out == nil {
		return nil
	}
	if _, err := fmt.Fprintln(opts.Out, message); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}

func reportf(out io.Writer, format string, args ...any) {
	if out == nil {
		return
	}
	fmt.Fprintf(out, format, args...)
}

// Validate the SQL just before the step runs. A break can have a SQL
// predicate even when the query rows themselves are provider-managed.
func validateQueryStep(step Step, opts RunOptions) error {
	switch step.Kind {
	case StepQuery:
		if opts.ProviderReadOnly {
			return nil
		}
	case StepBreak:
		if step.SQL == "" {
			return nil
		}
	default:
		return nil
	}
	err := migrator.ValidateReadOnlyQuery(step.SQL, opts.Dialect, opts.ServerVersion)
	if err != nil && step.Kind == StepQuery {
		return fmt.Errorf("query %q (%s:%d): %w", step.Name, step.Range.Filename, step.Range.Start.Line, err)
	}
	return err
}
