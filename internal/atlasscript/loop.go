package atlasscript

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/connector"
)

// DefaultMaxBatches bounds a walk that does not end.
//
// A keyset loop ends when a batch comes back empty, and that depends on the
// body actually removing the rows the walk selects. A body that does not --
// a next query whose predicate the body does not satisfy, a DELETE that
// matches nothing -- walks the same batch forever, holding a transaction open
// against a live database. The bound turns that from an outage into an error
// naming the script (stokaro/ptah#1017).
const DefaultMaxBatches = 10000

// LoopOutcome is what one loop did.
type LoopOutcome struct {
	// Batches is how many batches the walk produced.
	Batches int
	// Rows is how many cursor rows the walk visited across them.
	Rows int
	// Steps are the exec outcomes, in the order they ran.
	Steps   []ExecOutcome
	Elapsed time.Duration
}

// RunLoop walks an iterator and runs the body once per batch.
//
// One transaction per batch, which is the documented default and the right
// one: a purge over a million rows in a single transaction holds locks for its
// whole run and rolls back an hour of work on the last statement. Per batch,
// a failure undoes that batch and the ones before it stand -- which is why the
// report names the batch, so a rerun knows where it stopped.
func RunLoop(ctx context.Context, db Transactor, script Script, opts RunOptions) (LoopOutcome, error) {
	if script.Kind != KindLoop {
		return LoopOutcome{}, fmt.Errorf(
			"script %q is a %s script; only loop scripts run here", script.Name, script.Kind)
	}
	if script.Iterator == nil {
		return LoopOutcome{}, fmt.Errorf("loop %q has no iterator", script.Name)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	started := now()
	reportf(opts.Report, "Executing script %q (%s:%d):\n",
		script.Name, script.Range.Filename, script.Range.Start.Line)

	maxBatches := opts.MaxBatches
	if maxBatches <= 0 {
		maxBatches = DefaultMaxBatches
	}
	driver := opts.Driver
	if driver == nil {
		driver = connector.Base{}
	}

	outcome := LoopOutcome{Steps: make([]ExecOutcome, 0)}
	cursor := cty.NilVal
	for {
		if outcome.Batches >= maxBatches {
			return outcome, fmt.Errorf(
				"loop %q ran %d batches without the walk ending; the body is not consuming the rows the iterator selects",
				script.Name, outcome.Batches)
		}

		page, err := nextBatch(ctx, db, script, driver, cursor, outcome.Batches)
		if err != nil {
			return outcome, err
		}
		if len(page.Rows) == 0 {
			break
		}
		outcome.Batches++
		outcome.Rows += len(page.Rows)
		reportf(opts.Report, "-- batch %d | %d rows\n", outcome.Batches, len(page.Rows))

		// The cursor is the last row of this page: the do body reads it as
		// iterator.keyset.cursor, and the next query reads it as cursor.
		cursor, err = rowValue(script.Iterator.Cursor, page, page.Rows[len(page.Rows)-1], driver)
		if err != nil {
			return outcome, fmt.Errorf("loop %q iterator cursor: %w", script.Name, err)
		}
		batch, err := pageValue(script.Iterator, page, driver)
		if err != nil {
			return outcome, fmt.Errorf("loop %q iterator batch: %w", script.Name, err)
		}
		evaluation := bodyContext(cursor, batch, cty.NumberIntVal(int64(outcome.Batches-1)))
		if err := checkExact(script, cursor, evaluation); err != nil {
			return outcome, fmt.Errorf("loop %q batch %d: %w", script.Name, outcome.Batches, err)
		}

		steps, err := runBatch(ctx, db, script, opts, now, evaluation)
		if err != nil {
			return outcome, fmt.Errorf("loop %q batch %d: %w", script.Name, outcome.Batches, err)
		}
		outcome.Steps = append(outcome.Steps, steps...)
	}

	outcome.Elapsed = now().Sub(started)
	reportf(opts.Report, "-----\n-- %s\n-- %d batches, %d rows\n",
		outcome.Elapsed, outcome.Batches, outcome.Rows)
	return outcome, nil
}

// nextBatch runs init for the first batch and next for the rest.
//
// The next query's args are evaluated against the cursor of the page before,
// and bind in the order written. Binding the cursor row itself would position
// its columns by declaration order, so `args = [cursor.b, cursor.a]` on a
// cursor declared `a, b` would bind a and b the wrong way round.
func nextBatch(
	ctx context.Context, db Transactor, script Script, driver Driver, cursor cty.Value, batches int,
) (connector.ScannedPage, error) {
	var none connector.ScannedPage
	querier, ok := db.(Querier)
	if !ok {
		return none, fmt.Errorf("loop %q: the target cannot run the iterator's queries", script.Name)
	}
	at := func(err error) error {
		return fmt.Errorf("loop %q iterator (%s:%d): %w",
			script.Name, script.Iterator.Range.Filename, script.Iterator.Range.Start.Line, err)
	}

	query, exprs, evaluation := script.Iterator.InitSQL, script.Iterator.InitArgs, constantContext()
	if batches > 0 {
		query, exprs, evaluation = script.Iterator.NextSQL, script.Iterator.NextArgs, nextContext(cursor)
	}
	args, err := bindArgs(exprs, evaluation)
	if err != nil {
		return none, at(err)
	}

	read, err := queryPage(ctx, querier, query, args)
	if err != nil {
		return none, at(err)
	}
	reread, err := driver.RereadScanned(query, read)
	if err != nil {
		return none, at(err)
	}
	if reread == nil {
		return read, nil
	}
	second, err := runReread(ctx, db, querier, reread, args)
	if err != nil {
		return none, at(fmt.Errorf("read the stored values: %w", err))
	}
	read, err = reread.Apply(read, second)
	if err != nil {
		return none, at(err)
	}
	return read, nil
}

// nextContext is what the iterator's next query reads.
func nextContext(cursor cty.Value) *hcl.EvalContext {
	return &hcl.EvalContext{
		Variables: map[string]cty.Value{"cursor": cursor},
		Functions: argFunctions,
	}
}

// runReread runs the second query of a page. A prepared one runs in a
// transaction of its own, which only reads.
func runReread(
	ctx context.Context, db Transactor, querier Querier, reread *connector.Reread, args []any,
) (connector.ScannedPage, error) {
	if !reread.Prepared {
		return queryPage(ctx, querier, reread.Query, args)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return connector.ScannedPage{}, fmt.Errorf("open transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	statement, err := tx.PrepareContext(ctx, reread.Query)
	if err != nil {
		return connector.ScannedPage{}, err
	}
	defer func() { _ = statement.Close() }()
	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return connector.ScannedPage{}, err
	}
	defer func() { _ = rows.Close() }()
	return scanPage(rows)
}

// queryPage runs one page query and reads its rows.
func queryPage(ctx context.Context, querier Querier, query string, args []any) (connector.ScannedPage, error) {
	rows, err := querier.QueryContext(ctx, query, args...)
	if err != nil {
		return connector.ScannedPage{}, err
	}
	defer func() { _ = rows.Close() }()
	return scanPage(rows)
}

func scanPage(rows *sql.Rows) (connector.ScannedPage, error) {
	columns, err := rows.ColumnTypes()
	if err != nil {
		return connector.ScannedPage{}, fmt.Errorf("read columns: %w", err)
	}
	page := connector.ScannedPage{
		Names: make([]string, len(columns)),
		Types: make([]string, len(columns)),
		Rows:  make([][]any, 0),
	}
	for index, column := range columns {
		page.Names[index], page.Types[index] = column.Name(), column.DatabaseTypeName()
	}
	for rows.Next() {
		values := make([]any, len(columns))
		holders := make([]any, len(columns))
		for index := range values {
			holders[index] = &values[index]
		}
		if err := rows.Scan(holders...); err != nil {
			return connector.ScannedPage{}, fmt.Errorf("scan: %w", err)
		}
		page.Rows = append(page.Rows, values)
	}
	if err := rows.Err(); err != nil {
		return connector.ScannedPage{}, err
	}
	return page, nil
}

// pageValue is the page a do body reads as iterator.keyset.batch: one object
// per row, carrying the batch columns, or the cursor's when none are declared.
func pageValue(iterator *Iterator, read connector.ScannedPage, driver Driver) (cty.Value, error) {
	columns := pageShape{cursor: iterator.Cursor, batch: iterator.Batch}.batchColumns()
	rows := make([]cty.Value, 0, len(read.Rows))
	for _, row := range read.Rows {
		value, err := rowValue(columns, read, row, driver)
		if err != nil {
			return cty.NilVal, err
		}
		rows = append(rows, value)
	}
	return cty.ListVal(rows), nil
}

// checkExact binds every element the page's statements read, so that a value
// that cannot be carried exactly stops the loop before the body changes
// anything. Any other failure is left to the statement that binds it, which may
// never run.
func checkExact(script Script, cursor cty.Value, evaluation *hcl.EvalContext) error {
	var inexact *inexactError
	for _, step := range script.Steps {
		if _, err := bindArgs(step.Args, evaluation); errors.As(err, &inexact) {
			return fmt.Errorf("%s %q (%s:%d): %w",
				step.Kind, step.Name, step.Range.Filename, step.Range.Start.Line, err)
		}
	}
	if _, err := bindArgs(script.Iterator.NextArgs, nextContext(cursor)); errors.As(err, &inexact) {
		return fmt.Errorf("iterator (%s:%d): %w",
			script.Iterator.Range.Filename, script.Iterator.Range.Start.Line, err)
	}
	return nil
}

// runBatch runs the loop's body once, in its own transaction, with evaluation
// carrying the page its args read.
func runBatch(
	ctx context.Context, db Transactor, script Script, opts RunOptions, now func() time.Time,
	evaluation *hcl.EvalContext,
) ([]ExecOutcome, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("open transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	reportf(opts.Report, "-- tx open\n")
	steps, err := runExecSteps(ctx, tx, script, opts, now, evaluation)
	if err != nil {
		reportf(opts.Report, "-- tx rollback\n")
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	reportf(opts.Report, "-- tx commit\n")
	return steps, nil
}

// assertTransactor keeps the interface a *sql.DB satisfies from drifting.
var _ Transactor = (*sql.DB)(nil)
