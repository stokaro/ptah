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

	if len(script.Guards) != 0 {
		if err := checkGuards(ctx, db, script.Guards, opts); err != nil {
			return LoopOutcome{}, err
		}
	}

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

		read, err := readBatch(ctx, db, script, opts, driver, cursor, outcome.Batches)
		if err != nil {
			return outcome, err
		}
		if read.rows == 0 {
			break
		}
		outcome.Batches++
		outcome.Rows += read.rows
		cursor = read.cursor

		steps, err := runBatch(ctx, db, script, opts, now, read.evaluation)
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

// batch is one page the iterator read, as the do body and the next query read
// it.
type batch struct {
	rows       int
	cursor     cty.Value
	evaluation *hcl.EvalContext
}

// readBatch reads the page after cursor, the one at index, which counts from 0.
//
// It reads in a transaction of its own and commits only once the page can be
// carried exactly. An iterator query can write, as DELETE ... RETURNING does,
// and a page that stops the loop then keeps its rows.
func readBatch(
	ctx context.Context, db Transactor, script Script, opts RunOptions, driver Driver, cursor cty.Value, index int,
) (batch, error) {
	var none batch
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return none, fmt.Errorf("loop %q iterator: open transaction: %w", script.Name, err)
	}
	defer func() { _ = tx.Rollback() }()

	page, err := nextPage(ctx, db, tx, script, driver, cursor, index)
	if err != nil {
		return none, err
	}
	read := batch{rows: len(page.Rows)}
	if read.rows > 0 {
		reportf(opts.Report, "-- batch %d | %d rows\n", index+1, read.rows)
		// The cursor is the last row of this page: the do body reads it as
		// iterator.keyset.cursor, and the next query reads it as cursor.
		read.cursor, err = rowValue(script.Iterator.Cursor, page, page.Rows[len(page.Rows)-1], driver)
		if err != nil {
			return none, fmt.Errorf("loop %q iterator cursor: %w", script.Name, err)
		}
		values, err := pageValue(script.Iterator, page, driver)
		if err != nil {
			return none, fmt.Errorf("loop %q iterator batch: %w", script.Name, err)
		}
		read.evaluation = bodyContext(read.cursor, values, cty.NumberIntVal(int64(index)))
		if err := checkExact(script, read.cursor, read.evaluation); err != nil {
			return none, fmt.Errorf("loop %q batch %d: %w", script.Name, index+1, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return none, fmt.Errorf("loop %q iterator: commit: %w", script.Name, err)
	}
	return read, nil
}

// nextPage runs init for the first page and next for the rest.
//
// The next query's args are evaluated against the cursor of the page before,
// and bind in the order written. Binding the cursor row itself would position
// its columns by declaration order, so `args = [cursor.b, cursor.a]` on a
// cursor declared `a, b` would bind a and b the wrong way round.
func nextPage(
	ctx context.Context, db Transactor, tx *sql.Tx, script Script, driver Driver, cursor cty.Value, index int,
) (connector.ScannedPage, error) {
	var none connector.ScannedPage
	at := func(err error) error {
		return fmt.Errorf("loop %q iterator (%s:%d): %w",
			script.Name, script.Iterator.Range.Filename, script.Iterator.Range.Start.Line, err)
	}

	query, exprs, evaluation := script.Iterator.InitSQL, script.Iterator.InitArgs, constantContext()
	if index > 0 {
		query, exprs, evaluation = script.Iterator.NextSQL, script.Iterator.NextArgs, nextContext(cursor)
	}
	args, err := bindArgs(exprs, evaluation)
	if err != nil {
		return none, at(err)
	}

	// A query the engine refuses inside a transaction runs on its own.
	var querier Querier = tx
	if outside, ok := db.(Querier); ok && driver.RunsOutsideTransaction(query) {
		querier = outside
	}
	run := func(query string) (connector.ScannedPage, error) {
		if driver.PreparesPages() {
			return preparedPage(ctx, tx, query, args)
		}
		return queryPage(ctx, querier, query, args)
	}
	read, err := run(query)
	if err != nil {
		return none, at(err)
	}
	reread := driver.RereadScanned(query, read)
	if reread == nil {
		return read, nil
	}
	// A query that cannot be read twice keeps its first page, and binding a
	// value the driver changed stops the loop.
	second, err := run(reread.Query)
	if err != nil {
		return read, nil
	}
	return reread.Apply(read, second), nil
}

// nextContext is what the iterator's next query reads.
func nextContext(cursor cty.Value) *hcl.EvalContext {
	return &hcl.EvalContext{
		Variables: map[string]cty.Value{"cursor": cursor},
		Functions: argFunctions,
	}
}

// queryPage runs one page query on querier and reads its rows.
func queryPage(ctx context.Context, querier Querier, query string, args []any) (connector.ScannedPage, error) {
	rows, err := querier.QueryContext(ctx, query, args...)
	if err != nil {
		return connector.ScannedPage{}, err
	}
	defer func() { _ = rows.Close() }()
	return scanPage(rows)
}

// preparedPage is queryPage through a prepared statement.
func preparedPage(ctx context.Context, tx *sql.Tx, query string, args []any) (connector.ScannedPage, error) {
	statement, err := tx.PrepareContext(ctx, query)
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

// checkGuards closes its transaction before the iterator requests a connection.
func checkGuards(ctx context.Context, db Transactor, guards []Step, opts RunOptions) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("open guard transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, guard := range guards {
		if err := runCondition(ctx, tx, guard, opts, constantContext()); err != nil {
			return err
		}
	}
	return tx.Rollback()
}
