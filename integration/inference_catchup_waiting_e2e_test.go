//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/internal/jsonreport"
)

// TestInferenceCatchUpNamesTheChangesAnOpenTransactionHoldsE2E holds a
// transaction open on the server while the source changes.
//
// The pass cannot read past that transaction, so it ends with the change
// unprocessed. It succeeds, because there is nothing wrong with the run, and it
// has to say that the change waits: otherwise an operator reads a finished
// catch-up and learns about the change from a refused rollback.
func TestInferenceCatchUpNamesTheChangesAnOpenTransactionHoldsE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_catchup_waiting")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	specPath := writeCLISpec(c, endpoint.URL)
	prepareAndBackfill(c, ctx, specPath, dbName, cliRunID)

	holder, err := db.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	defer func() { _ = holder.Rollback() }()
	// The transaction touches no table of the run. Its identity alone holds the
	// changes that come after it.
	_, err = holder.ExecContext(ctx, `SELECT pg_current_xact_id()`)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(ctx, `UPDATE articles SET title = 'First rewritten', updated_at = '9' WHERE id = 1`)
	c.Assert(err, qt.IsNil)

	c.Assert(runInference(c, ctx, "catchup", "--spec", specPath, "--db-url", dbName, "--run-id", cliRunID), qt.Contains,
		"1 committed change(s) wait for an older transaction that is still open on the server; "+
			"run catchup again after it ends")
	header := jsonreport.Header{ContractVersion: 1, Command: "inference catchup"}
	c.Assert(catchUpCounts(c, ctx, specPath, dbName), qt.DeepEquals, catchUpReport{Header: header, RunID: cliRunID, Waiting: new(1), Held: new(1)})

	c.Assert(holder.Rollback(), qt.IsNil)
	settleChanges(c, ctx, db)
	c.Assert(catchUpCounts(c, ctx, specPath, dbName), qt.DeepEquals, catchUpReport{Header: header, RunID: cliRunID, Changed: 1, Waiting: new(0), Held: new(0)})
	c.Assert(runInference(c, ctx, "catchup", "--spec", specPath, "--db-url", dbName, "--run-id", cliRunID),
		qt.Not(qt.Contains), "wait")
}

// catchUpReport is what a script reads from catchup --format json.
type catchUpReport struct {
	jsonreport.Header
	RunID   string `json:"run_id"`
	Changed int    `json:"changed_rows"`
	Waiting *int   `json:"waiting_changes"`
	Held    *int   `json:"held_changes"`
}

// catchUpCounts runs one pass and reads its document.
func catchUpCounts(c *qt.C, ctx context.Context, specPath, dbURL string) catchUpReport {
	c.Helper()
	output := runInference(c, ctx, "catchup", "--spec", specPath, "--db-url", dbURL,
		"--run-id", cliRunID, "--format", "json")
	var report catchUpReport
	c.Assert(json.Unmarshal([]byte(output), &report), qt.IsNil, qt.Commentf("%s", output))
	return report
}
