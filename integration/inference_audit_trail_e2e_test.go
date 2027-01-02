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
)

// TestInferenceStatusShowsTheAuditTrailE2E takes two generations through a
// cutover and a rollback and reads the history back with status.
//
// The pointer row keeps the active and the previous generation, so after a
// rollback it looks as it did before the cutover. The trail is the one place in
// the database that says both moves happened, and who made them.
func TestInferenceStatusShowsTheAuditTrailE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_audit_trail")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	first := writeRevisionSpec(c, endpoint.URL, "1", "embedding_v1")
	second := writeRevisionSpec(c, endpoint.URL, "2", "embedding_v2")

	runToCutover(c, ctx, first, dbName, "run-first")
	runToCutover(c, ctx, second, dbName, "run-second", "--stabilize-for", "24h")
	runInference(c, ctx, "rollback", "--spec", second, "--db-url", dbName, "--to", generationFromSpec(c, first))

	trail := auditTrail(c, ctx, second, dbName, "run-second")
	c.Assert(transitionsIn(trail), qt.DeepEquals, []string{
		"claimed >prepared",
		"phase prepared>boundary_captured",
		"phase boundary_captured>backfilling",
		"claimed >backfilling",
		"checkpoint >backfilling",
		"phase backfilling>backfilled",
		"claimed >backfilled",
		"checkpoint >backfilled",
		"phase backfilled>caught_up",
		"phase caught_up>verified",
		"cutover verified>cut_over",
		"rollback cut_over>rolled_back",
	})
	c.Assert(trail[0].Actor, qt.Equals, "ptah-cli")
	c.Assert(trail[10].Actor, qt.Equals, "an operator")
	c.Assert(trail[10].Detail, qt.Contains, "queries read generation "+generationFromSpec(c, second)+", which replaced "+generationFromSpec(c, first))
	c.Assert(trail[11].Detail, qt.Contains, "queries read generation "+generationFromSpec(c, first)+" again")
	returned := auditTrail(c, ctx, first, dbName, "run-first")
	c.Assert(returned[len(returned)-1].Kind, qt.Equals, "rollback")

	text := runInference(c, ctx, "status", "--spec", second, "--db-url", dbName, "--run-id", "run-second", "--events", "1")
	c.Assert(text, qt.Contains, "audit trail, newest 1 of 12:")
	c.Assert(text, qt.Contains, " rollback cut_over -> rolled_back by ptah-cli, fencing token ")
	c.Assert(text, qt.Not(qt.Contains), " cutover verified")
	c.Assert(runInference(c, ctx, "status", "--spec", second, "--db-url", dbName, "--run-id", "run-second", "--events", "0"),
		qt.Not(qt.Contains), "audit trail")
}

// TestInferenceACutoverStandsWhenItsAuditEventIsLostE2E drops the trail's table
// before a cutover. The pointer has moved by the time the event is written, so
// the command reports the gap and succeeds.
func TestInferenceACutoverStandsWhenItsAuditEventIsLostE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_audit_gap")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	prepareAndBackfill(c, ctx, spec, dbName, cliRunID)
	runInference(c, ctx, "catchup", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID)
	digest := planDigestOf(c, ctx, spec, dbName)
	_, err := db.ExecContext(ctx, `ALTER TABLE ptah_embedding_event RENAME TO lost_events`)
	c.Assert(err, qt.IsNil)

	output := runInference(c, ctx, "cutover", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID,
		"--approve", digest, "--approver", "an operator")

	c.Assert(output, qt.Contains, `warning: run `+cliRunID+`: the audit event "cutover" was not written, and the step it records is done: `)
	c.Assert(output, qt.Contains, "queries now read generation ")
	var active string
	c.Assert(db.QueryRowContext(ctx, `SELECT active_generation FROM ptah_embedding_pointer`).Scan(&active), qt.IsNil)
	c.Assert(active, qt.Equals, generationFromSpec(c, spec))
}

// TestInferenceStatusReportsATrailItCannotReadE2E takes the trail's table away
// from a run that is ready. The state and the readiness are what a rollout waits
// for, so they are printed and the gate opens.
func TestInferenceStatusReportsATrailItCannotReadE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_audit_unread")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	address := []string{"status", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID, "--require-ready"}
	prepareAndBackfill(c, ctx, spec, dbName, cliRunID)
	runInference(c, ctx, "catchup", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", spec, "--db-url", dbName, "--run-id", cliRunID)
	_, err := db.ExecContext(ctx, `ALTER TABLE ptah_embedding_event RENAME TO lost_events`)
	c.Assert(err, qt.IsNil)

	text := runInference(c, ctx, address...)
	body := runInference(c, ctx, append(address, "--format", "json")...)

	c.Assert(text, qt.Contains, "warning: the audit trail is not shown: ")
	c.Assert(text, qt.Contains, `relation "ptah_embedding_event" does not exist`)
	c.Assert(text, qt.Contains, "verified: true, cutover ready: true")
	var document struct {
		Readiness struct {
			CutoverReady bool `json:"cutover_ready"`
		} `json:"readiness"`
		Events      []trailEntry `json:"events"`
		EventsError string       `json:"events_error"`
	}
	c.Assert(json.Unmarshal([]byte(body), &document), qt.IsNil, qt.Commentf("%s", body))
	c.Assert(document.Readiness.CutoverReady, qt.IsTrue)
	c.Assert(document.Events, qt.IsNotNil)
	c.Assert(document.Events, qt.HasLen, 0)
	c.Assert(document.EventsError, qt.Contains, `relation "ptah_embedding_event" does not exist`)
}

// TestInferenceAProvidersRefusalKeepsNoRowTextE2E stops a backfill at an endpoint
// that quotes the row it refuses. The reason is stored on the run and in its trail,
// and the row is not.
func TestInferenceAProvidersRefusalKeepsNoRowTextE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_audit_refusal")
	seedCLIArticles(c, ctx, db)
	_, err := db.ExecContext(ctx, `UPDATE articles SET body = 'Discharge letter for Jane Doe, "acute" appendicitis'`)
	c.Assert(err, qt.IsNil)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Input []string `json:"input"`
		}
		c.Check(json.NewDecoder(r.Body).Decode(&request), qt.IsNil)
		w.WriteHeader(http.StatusBadRequest)
		c.Check(json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": "moderation stopped " + request.Input[0]}}), qt.IsNil)
	}))
	defer endpoint.Close()
	address := []string{"--spec", writeCLISpec(c, endpoint.URL), "--db-url", dbName, "--run-id", cliRunID}
	runInference(c, ctx, append([]string{"prepare"}, address...)...)

	output, err := runInferenceExpectingFailure(c, ctx, append([]string{"backfill"}, address...)...)

	c.Assert(err, qt.ErrorMatches, `.* answered 400: moderation stopped \[input\]`)
	c.Assert(output, qt.Not(qt.Contains), "Jane")
	var onRun, inTrail string
	c.Assert(db.QueryRowContext(ctx, `SELECT r.failure_detail, e.detail FROM ptah_embedding_run r
		JOIN ptah_embedding_event e ON e.run_id = r.id AND e.kind = 'failed'`).Scan(&onRun, &inTrail), qt.IsNil)
	c.Assert(onRun, qt.Matches, `.* answered 400: moderation stopped \[input\]`)
	c.Assert(inTrail, qt.Equals, onRun)
}

// TestInferenceARetirementNamesItsApproverE2E destroys a generation that was never
// active. The trail of its run names the person who approved that, as it does for a
// cutover.
func TestInferenceARetirementNamesItsApproverE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_audit_retire")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	prepareAndBackfill(c, ctx, spec, dbName, cliRunID)
	generation := generationFromSpec(c, spec)
	digest := retirementDigestOf(c, ctx, spec, dbName, generation)

	runInference(c, ctx, "retire", "--spec", spec, "--db-url", dbName, "--generation", generation,
		"--approve", digest, "--approver", "an operator")

	var actor string
	c.Assert(db.QueryRowContext(ctx, `SELECT actor FROM ptah_embedding_event WHERE run_id = $1 AND kind = 'retired'`, cliRunID).
		Scan(&actor), qt.IsNil)
	c.Assert(actor, qt.Equals, "an operator")
}

// runToCutover takes one generation from prepare to the active pointer.
func runToCutover(c *qt.C, ctx context.Context, spec, dbURL, runID string, flags ...string) {
	c.Helper()
	address := []string{"--spec", spec, "--db-url", dbURL, "--run-id", runID}
	prepareAndBackfill(c, ctx, spec, dbURL, runID)
	runInference(c, ctx, append([]string{"catchup"}, address...)...)
	runInference(c, ctx, append([]string{"verify"}, address...)...)
	refused, err := runInferenceExpectingFailure(c, ctx, append([]string{"cutover"}, address...)...)
	c.Assert(err, qt.IsNotNil)
	approve := []string{"--approve", planDigestFrom(c, refused), "--approver", "an operator"}
	runInference(c, ctx, append(append([]string{"cutover"}, address...), append(approve, flags...)...)...)
}

// trailEntry is what a script reads of one event.
type trailEntry struct {
	Sequence int    `json:"sequence"`
	Kind     string `json:"kind"`
	Actor    string `json:"actor"`
	From     string `json:"from_phase"`
	To       string `json:"to_phase"`
	Detail   string `json:"detail"`
}

// auditTrail reads a run's whole trail through the command.
func auditTrail(c *qt.C, ctx context.Context, spec, dbURL, runID string) []trailEntry {
	c.Helper()
	output := runInference(c, ctx, "status", "--spec", spec, "--db-url", dbURL,
		"--run-id", runID, "--events", "1000", "--format", "json")
	var document struct {
		Events []trailEntry `json:"events"`
	}
	c.Assert(json.Unmarshal([]byte(output), &document), qt.IsNil, qt.Commentf("%s", output))
	return document.Events
}

// transitionsIn renders what each event says moved.
func transitionsIn(trail []trailEntry) []string {
	lines := make([]string, 0, len(trail))
	for _, entry := range trail {
		lines = append(lines, entry.Kind+" "+entry.From+">"+entry.To)
	}
	return lines
}
