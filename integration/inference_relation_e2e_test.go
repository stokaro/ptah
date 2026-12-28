//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/internal/embedrelease"
)

func omitInferenceSchemas(c *qt.C, path string) {
	c.Helper()
	body, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(path, []byte(strings.ReplaceAll(string(body), "  schema: public\n", "")), 0o600), qt.IsNil)
}

func TestInferencePhysicalSourceOutboxE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, url := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_shared")
	seedCLIArticles(c, ctx, db)
	first := writeCLISpec(c, "http://localhost:11434")
	second := writeCLISpecWithMetric(c, "http://localhost:11434", "l2", "v2")
	omitInferenceSchemas(c, first)
	omitInferenceSchemas(c, second)
	runInference(c, ctx, "prepare", "--spec", first, "--db-url", url, "--run-id", "one")
	runInference(c, ctx, "prepare", "--spec", second, "--db-url", url, "--run-id", "two")
	c.Assert(outboxTriggerCount(c, ctx, db), qt.Equals, 2)
	before := outboxEventCount(c, ctx, db)
	_, err := db.ExecContext(ctx, `UPDATE articles SET title = 'another' WHERE id = 1`)
	c.Assert(err, qt.IsNil)
	c.Assert(outboxEventCount(c, ctx, db), qt.Equals, before+1)
}

func TestInferenceOutboxTracksInputTextE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, url := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_text")
	seedCLIArticles(c, ctx, db)
	for _, statement := range []string{
		`CREATE EXTENSION IF NOT EXISTS citext`,
		`ALTER TABLE articles ALTER COLUMN title TYPE citext, ALTER COLUMN body TYPE json USING to_json(body)`,
	} {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil)
	}
	spec := writeCLISpec(c, "http://localhost:11434")
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", url, "--run-id", cliRunID)
	before := outboxEventCount(c, ctx, db)
	for _, change := range []string{
		`UPDATE articles SET title = upper(title) WHERE id = 1`,
		`UPDATE articles SET body = '{"x":1}' WHERE id = 2`,
		`UPDATE articles SET title = title WHERE id = 3`,
	} {
		_, err := db.ExecContext(ctx, change)
		c.Assert(err, qt.IsNil)
	}
	c.Assert(outboxEventCount(c, ctx, db), qt.Equals, before+2)
}

func TestInferencePointerWithImplicitSchemaE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, url := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_implicit")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	omitInferenceSchemas(c, spec)
	prepareAndBackfill(c, ctx, spec, url, cliRunID)
	runInference(c, ctx, "catchup", "--spec", spec, "--db-url", url, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", spec, "--db-url", url, "--run-id", cliRunID)
	assertUnreadablePointerStopsInference(c, ctx, db, spec, url)
	generation := activeGenerationFrom(c, ctx, spec, url)
	assertACutoverWithoutAWindowLeavesNoWayBack(c, ctx, db, spec, url, generation)
	assertActivePlan(c, ctx, spec, url, generation)
	next := writeCLISpecWithMetric(c, endpoint.URL, "l2", "v2")
	omitInferenceSchemas(c, next)
	assertMeasuredReplacement(c, ctx, next, url, generation)
	assertAWindowMakesTheGenerationAWayBack(c, ctx, db, spec, url, generation)
	assertRollbackMovesThePointerBack(c, ctx, spec, url, generation)
}

func assertActivePlan(c *qt.C, ctx context.Context, spec, url, generation string) {
	c.Helper()
	output := runInference(c, ctx, "plan", "--spec", spec, "--db-url", url)
	c.Assert(output, qt.Contains, "target.active_generation = "+generation+" (measured)")
	c.Assert(output, qt.Not(qt.Contains), "[retire]")
	c.Assert(output, qt.Not(qt.Contains), "[cutover]")
	_, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", url, "--current", "wrong")
	c.Assert(err, qt.ErrorMatches, "(?s).*--current.*")
}

func inferenceRunImage(c *qt.C, ctx context.Context, db *sql.DB, runID string) string {
	c.Helper()
	var value string
	c.Assert(db.QueryRowContext(ctx, `SELECT to_jsonb(r)::text FROM ptah_embedding_run r WHERE id = $1`, runID).Scan(&value), qt.IsNil)
	return value
}

func assertUnreadablePointerStopsInference(c *qt.C, ctx context.Context, db *sql.DB, spec, url string) {
	c.Helper()
	_, err := db.ExecContext(ctx, "ALTER TABLE ptah_embedding_pointer RENAME TO inaccessible_pointer")
	c.Assert(err, qt.IsNil)
	args := []string{"--spec", spec, "--db-url", url, "--run-id", cliRunID}
	for _, command := range [][]string{{"status", "--require-ready"}, {"verify"}, {"cutover"}} {
		_, readErr := runInferenceExpectingFailure(c, ctx, append(command, args...)...)
		c.Assert(readErr, qt.ErrorMatches, "(?s).*ptah_embedding_pointer.*", qt.Commentf("%v", command))
	}
	_, err = db.ExecContext(ctx, "ALTER TABLE inaccessible_pointer RENAME TO ptah_embedding_pointer")
	c.Assert(err, qt.IsNil)
}

func assertMeasuredReplacement(c *qt.C, ctx context.Context, spec, url, generation string) {
	c.Helper()
	path := filepath.Join(c.TempDir(), "release.json")
	output := runInference(c, ctx, "plan", "--spec", spec, "--db-url", url, "--evidence-file", path)
	c.Assert(output, qt.Contains, "replacing "+generation)
	body, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	var record embedrelease.Release
	c.Assert(json.Unmarshal(body, &record), qt.IsNil)
	c.Assert(record.Replaces, qt.Equals, generation)
	c.Assert(record.Target, qt.Equals, "articles.v2")
}
