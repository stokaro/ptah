//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedpg"
	"ptah.run/internal/embedrelease"
)

// Keep each variant separate from the source document, even when one
// scenario prepares multiple generations.
func writeInferenceVariant(c *qt.C, body []byte) string {
	c.Helper()
	dir := c.TempDir()
	root, err := os.OpenRoot(dir)
	c.Assert(err, qt.IsNil)
	defer root.Close()
	c.Assert(root.WriteFile("spec.yaml", body, 0o600), qt.IsNil)
	return filepath.Join(dir, "spec.yaml")
}

func omitInferenceSchemas(c *qt.C, path string) string {
	c.Helper()
	body, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	return writeInferenceVariant(c, []byte(strings.ReplaceAll(string(body), "  schema: public\n", "")))
}

func TestInferencePhysicalSourceOutboxE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, address := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_shared")
	seedCLIArticles(c, ctx, db)
	first := writeCLISpec(c, "http://localhost:11434")
	second := writeCLISpecWithMetric(c, "http://localhost:11434", "l2", "v2")
	first = omitInferenceSchemas(c, first)
	second = omitInferenceSchemas(c, second)
	runInference(c, ctx, "prepare", "--spec", first, "--db-url", address, "--run-id", "one")
	runInference(c, ctx, "prepare", "--spec", second, "--db-url", address, "--run-id", "two")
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
	db, address := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_text")
	seedCLIArticles(c, ctx, db)
	for _, statement := range []string{
		`CREATE EXTENSION IF NOT EXISTS citext`,
		`ALTER TABLE articles ALTER COLUMN title TYPE citext, ALTER COLUMN body TYPE json USING to_json(body)`,
	} {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil)
	}
	spec := writeCLISpec(c, "http://localhost:11434")
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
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
	db, address := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_implicit")
	seedCLIArticles(c, ctx, db)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	spec = omitInferenceSchemas(c, spec)
	prepareAndBackfill(c, ctx, spec, address, cliRunID)
	runInference(c, ctx, "catchup", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
	assertUnreadablePointerStopsInference(c, ctx, db, spec, address)
	generation := activeGenerationFrom(c, ctx, spec, address)
	assertACutoverWithoutAWindowLeavesNoWayBack(c, ctx, db, spec, address, generation)
	assertActivePlan(c, ctx, spec, address, generation)
	next := writeCLISpecWithMetric(c, endpoint.URL, "l2", "v2")
	next = omitInferenceSchemas(c, next)
	assertMeasuredReplacement(c, ctx, next, address, generation)
	assertAWindowMakesTheGenerationAWayBack(c, ctx, db, spec, address, generation)
	assertRollbackMovesThePointerBack(c, ctx, spec, address, generation)
}

func assertActivePlan(c *qt.C, ctx context.Context, spec, address, generation string) {
	c.Helper()
	output := runInference(c, ctx, "plan", "--spec", spec, "--db-url", address)
	c.Assert(output, qt.Contains, "target.active_generation = "+generation+" (measured)")
	c.Assert(output, qt.Not(qt.Contains), "[retire]")
	c.Assert(output, qt.Not(qt.Contains), "[cutover]")
	_, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", address, "--current", "wrong")
	c.Assert(err, qt.ErrorMatches, "(?s).*--current.*")
}

func inferenceRunImage(c *qt.C, ctx context.Context, db *sql.DB, runID string) string {
	c.Helper()
	var value string
	c.Assert(db.QueryRowContext(ctx, `SELECT to_jsonb(r)::text FROM ptah_embedding_run r WHERE id = $1`, runID).Scan(&value), qt.IsNil)
	return value
}

func assertUnreadablePointerStopsInference(c *qt.C, ctx context.Context, db *sql.DB, spec, address string) {
	c.Helper()
	_, err := db.ExecContext(ctx, "ALTER TABLE ptah_embedding_pointer RENAME TO inaccessible_pointer")
	c.Assert(err, qt.IsNil)
	args := []string{"--spec", spec, "--db-url", address, "--run-id", cliRunID}
	for _, command := range [][]string{{"status", "--require-ready"}, {"verify"}, {"cutover"}} {
		_, readErr := runInferenceExpectingFailure(c, ctx, append(command, args...)...)
		c.Assert(readErr, qt.ErrorMatches, "(?s).*ptah_embedding_pointer.*", qt.Commentf("%v", command))
	}
	_, err = db.ExecContext(ctx, "ALTER TABLE inaccessible_pointer RENAME TO ptah_embedding_pointer")
	c.Assert(err, qt.IsNil)
}

func assertMeasuredReplacement(c *qt.C, ctx context.Context, spec, address, generation string) {
	c.Helper()
	path := filepath.Join(c.TempDir(), "release.json")
	output := runInference(c, ctx, "plan", "--spec", spec, "--db-url", address, "--evidence-file", path)
	c.Assert(output, qt.Contains, "replacing "+generation)
	body, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	var record embedrelease.Release
	c.Assert(json.Unmarshal(body, &record), qt.IsNil)
	c.Assert(record.Replaces, qt.Equals, generation)
	c.Assert(record.Target, qt.Equals, "articles.v2")
}

func TestInferenceCanonicalPostgreSQLTextE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, address := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_canonical")
	for _, statement := range []string{
		`CREATE EXTENSION IF NOT EXISTS vector`,
		`CREATE TABLE articles (
			id bigint, uid uuid, day date, code char(5), data bytea, stamp timestamp,
			title timestamptz, body interval, updated_at timestamptz,
			PRIMARY KEY (id, uid, day, code, data, stamp))`,
		`INSERT INTO articles VALUES (4, '8ba6e3d0-2688-4656-9aa4-cfd049386340', '2026-02-01',
			'abc', decode('0011ff', 'hex'), '2026-02-01 01:02:03', '2026-02-01 07:00:00+07',
			'2 days 3 hours', '2026-02-01 10:11:12+00')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil)
	}
	const keys = "id, uid, day, code, data, stamp"
	spec := embedgen.Spec{Source: embedgen.Source{
		Table: "articles", KeyFields: strings.Split(keys, ", "), InputFields: []string{"title", "body"},
		VersionStrategy: embedgen.VersionUpdatedAt, VersionField: "updated_at",
	}}
	tokyo := inferenceSessionURL(c, address, "Asia/Tokyo", "sql_standard")
	utc := inferenceSessionURL(c, address, "UTC", "postgres")
	c.Assert(inferenceInputHash(c, ctx, tokyo, spec), qt.Equals, inferenceInputHash(c, ctx, utc, spec))

	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	path := writeSchemaScopedSpec(c, endpoint.URL, "public")
	body, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	body = []byte(strings.Replace(string(body), "key_fields: [id]", "key_fields: ["+keys+"]", 1))
	path = writeInferenceVariant(c, body)
	prepareAndBackfill(c, ctx, path, tokyo, cliRunID)
	_, err = db.ExecContext(ctx, `UPDATE articles SET body = '3 days', updated_at = '2026-02-02 10:11:12+00'`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	runInference(c, ctx, "catchup", "--spec", path, "--db-url", utc, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", path, "--db-url", tokyo, "--run-id", cliRunID)
}

func inferenceSessionURL(c *qt.C, address, zone, interval string) string {
	c.Helper()
	u, err := url.Parse(address)
	c.Assert(err, qt.IsNil)
	q := u.Query()
	q.Set("TimeZone", zone)
	q.Set("intervalstyle", interval)
	u.RawQuery = q.Encode()
	return u.String()
}

func inferenceInputHash(c *qt.C, ctx context.Context, address string, spec embedgen.Spec) string {
	c.Helper()
	backend, err := embedpg.Open(ctx, address)
	c.Assert(err, qt.IsNil)
	defer backend.Close()
	source, err := backend.NewSource(spec)
	c.Assert(err, qt.IsNil)
	page, err := source.Scan(ctx, nil, 2)
	c.Assert(err, qt.IsNil)
	c.Assert(page.Rows, qt.HasLen, 1)
	row := page.Rows[0]
	reread, versions, err := source.Current(ctx, [][]string{row.Key})
	c.Assert(err, qt.IsNil)
	c.Assert(reread, qt.DeepEquals, page.Rows)
	c.Assert(versions, qt.DeepEquals, page.Versions)
	input, err := spec.CanonicalInputs(row)
	c.Assert(err, qt.IsNil)
	return spec.SourceInputHash(input.Whole)
}

// A numeric primary key can change spelling without changing its PostgreSQL
// equality. The old key's delete and the new key's upsert share a batch.
func TestInferenceRenamedKeyKeepsItsFreshVectorE2E(t *testing.T) {
	for _, test := range []struct{ name, target, table string }{
		{"source columns", "table: articles", "articles"},
		{"own table", "table: article_vectors\n  layout: own_table", "article_vectors"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			db, address := freshOutboxOwnershipDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_rename")
			for _, statement := range []string{
				`CREATE EXTENSION IF NOT EXISTS vector`,
				`CREATE TABLE articles (id numeric PRIMARY KEY, title text, body text, updated_at text)`,
				`INSERT INTO articles VALUES (1.0, 'old', 'details', '2026-01-01T00:00:00Z')`,
			} {
				_, err := db.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil)
			}
			endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
			defer endpoint.Close()
			path := writeSchemaScopedSpec(c, endpoint.URL, "public")
			body, err := os.ReadFile(path)
			c.Assert(err, qt.IsNil)
			body = []byte(strings.Replace(string(body), "table: articles\n  column:", test.target+"\n  column:", 1))
			path = writeInferenceVariant(c, body)
			prepareAndBackfill(c, ctx, path, address, cliRunID)
			_, err = db.ExecContext(ctx, `UPDATE articles SET id = 1.00, title = 'new', updated_at = '2026-01-02T00:00:00Z'`)
			c.Assert(err, qt.IsNil)
			settleChanges(c, ctx, db)
			runInference(c, ctx, "catchup", "--spec", path, "--db-url", address, "--run-id", cliRunID)
			var key string
			c.Assert(db.QueryRowContext(ctx, "SELECT id::text FROM "+test.table+" WHERE embedding IS NOT NULL").Scan(&key), qt.IsNil)
			c.Assert(key, qt.Equals, "1.00")
			runInference(c, ctx, "verify", "--spec", path, "--db-url", address, "--run-id", cliRunID)
		})
	}
}

func TestInferenceImplicitOwnedTargetE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, address := freshSourceOnlyDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_new_owned")
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpecOwningItsTable(c, endpoint.URL, ownedTargetTable)
	spec = omitInferenceSchemas(c, spec)
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
	prepareAndBackfill(c, ctx, spec, address, cliRunID)
	runInference(c, ctx, "catchup", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
	runInference(c, ctx, "verify", "--spec", spec, "--db-url", address, "--run-id", cliRunID)
	digest := planDigestOf(c, ctx, spec, address)
	runInference(c, ctx, "cutover", "--spec", spec, "--db-url", address, "--run-id", cliRunID,
		"--approve", digest, "--approver", "an operator")
	var schema string
	c.Assert(db.QueryRowContext(ctx, `SELECT target_schema FROM ptah_embedding_pointer WHERE target_table = $1`,
		ownedTargetTable).Scan(&schema), qt.IsNil)
	c.Assert(schema, qt.Equals, "public")
}
