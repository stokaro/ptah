//go:build integration

// A target column the application already has.
//
// stokaro/ptah#8921: `prepare` added the generation's columns with
// `ADD COLUMN IF NOT EXISTS`, adopted an `embedding` column the application was
// filling, and the backfill replaced every vector in it. There was no previous
// generation to roll back to. A column Ptah cannot show to be its own is
// refused before anything changes, and the plan names the same condition.

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/dbtarget"
)

// TestInferenceRefusesAColumnTheApplicationAlreadyUsesE2E refuses a column
// holding vectors or bookkeeping Ptah did not write, and one of another type or
// dimension, from the plan and from prepare, and leaves the table and its
// comment as they were.
func TestInferenceRefusesAColumnTheApplicationAlreadyUsesE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)

	tests := []struct {
		name  string
		setup []string
		want  string
	}{
		{
			name: "vectors the application wrote",
			setup: []string{
				`ALTER TABLE articles ADD COLUMN embedding vector(4)`,
				`UPDATE articles SET embedding = '[9,9,9,9]'`,
			},
			want: `column "embedding" on articles holds vectors with no recorded generation`,
		},
		{
			name: "vectors in a column beside an empty bookkeeping column",
			setup: []string{
				`ALTER TABLE articles ADD COLUMN embedding vector(4), ADD COLUMN embedding_generation text`,
				`UPDATE articles SET embedding = '[9,9,9,9]' WHERE id = 2`,
			},
			want: `column "embedding" on articles holds vectors with no recorded generation`,
		},
		{
			name: "a bookkeeping column the application uses",
			setup: []string{
				`ALTER TABLE articles ADD COLUMN embedding_state text`,
				`UPDATE articles SET embedding_state = 'published' WHERE id = 1`,
			},
			want: `column "embedding_state" on articles holds values with no recorded generation`,
		},
		{
			name:  "another dimension",
			setup: []string{`ALTER TABLE articles ADD COLUMN embedding vector(8)`},
			want:  `column "embedding" on articles is vector(8) and this generation needs vector(4)`,
		},
		{
			name:  "another representation",
			setup: []string{`ALTER TABLE articles ADD COLUMN embedding halfvec(4)`},
			want:  `column "embedding" on articles is halfvec(4) and this generation needs vector(4)`,
		},
		{
			name:  "another type",
			setup: []string{`ALTER TABLE articles ADD COLUMN embedding text`},
			want:  `column "embedding" on articles is text and this generation needs vector(4)`,
		},
		{
			name:  "a bookkeeping column of another type",
			setup: []string{`ALTER TABLE articles ADD COLUMN embedding_input_hash bytea`},
			want:  `column "embedding_input_hash" on articles is bytea and this generation needs text`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()

			db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_occupied_column")
			execOnArticles(c, ctx, db, test.setup)
			before := columnsAndComment(c, ctx, db)
			endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
			defer endpoint.Close()
			spec := writeCLISpec(c, endpoint.URL)

			planned, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", dbName)
			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", planned))
			c.Assert(planned, qt.Contains, "blocked: "+test.want)

			prepared, err := runInferenceExpectingFailure(c, ctx,
				"prepare", "--spec", spec, "--db-url", dbName, "--run-id", "occupied")
			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", prepared))
			c.Assert(err.Error(), qt.Contains, test.want)
			c.Assert(columnsAndComment(c, ctx, db), qt.DeepEquals, before)
		})
	}
}

// TestInferenceAdoptsAnEmptyColumnAndKeepsItsCommentE2E is the other side: a
// column nothing was written into, as an operator may create by hand, is used,
// a comment on it stays, and preparing the same generation again works.
func TestInferenceAdoptsAnEmptyColumnAndKeepsItsCommentE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_empty_column")
	execOnArticles(c, ctx, db, []string{
		`ALTER TABLE articles ADD COLUMN embedding vector(4)`,
		`COMMENT ON COLUMN articles.embedding IS 'vectors for search'`,
	})
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)

	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", dbName, "--run-id", "first")
	runInference(c, ctx, "backfill", "--spec", spec, "--db-url", dbName, "--run-id", "first")
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", dbName, "--run-id", "first")
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", dbName, "--run-id", "second")
	runInference(c, ctx, "backfill", "--spec", spec, "--db-url", dbName, "--run-id", "second")

	c.Assert(vectorsIn(c, ctx, db, "articles"), qt.Equals, 3)
	var comment string
	c.Assert(db.QueryRowContext(ctx,
		`SELECT col_description('articles'::regclass, attnum) FROM pg_attribute
			WHERE attrelid = 'articles'::regclass AND attname = 'embedding'`).Scan(&comment), qt.IsNil)
	c.Assert(comment, qt.Equals, "vectors for search")
}

// TestInferenceBackfillRefusesVectorsWrittenAfterPrepareE2E covers an
// application that starts filling an empty column between prepare and backfill.
// Its vectors are refused rather than replaced.
func TestInferenceBackfillRefusesVectorsWrittenAfterPrepareE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_filled_after_prepare")
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpec(c, endpoint.URL)
	runInference(c, ctx, "prepare", "--spec", spec, "--db-url", dbName, "--run-id", "filled")
	execOnArticles(c, ctx, db, []string{`UPDATE articles SET embedding = '[9,9,9,9]' WHERE id = 2`})

	output, err := runInferenceExpectingFailure(c, ctx,
		"backfill", "--spec", spec, "--db-url", dbName, "--run-id", "filled")

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", output))
	c.Assert(err.Error(), qt.Contains, `row [2]: column "embedding" on articles holds vectors with no recorded generation`)
	var vector string
	c.Assert(db.QueryRowContext(ctx, `SELECT embedding::text FROM articles WHERE id = 2`).Scan(&vector), qt.IsNil)
	c.Assert(vector, qt.Equals, "[9,9,9,9]")
}

// TestInferencePlanRefusesARelationItDidNotCreateE2E is the own_table form of
// the same condition: prepare already refused it, and the plan says it first.
func TestInferencePlanRefusesARelationItDidNotCreateE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_foreign_relation")
	execOnArticles(c, ctx, db, []string{`CREATE TABLE article_vectors (id bigint PRIMARY KEY, embedding vector(4))`})
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	defer endpoint.Close()
	spec := writeCLISpecOwningItsTable(c, endpoint.URL, "article_vectors")

	planned, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", dbName)

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", planned))
	c.Assert(planned, qt.Contains, `blocked: relation "public"."article_vectors" already exists and Ptah did not create it`)
}

// TestInferencePlanBlocksAnOccupiedColumnBeforeTheDimensionIsKnownE2E reads a
// plan before the provider reported the model's dimension, which is when a
// specification cannot describe its column yet. The plan is still printed, and
// it still names the vectors the application keeps there.
func TestInferencePlanBlocksAnOccupiedColumnBeforeTheDimensionIsKnownE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_no_dimension_occupied")
	execOnArticles(c, ctx, db, []string{
		`ALTER TABLE articles ADD COLUMN embedding vector(4)`,
		`UPDATE articles SET embedding = '[9,9,9,9]'`,
	})
	spec := writeCLISpecWithoutDimension(c)

	planned, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", dbName)

	c.Assert(err, qt.ErrorMatches, `the plan cannot run: .*`, qt.Commentf("%s", planned))
	c.Assert(planned, qt.Contains, `blocked: column "embedding" on articles holds vectors with no recorded generation`)
}

// TestInferencePlanIsPrintedBeforeTheDimensionIsKnownE2E is the other side:
// with nothing in the way, the same specification gets a plan and no error.
func TestInferencePlanIsPrintedBeforeTheDimensionIsKnownE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	_, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_no_dimension")

	planned := runInference(c, ctx, "plan", "--spec", writeCLISpecWithoutDimension(c), "--db-url", dbName)

	c.Assert(planned, qt.Contains, "[prepare]")
	c.Assert(planned, qt.Not(qt.Contains), "blocked:")
	c.Assert(planned, qt.Contains, "target.required_extensions = unknown (unknown: target objects: the model reports no output dimension yet")
}

// TestInferencePlanDoesNotQuoteAGenerationColumnPtahDidNotWriteE2E refuses an
// application column that happens to have the generation column's name without
// printing what it holds: the plan is also what the inference_plan agent tool
// answers with.
func TestInferencePlanDoesNotQuoteAGenerationColumnPtahDidNotWriteE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_generation_name")
	execOnArticles(c, ctx, db, []string{
		`ALTER TABLE articles ADD COLUMN embedding_generation text`,
		`UPDATE articles SET embedding_generation = 'tok-SECRET-4242'`,
	})
	spec := writeCLISpec(c, "http://127.0.0.1:9")

	planned, err := runInferenceExpectingFailure(c, ctx, "plan", "--spec", spec, "--db-url", dbName)

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", planned))
	c.Assert(planned, qt.Contains,
		`blocked: column "embedding" on articles holds a generation value Ptah did not record`)
	c.Assert(planned, qt.Not(qt.Contains), "tok-SECRET")
}

// TestInferencePlanReadsNoRowOfAViewTargetE2E names a view as the target. A
// view takes no column, and reading one runs its definition, which here writes
// or fails with a value from another table: the plan refuses it unread.
func TestInferencePlanReadsNoRowOfAViewTargetE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)

	tests := []struct {
		name string
		view string
	}{
		{name: "a view that writes when read", view: `CREATE VIEW target_view AS
			SELECT 'x'::text AS embedding_state FROM secrets WHERE record_read()`},
		{name: "a view whose read quotes a value", view: `CREATE VIEW target_view AS
			SELECT token::int::text AS embedding_state FROM secrets`},
		{name: "a materialized view", view: `CREATE MATERIALIZED VIEW target_view AS
			SELECT token AS embedding_state FROM secrets`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()

			db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_view_target")
			execOnArticles(c, ctx, db, secretsBehindAFunction)
			execOnArticles(c, ctx, db, []string{test.view})
			spec := defaultCLISpec("http://127.0.0.1:9")
			spec.targetTable = "target_view"

			planned, err := runInferenceExpectingFailure(c, ctx,
				"plan", "--spec", writeCLISpecFrom(c, spec), "--db-url", dbName)

			c.Assert(err, qt.ErrorMatches, `the plan cannot run: .*`, qt.Commentf("%s", planned))
			c.Assert(planned, qt.Contains, "blocked: target_view is a view")
			c.Assert(planned, qt.Not(qt.Contains), "tok-SECRET")
			c.Assert(recordedReads(c, ctx, db), qt.Equals, 0)
		})
	}
}

// TestInferencePlanChecksTheTargetReadOnlyE2E reads a plan as a role whose row
// security policy on the target writes. The server refuses the write.
func TestInferencePlanChecksTheTargetReadOnlyE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	db, dbName := freshChunkableDatabase(c, ctx, dbURL, "ptah_policy_target")
	execOnArticles(c, ctx, db, secretsBehindAFunction)
	role := fmt.Sprintf("ptah_reader_%d", time.Now().UnixNano())
	execOnArticles(c, ctx, db, []string{
		`CREATE ROLE ` + role + ` LOGIN PASSWORD 'reader'`,
		`GRANT SELECT ON articles TO ` + role,
		`GRANT SELECT, INSERT ON reads TO ` + role,
		`CREATE TABLE article_targets (id bigint PRIMARY KEY, embedding_state text)`,
		`INSERT INTO article_targets VALUES (1, 'x')`,
		`GRANT SELECT ON article_targets TO ` + role,
		`ALTER TABLE article_targets ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY audited ON article_targets USING (record_read())`,
	})
	t.Cleanup(func() {
		execOnArticles(c, context.Background(), db, []string{`DROP OWNED BY ` + role, `DROP ROLE ` + role})
	})
	spec := defaultCLISpec("http://127.0.0.1:9")
	spec.targetTable = "article_targets"
	readerURL := must.Must(url.Parse(dbName))
	readerURL.User = url.UserPassword(role, "reader")

	planned, err := runInferenceExpectingFailure(c, ctx,
		"plan", "--spec", writeCLISpecFrom(c, spec), "--db-url", readerURL.String())

	c.Assert(err, qt.ErrorMatches, `.*cannot execute INSERT in a read-only transaction.*`, qt.Commentf("%s", planned))
	c.Assert(recordedReads(c, ctx, db), qt.Equals, 0)
}

// secretsBehindAFunction is a table holding a value, and a function that
// records each call.
var secretsBehindAFunction = []string{
	`CREATE TABLE secrets (token text)`,
	`INSERT INTO secrets VALUES ('tok-SECRET-4242')`,
	`CREATE TABLE reads (n int)`,
	`CREATE FUNCTION record_read() RETURNS boolean LANGUAGE sql AS 'INSERT INTO reads VALUES (1); SELECT true'`,
}

// recordedReads counts the calls of record_read that wrote.
func recordedReads(c *qt.C, ctx context.Context, db *sql.DB) int {
	c.Helper()
	var count int
	c.Assert(db.QueryRowContext(ctx, `SELECT count(*) FROM reads`).Scan(&count), qt.IsNil)
	return count
}

// writeCLISpecWithoutDimension writes the lifecycle specification as it reads
// before `provider test` has filled in the model's dimension.
func writeCLISpecWithoutDimension(c *qt.C) string {
	c.Helper()
	document, err := os.ReadFile(writeCLISpec(c, "http://127.0.0.1:9"))
	c.Assert(err, qt.IsNil)
	stripped := strings.Replace(string(document), "  reported_dimension: 4\n", "", 1)
	c.Assert(stripped, qt.Not(qt.Equals), string(document))
	path := filepath.Join(c.TempDir(), "spec.yaml")
	c.Assert(os.WriteFile(path, []byte(stripped), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	return path
}

// execOnArticles runs the statements in order.
func execOnArticles(c *qt.C, ctx context.Context, db *sql.DB, statements []string) {
	c.Helper()
	for _, statement := range statements {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// columnsAndComment is what a refusal must leave alone: the columns of the
// articles table with their types and comments.
func columnsAndComment(c *qt.C, ctx context.Context, db *sql.DB) []string {
	c.Helper()
	rows, err := db.QueryContext(ctx, `SELECT attname || ' ' || format_type(atttypid, atttypmod)
			|| ' ' || COALESCE(col_description(attrelid, attnum), '')
		FROM pg_attribute WHERE attrelid = 'articles'::regclass AND attnum > 0 AND NOT attisdropped
		ORDER BY attnum`)
	c.Assert(err, qt.IsNil)
	defer func() { _ = rows.Close() }()
	var columns []string
	for rows.Next() {
		var column string
		c.Assert(rows.Scan(&column), qt.IsNil)
		columns = append(columns, column)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return columns
}
