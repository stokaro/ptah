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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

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
