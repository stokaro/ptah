//go:build integration

package integration_test

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// preparedGeneration is a database whose articles carry one backfilled
// generation under layout in table, with the outbox on the source. The
// specification names schema for both tables, or leaves it to the search_path
// when it is empty.
func preparedGeneration(c *qt.C, schema, layout, table string) (db *sql.DB, dbURL, spec, generation string) {
	c.Helper()
	db, dbURL = freshSourceOnlyDatabase(c, c.Context(), dbtarget.URL(c, dbtarget.TimescaleDB), "ptah_retire_gone")
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	c.Cleanup(endpoint.Close)
	document := defaultCLISpec(endpoint.URL)
	document.sourceSchema, document.targetSchema = schema, schema
	document.layout, document.targetTable = layout, table
	spec = writeCLISpecFrom(c, document)
	runInference(c, c.Context(), "prepare", "--spec", spec, "--db-url", dbURL, "--run-id", "gone")
	runInference(c, c.Context(), "backfill", "--spec", spec, "--db-url", dbURL, "--run-id", "gone")
	c.Assert(outboxObjectsExist(c, c.Context(), db), qt.IsTrue)
	return db, dbURL, spec, generationOfRun(c, c.Context(), db, "gone")
}

// TestInferenceRetiresAGenerationWhoseStorageIsGoneE2E drops a generation's
// storage behind Ptah's back and retires it. The registry still calls it live,
// so the outbox on the source stays until the retirement ends it, and a count
// over a relation that is not there must not stand in the way.
func TestInferenceRetiresAGenerationWhoseStorageIsGoneE2E(t *testing.T) {
	for _, test := range []struct{ name, schema, layout, table, drop string }{
		{name: "a table of its own", schema: "public", layout: "own_table", table: ownedTargetTable, drop: "DROP TABLE " + ownedTargetTable},
		{
			name: "the vector columns of a table of its own", schema: "public", layout: "own_table", table: ownedTargetTable,
			drop: "ALTER TABLE " + ownedTargetTable + " DROP COLUMN embedding, DROP COLUMN embedding_generation",
		},
		{
			name: "the vector columns of the source table", schema: "public", layout: "source_columns", table: "articles",
			drop: "ALTER TABLE articles DROP COLUMN embedding, DROP COLUMN embedding_generation",
		},
		{name: "the source table with the vectors in it", schema: "public", layout: "source_columns", table: "articles", drop: "DROP TABLE articles"},
		{name: "the source table with the vectors in it, named without a schema", layout: "source_columns", table: "articles", drop: "DROP TABLE articles"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, test.schema, test.layout, test.table)
			_, err := db.ExecContext(c.Context(), test.drop)
			c.Assert(err, qt.IsNil)

			planned, refusal := runInferenceExpectingFailure(c, c.Context(), "retire", "--spec", spec, "--db-url", dbURL, "--generation", generation)
			c.Assert(refusal, qt.ErrorMatches, "(?s).*retirement refused.*")
			retired := runInference(c, c.Context(), "retire", "--spec", spec, "--db-url", dbURL,
				"--generation", generation, "--approve", planDigestFrom(c, planned), "--approver", "an operator")

			c.Assert(planned, qt.Contains, "(0 rows)")
			c.Assert(retired, qt.Contains, "generation "+generation+" is gone, with 0 vectors")
			c.Assert(retired, qt.Contains, "vector columns were already gone, so this run destroyed no vector")
			c.Assert(retired, qt.Contains, "the outbox is gone")
			c.Assert(outboxTriggerCount(c, c.Context(), db), qt.Equals, 0)
			c.Assert(outboxObjectsExist(c, c.Context(), db), qt.IsFalse)
			c.Assert(relationExists(c, c.Context(), db, ownedTargetTable), qt.IsFalse)
			var registered bool
			c.Assert(db.QueryRowContext(c.Context(),
				`SELECT retired_at IS NOT NULL FROM ptah_embedding_generation WHERE identity = $1`, generation).Scan(&registered), qt.IsNil)
			c.Assert(registered, qt.IsTrue)
		})
	}
}

// TestInferenceDoesNotRetireAGenerationWhoseTableMovedE2E is the control: a
// renamed table is not where the registry says it is, and every vector is still
// in it. Its comment says whose it is, so the retirement refuses instead of
// recording an end that did not happen.
func TestInferenceDoesNotRetireAGenerationWhoseTableMovedE2E(t *testing.T) {
	c := qt.New(t)
	db, dbURL, spec, generation := preparedGeneration(c, "public", "own_table", ownedTargetTable)
	_, err := db.ExecContext(c.Context(), "ALTER TABLE "+ownedTargetTable+" RENAME TO moved_embeddings")
	c.Assert(err, qt.IsNil)

	output, err := runInferenceExpectingFailure(c, c.Context(), "retire", "--spec", spec, "--db-url", dbURL, "--generation", generation)

	c.Assert(err, qt.ErrorMatches, `.*the table Ptah created for it is moved_embeddings; give the table its recorded name and schema back.*`, qt.Commentf("%s", output))
	c.Assert(rowsIn(c, c.Context(), db, "moved_embeddings"), qt.Equals, 3)
	c.Assert(outboxTriggerCount(c, c.Context(), db), qt.Equals, 2)
}
