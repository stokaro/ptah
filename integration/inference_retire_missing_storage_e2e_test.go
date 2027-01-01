//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/dbtarget"
)

// preparedGeneration is a database whose articles carry one backfilled
// generation under layout in table, with the outbox on the source in the mode
// outbox. The specification names schema for both tables, or leaves it to the
// search_path when it is empty.
func preparedGeneration(c *qt.C, mode, schema, layout, table string) (db *sql.DB, dbURL, spec, generation string) {
	c.Helper()
	db, dbURL = freshSourceOnlyDatabase(c, c.Context(), dbtarget.URL(c, dbtarget.TimescaleDB), "ptah_retire_gone")
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	c.Cleanup(endpoint.Close)
	document := defaultCLISpec(endpoint.URL)
	document.mode, document.mutable = mode, mode == "outbox"
	document.sourceSchema, document.targetSchema = schema, schema
	document.layout, document.targetTable = layout, table
	spec = writeCLISpecFrom(c, document)
	runInference(c, c.Context(), "prepare", "--spec", spec, "--db-url", dbURL, "--run-id", "gone")
	runInference(c, c.Context(), "backfill", "--spec", spec, "--db-url", dbURL, "--run-id", "gone")
	c.Assert(outboxObjectsExist(c, c.Context(), db), qt.Equals, mode == "outbox")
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
			db, dbURL, spec, generation := preparedGeneration(c, "outbox", test.schema, test.layout, test.table)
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

// TestInferenceDoesNotRetireAGenerationItFindsElsewhereE2E is the control: the
// storage or the source is not where the registry says it is, and every vector
// is still there. The comments Ptah wrote say whose a table or a vector column
// is, and where they are gone, the rows name their generation. The retirement
// refuses before it prints a plan and names what it found. Once the name is the
// recorded one again, the generation retires with its three vectors.
func TestInferenceDoesNotRetireAGenerationItFindsElsewhereE2E(t *testing.T) {
	const columnsBack = `give the table and its columns their recorded names and schema back`
	const vectorAt = `the column Ptah created for its vectors is `
	for _, test := range []struct{ name, mode, layout, table, rename, wantErr, restore string }{
		{
			name: "a table of its own, renamed", mode: "outbox", layout: "own_table", table: ownedTargetTable,
			rename:  "ALTER TABLE " + ownedTargetTable + " RENAME TO moved_embeddings",
			wantErr: `the table Ptah created for it is moved_embeddings; give the table its recorded name and schema back`,
			restore: "ALTER TABLE moved_embeddings RENAME TO " + ownedTargetTable,
		},
		{
			name: "the columns of a table of its own, renamed", mode: "outbox", layout: "own_table", table: ownedTargetTable,
			rename: "ALTER TABLE " + ownedTargetTable + " RENAME embedding TO kept; " +
				"ALTER TABLE " + ownedTargetTable + " RENAME embedding_generation TO kept_generation",
			wantErr: vectorAt + ownedTargetTable + `\.kept; ` + columnsBack,
			restore: "ALTER TABLE " + ownedTargetTable + " RENAME kept TO embedding; " +
				"ALTER TABLE " + ownedTargetTable + " RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the source table with the vectors in it, renamed", mode: "immutable", layout: "source_columns", table: "articles",
			rename:  "ALTER TABLE articles RENAME TO docs",
			wantErr: vectorAt + `docs\.embedding; ` + columnsBack,
			restore: "ALTER TABLE docs RENAME TO articles",
		},
		{
			name: "the source table with the vectors in it, in another schema", mode: "immutable", layout: "source_columns", table: "articles",
			rename:  "CREATE SCHEMA attic; ALTER TABLE articles SET SCHEMA attic",
			wantErr: vectorAt + `attic\.articles\.embedding; ` + columnsBack,
			restore: "ALTER TABLE attic.articles SET SCHEMA public",
		},
		{
			name: "the source table with the vectors in it, renamed without its comments", mode: "immutable", layout: "source_columns", table: "articles",
			rename:  "COMMENT ON COLUMN articles.embedding IS NULL; ALTER TABLE articles RENAME TO docs",
			wantErr: `is not there, and rows of docs name it in column embedding_generation; ` + columnsBack,
			restore: "ALTER TABLE docs RENAME TO articles",
		},
		{
			name: "the vector columns, renamed", mode: "outbox", layout: "source_columns", table: "articles",
			rename:  "ALTER TABLE articles RENAME embedding TO kept; ALTER TABLE articles RENAME embedding_generation TO kept_generation",
			wantErr: vectorAt + `articles\.kept; ` + columnsBack,
			restore: "ALTER TABLE articles RENAME kept TO embedding; ALTER TABLE articles RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the vector columns, renamed without the comment", mode: "outbox", layout: "source_columns", table: "articles",
			rename: "COMMENT ON COLUMN articles.embedding IS NULL; " +
				"ALTER TABLE articles RENAME embedding TO kept; ALTER TABLE articles RENAME embedding_generation TO kept_generation",
			wantErr: `is not there, and rows of articles name it in column kept_generation; ` + columnsBack,
			restore: "ALTER TABLE articles RENAME kept TO embedding; ALTER TABLE articles RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the vector column alone, renamed", mode: "outbox", layout: "source_columns", table: "articles",
			rename:  "ALTER TABLE articles RENAME embedding TO kept",
			wantErr: vectorAt + `articles\.kept; ` + columnsBack,
			restore: "ALTER TABLE articles RENAME kept TO embedding",
		},
		{
			name: "the source of a table of its own, renamed", mode: "outbox", layout: "own_table", table: ownedTargetTable,
			rename: "ALTER TABLE articles RENAME TO docs",
			wantErr: `reads "public"\."articles", and the triggers that capture its changes are on docs; ` +
				`give the source table its recorded name and schema back`,
			restore: "ALTER TABLE docs RENAME TO articles",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, test.mode, "public", test.layout, test.table)
			retire := []string{"retire", "--spec", spec, "--db-url", dbURL, "--generation", generation, "--drop-column"}
			_, err := db.ExecContext(c.Context(), test.rename)
			c.Assert(err, qt.IsNil)

			output, refusal := runInferenceExpectingFailure(c, c.Context(), retire...)
			_, err = db.ExecContext(c.Context(), test.restore)
			c.Assert(err, qt.IsNil)
			planned, unapproved := runInferenceExpectingFailure(c, c.Context(), retire...)
			retired := runInference(c, c.Context(), append(retire, "--approve", planDigestFrom(c, planned), "--approver", "an operator")...)

			c.Assert(refusal, qt.ErrorMatches, `(?s).*generation `+generation+` .*`+test.wantErr+`.*`)
			c.Assert(output, qt.Not(qt.Contains), "rows)")
			c.Assert(unapproved, qt.ErrorMatches, "(?s).*retirement refused.*")
			c.Assert(planned, qt.Contains, "(3 rows)")
			c.Assert(retired, qt.Contains, "generation "+generation+" is gone, with 3 vectors")
			c.Assert(outboxTriggerCount(c, c.Context(), db), qt.Equals, 0)
		})
	}
}

// TestInferenceRetiresBesideTheVectorsOfOthersE2E drops the vector columns of a
// generation in a database where another role has vectors of its own, and retires
// as a role that owns only its tables. The other role's table has the columns
// Ptah would write. What nobody lets this role read cannot stop it: the plan and
// the retirement name the table, unless a comment there names another generation.
func TestInferenceRetiresBesideTheVectorsOfOthersE2E(t *testing.T) {
	const columns = " (note text, embedding vector(3), embedding_generation text)"
	for _, test := range []struct{ name, others, note string }{
		{name: "a readable table", others: "CREATE TABLE docs" + columns + "; GRANT SELECT ON docs TO {role}"},
		{
			name:   "an unreadable table",
			others: "CREATE TABLE docs" + columns, note: "this role cannot read every row of docs,",
		},
		{
			name:   "a schema this role may not use",
			others: "CREATE SCHEMA other; CREATE TABLE other.docs" + columns + "; GRANT SELECT ON other.docs TO {role}",
			note:   "this role cannot read every row of other.docs,",
		},
		{
			name:   "one unreadable column",
			others: "CREATE TABLE docs" + columns + "; GRANT SELECT (note, embedding) ON docs TO {role}",
			note:   "this role cannot read every row of docs,",
		},
		{
			name: "a policy that hides rows",
			others: "CREATE TABLE docs" + columns + "; GRANT SELECT ON docs TO {role}; ALTER TABLE docs ENABLE ROW LEVEL SECURITY; " +
				"CREATE TABLE more" + columns,
			note: "this role cannot read every row of docs, more,",
		},
		{
			name: "unreadable tables whose comments name another generation",
			others: "CREATE SCHEMA other; CREATE TABLE other.docs" + columns + "; " +
				"COMMENT ON COLUMN other.docs.embedding IS 'embedding generation 0123456789ab (model, cosine)'; " +
				"CREATE TABLE own" + columns + "; COMMENT ON TABLE own IS 'ptah embedding target for generation 0123456789ab'",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, "immutable", "public", "source_columns", "articles")
			role := "ptah_retire_" + strings.ToLower(rand.Text()[:12])
			setup := strings.NewReplacer("{role}", role).Replace(`ALTER TABLE articles DROP COLUMN embedding, DROP COLUMN embedding_generation;
				CREATE ROLE {role} LOGIN PASSWORD 'retire';
				GRANT CREATE, USAGE ON SCHEMA public TO {role};
				DO $$ DECLARE owned regclass; BEGIN
					FOR owned IN SELECT oid FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' LOOP
						EXECUTE format('ALTER TABLE %s OWNER TO {role}', owned);
					END LOOP;
				END $$;
				` + test.others)
			_, err := db.ExecContext(c.Context(), setup)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() {
				_, err := db.ExecContext(context.WithoutCancel(c.Context()), "DROP OWNED BY "+role+"; DROP ROLE "+role)
				c.Check(err, qt.IsNil)
			})
			retiring := must.Must(url.Parse(dbURL))
			retiring.User = url.UserPassword(role, "retire")
			retire := []string{"retire", "--spec", spec, "--db-url", retiring.String(), "--generation", generation}

			planned, unapproved := runInferenceExpectingFailure(c, c.Context(), retire...)
			retired := runInference(c, c.Context(), append(retire, "--approve", planDigestFrom(c, planned), "--approver", "an operator")...)

			c.Assert(unapproved, qt.ErrorMatches, "(?s).*retirement refused.*")
			c.Assert(planned, qt.Contains, "(0 rows)")
			c.Assert(unreadNote.FindString(planned), qt.Equals, test.note)
			c.Assert(unreadNote.FindString(retired), qt.Equals, test.note)
			c.Assert(retired, qt.Contains, "vector columns were already gone, so this run destroyed no vector")
		})
	}
}

// unreadNote is the note that names the tables Ptah did not search.
var unreadNote = regexp.MustCompile(`this role cannot read every row of (?:[\w.]+, )*[\w.]+,`)
