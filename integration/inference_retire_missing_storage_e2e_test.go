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
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/dbtarget"
	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedpg"
	"ptah.run/internal/embedstore"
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
// is still there. The comment Ptah wrote says whose a table of its own is, and
// every row names its generation. The retirement refuses before it prints a plan
// and names what it found. Once the name is the
// recorded one again, the generation retires with its three vectors.
func TestInferenceDoesNotRetireAGenerationItFindsElsewhereE2E(t *testing.T) {
	const columnsBack = `give the table and its columns their recorded names and schema back`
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
			wantErr: `rows of ` + ownedTargetTable + ` name it in column kept_generation beside its vector column kept; ` + columnsBack,
			restore: "ALTER TABLE " + ownedTargetTable + " RENAME kept TO embedding; " +
				"ALTER TABLE " + ownedTargetTable + " RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the source table with the vectors in it, renamed", mode: "immutable", layout: "source_columns", table: "articles",
			rename:  "ALTER TABLE articles RENAME TO docs",
			wantErr: `rows of docs name it in column embedding_generation beside its vector column embedding; ` + columnsBack,
			restore: "ALTER TABLE docs RENAME TO articles",
		},
		{
			name: "the source table with the vectors in it, in another schema", mode: "immutable", layout: "source_columns", table: "articles",
			rename:  "CREATE SCHEMA attic; ALTER TABLE articles SET SCHEMA attic",
			wantErr: `rows of attic\.articles name it in column embedding_generation beside its vector column embedding; ` + columnsBack,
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
			wantErr: `rows of articles name it in column kept_generation beside its vector column kept; ` + columnsBack,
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
			name: "the vector columns, renamed without the comment and the generation as varchar", mode: "immutable", layout: "source_columns", table: "articles",
			rename: "COMMENT ON COLUMN articles.embedding IS NULL; ALTER TABLE articles RENAME embedding TO kept; " +
				"ALTER TABLE articles RENAME embedding_generation TO kept_generation; ALTER TABLE articles ALTER kept_generation TYPE varchar(64)",
			wantErr: `is not there, and rows of articles name it in column kept_generation; ` + columnsBack,
			restore: "ALTER TABLE articles RENAME kept TO embedding; ALTER TABLE articles RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the vector columns, renamed without the comment and the generation as char", mode: "immutable", layout: "source_columns", table: "articles",
			rename: "COMMENT ON COLUMN articles.embedding IS NULL; ALTER TABLE articles RENAME embedding TO kept; " +
				"ALTER TABLE articles RENAME embedding_generation TO kept_generation; ALTER TABLE articles ALTER kept_generation TYPE char(64)",
			wantErr: `is not there, and rows of articles name it in column kept_generation; ` + columnsBack,
			restore: "ALTER TABLE articles RENAME kept TO embedding; ALTER TABLE articles RENAME kept_generation TO embedding_generation",
		},
		{
			name: "the vector column alone, renamed", mode: "outbox", layout: "source_columns", table: "articles",
			rename:  "ALTER TABLE articles RENAME embedding TO kept",
			wantErr: `rows of articles name it in column embedding_generation beside its vector column kept; ` + columnsBack,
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

// dropVectors and dropBoth are what somebody drops of a generation beside a copy.
const (
	dropVectors = "ALTER TABLE articles DROP COLUMN embedding"
	dropBoth    = "ALTER TABLE articles DROP COLUMN embedding, DROP COLUMN embedding_generation"
)

// TestInferenceRetiresBesideACopyE2E drops the storage of a generation beside a
// copy of its table that cannot be the storage: one that took the column
// comments and no row, or one of the rows while the recorded ones still name the
// generation. The retirement goes on, and says where it found a comment alone.
func TestInferenceRetiresBesideACopyE2E(t *testing.T) {
	const commentAlone = "the comment of bak.embedding names the generation and no row there does"
	for _, test := range []struct{ name, copied, drop, rows, note string }{
		{name: "the definition, vectors dropped", copied: "CREATE TABLE bak (LIKE articles INCLUDING ALL)", drop: dropVectors, rows: "(3 rows)", note: commentAlone},
		{name: "the definition, both columns dropped", copied: "CREATE TABLE bak (LIKE articles INCLUDING ALL)", drop: dropBoth, rows: "(0 rows)", note: commentAlone},
		{name: "the rows, vectors dropped", copied: "CREATE TABLE bak AS SELECT * FROM articles", drop: dropVectors, rows: "(3 rows)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, "outbox", "public", "source_columns", "articles")
			_, err := db.ExecContext(c.Context(), test.copied+"; "+test.drop)
			c.Assert(err, qt.IsNil)

			planned, retired := retireWithApproval(c, "--spec", spec, "--db-url", dbURL, "--generation", generation, "--drop-column")

			c.Assert(planned, qt.Contains, test.rows)
			c.Assert(commentNote.FindString(planned), qt.Equals, test.note)
			c.Assert(commentNote.FindString(retired), qt.Equals, test.note)
			c.Assert(retired, qt.Contains, "generation "+generation+" is gone")
			c.Assert(columnExists(c, c.Context(), db, "bak", "embedding"), qt.IsTrue)
		})
	}
}

// TestInferenceRetiresBesideACopyOfTheRowsOnceItNamesNoGenerationE2E drops the
// storage of a generation beside a copy that could be that storage under another
// name. The retirement refuses, and its message says what to do with a copy:
// without the column that names the generation, the copy stays and the
// generation retires.
func TestInferenceRetiresBesideACopyOfTheRowsOnceItNamesNoGenerationE2E(t *testing.T) {
	for _, test := range []struct{ name, copied, drop, rows, beside string }{
		{name: "the rows, both columns dropped", copied: "CREATE TABLE bak AS SELECT * FROM articles", drop: dropBoth, rows: "(0 rows)"},
		{
			name: "the definition and the rows, vectors dropped", drop: dropVectors, rows: "(3 rows)", beside: " beside its vector column embedding",
			copied: "CREATE TABLE bak (LIKE articles INCLUDING ALL); INSERT INTO bak SELECT * FROM articles",
		},
		{
			name: "the definition and the rows, both columns dropped", drop: dropBoth, rows: "(0 rows)", beside: " beside its vector column embedding",
			copied: "CREATE TABLE bak (LIKE articles INCLUDING ALL); INSERT INTO bak SELECT * FROM articles",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, "outbox", "public", "source_columns", "articles")
			retire := []string{"--spec", spec, "--db-url", dbURL, "--generation", generation, "--drop-column"}
			_, err := db.ExecContext(c.Context(), test.copied+"; "+test.drop)
			c.Assert(err, qt.IsNil)

			_, refusal := runInferenceExpectingFailure(c, c.Context(), append([]string{"retire"}, retire...)...)
			_, err = db.ExecContext(c.Context(), "ALTER TABLE bak DROP COLUMN embedding_generation")
			c.Assert(err, qt.IsNil)
			planned, retired := retireWithApproval(c, retire...)

			c.Assert(refusal, qt.ErrorMatches, `(?s).*rows of bak name it in column embedding_generation`+test.beside+
				`; .* or drop that column of bak if the table is a copy you keep.*`)
			c.Assert(planned, qt.Contains, test.rows)
			c.Assert(retired, qt.Contains, "generation "+generation+" is gone")
			c.Assert(rowsIn(c, c.Context(), db, "bak"), qt.Equals, 3)
		})
	}
}

// retireWithApproval plans a retirement, approves it, and returns the output of
// both runs.
func retireWithApproval(c *qt.C, flags ...string) (planned, retired string) {
	c.Helper()
	retire := append([]string{"retire"}, flags...)
	planned, unapproved := runInferenceExpectingFailure(c, c.Context(), retire...)
	c.Assert(unapproved, qt.ErrorMatches, "(?s).*retirement refused.*", qt.Commentf("%s", planned))
	return planned, runInference(c, c.Context(), append(retire, "--approve", planDigestFrom(c, planned), "--approver", "an operator")...)
}

// commentNote is the note about a column comment in a table without a row of the
// generation.
var commentNote = regexp.MustCompile(`the comment of \S+ names the generation and no row there does`)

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
			role, roleURL := owningRole(c, db, dbURL)
			_, err := db.ExecContext(c.Context(), dropBoth+"; "+strings.ReplaceAll(test.others, "{role}", role))
			c.Assert(err, qt.IsNil)

			planned, retired := retireWithApproval(c, "--spec", spec, "--db-url", roleURL, "--generation", generation)

			c.Assert(planned, qt.Contains, "(0 rows)")
			c.Assert(unreadNote.FindString(planned), qt.Equals, test.note)
			c.Assert(unreadNote.FindString(retired), qt.Equals, test.note)
			c.Assert(retired, qt.Contains, "vector columns were already gone, so this run destroyed no vector")
		})
	}
}

// owningRole creates a role that owns every table in public, as the role that
// runs Ptah does, and returns its name and the URL that connects as it. The role
// reads nothing that somebody else creates.
func owningRole(c *qt.C, db *sql.DB, dbURL string) (role, roleURL string) {
	c.Helper()
	role = "ptah_retire_" + strings.ToLower(rand.Text()[:12])
	_, err := db.ExecContext(c.Context(), strings.ReplaceAll(`CREATE ROLE {role} LOGIN PASSWORD 'retire';
		GRANT CREATE, USAGE ON SCHEMA public TO {role};
		DO $$ DECLARE owned regclass; BEGIN
			FOR owned IN SELECT oid FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' LOOP
				EXECUTE format('ALTER TABLE %s OWNER TO {role}', owned);
			END LOOP;
		END $$`, "{role}", role))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := db.ExecContext(context.WithoutCancel(c.Context()), "DROP OWNED BY "+role+"; DROP ROLE "+role)
		c.Check(err, qt.IsNil)
	})
	parsed := must.Must(url.Parse(dbURL))
	parsed.User = url.UserPassword(role, "retire")
	return role, parsed.String()
}

// TestInferenceDoesNotRetireStorageItCannotReadE2E moves the storage of a
// generation to where the role that retires cannot read its rows. The comment
// Ptah wrote on the vector column is readable for every role, so the retirement
// refuses before it prints a plan, and names the column. It goes on after either
// way out of the message: the recorded names again, or for a copy, no comment.
func TestInferenceDoesNotRetireStorageItCannotReadE2E(t *testing.T) {
	const unreadable = "this role cannot read every row of the table"
	for _, test := range []struct{ name, moved, commented, restored, rows string }{
		{
			name: "a schema this role may not use", moved: "CREATE SCHEMA archive; ALTER TABLE articles SET SCHEMA archive",
			commented: "archive.articles.embedding", restored: "ALTER TABLE archive.articles SET SCHEMA public", rows: "(3 rows)",
		},
		{
			name: "a table of another role", moved: "ALTER TABLE articles RENAME TO docs; ALTER TABLE docs OWNER TO CURRENT_USER",
			commented: "docs.embedding", restored: "ALTER TABLE docs RENAME TO articles; ALTER TABLE articles OWNER TO {role}", rows: "(3 rows)",
		},
		{
			name: "a policy that hides the rows",
			moved: "ALTER TABLE articles RENAME TO docs; ALTER TABLE docs OWNER TO CURRENT_USER; " +
				"GRANT SELECT ON docs TO {role}; ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
			commented: "docs.embedding", restored: "ALTER TABLE docs RENAME TO articles; ALTER TABLE articles OWNER TO {role}", rows: "(3 rows)",
		},
		{
			name: "a partition of a table of another role",
			moved: "ALTER TABLE articles RENAME TO docs_2026; ALTER TABLE docs_2026 OWNER TO CURRENT_USER; " +
				"CREATE TABLE docs (LIKE docs_2026) PARTITION BY RANGE (id); ALTER TABLE docs ATTACH PARTITION docs_2026 DEFAULT",
			commented: "docs_2026.embedding",
			restored:  "ALTER TABLE docs DETACH PARTITION docs_2026; ALTER TABLE docs_2026 RENAME TO articles; ALTER TABLE articles OWNER TO {role}",
			rows:      "(3 rows)",
		},
		{
			name: "a copy of the definition", moved: "CREATE TABLE bak (LIKE articles INCLUDING ALL); " + dropBoth,
			commented: "bak.embedding", restored: "COMMENT ON COLUMN bak.embedding IS NULL", rows: "(0 rows)",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, "immutable", "public", "source_columns", "articles")
			role, roleURL := owningRole(c, db, dbURL)
			retire := []string{"--spec", spec, "--db-url", roleURL, "--generation", generation, "--drop-column"}
			_, err := db.ExecContext(c.Context(), strings.ReplaceAll(test.moved, "{role}", role))
			c.Assert(err, qt.IsNil)

			output, refusal := runInferenceExpectingFailure(c, c.Context(), append([]string{"retire"}, retire...)...)
			_, err = db.ExecContext(c.Context(), strings.ReplaceAll(test.restored, "{role}", role))
			c.Assert(err, qt.IsNil)
			planned, retired := retireWithApproval(c, retire...)

			c.Assert(refusal, qt.ErrorMatches, `(?s).*generation `+generation+` is recorded in "public"\."articles"\."embedding", which is not there, `+
				`and the comment of `+regexp.QuoteMeta(test.commented)+` names the generation, but Ptah could not read whether the rows there do \(`+unreadable+`\); `+
				`give the table and its columns their recorded names and schema back; if the table is a copy you keep, remove that comment, .*`)
			c.Assert(output, qt.Not(qt.Contains), "rows)")
			c.Assert(planned, qt.Contains, test.rows)
			c.Assert(retired, qt.Contains, "generation "+generation+" is gone")
		})
	}
}

// TestInferenceDoesNotRetireStorageItCannotReadInTimeE2E renames the table of a
// generation over a connection whose statements may not last as long as a read
// of the table does. The server cancels the read, and the comment of the vector
// column still says where the vectors are.
func TestInferenceDoesNotRetireStorageItCannotReadInTimeE2E(t *testing.T) {
	c := qt.New(t)
	db, dbURL, spec, generation := preparedGeneration(c, "immutable", "public", "source_columns", "articles")
	_, err := db.ExecContext(c.Context(), "ALTER TABLE articles RENAME TO docs")
	c.Assert(err, qt.IsNil)
	release := lockTable(c, db, "docs")

	_, refusal := runInferenceExpectingFailure(c, c.Context(), "retire", "--spec", spec,
		"--db-url", withSetting(dbURL, "statement_timeout", "2000"), "--generation", generation)
	release()

	c.Assert(refusal, qt.ErrorMatches, `(?s).*the comment of docs\.embedding names the generation, `+
		`but Ptah could not read whether the rows there do \(.*57014.*\); .*`)
}

// TestInferenceFindsAGenerationInTheTableOfAnotherE2E gives one generation its
// column in the table Ptah created for another one, and renames that table. The
// comment of the table names the other generation, and the column and the rows
// name this one.
func TestInferenceFindsAGenerationInTheTableOfAnotherE2E(t *testing.T) {
	c := qt.New(t)
	db, dbURL, _, _ := preparedGeneration(c, "outbox", "public", "own_table", ownedTargetTable)
	_, err := db.ExecContext(c.Context(), "ALTER TABLE "+ownedTargetTable+" ADD title text, ADD body text, ADD updated_at text; "+
		"UPDATE "+ownedTargetTable+" t SET title = a.title, body = a.body, updated_at = a.updated_at FROM articles a WHERE a.id = t.id")
	c.Assert(err, qt.IsNil)
	endpoint := httptest.NewServer(http.HandlerFunc(embeddingsHandler(c)))
	c.Cleanup(endpoint.Close)
	document := defaultCLISpec(endpoint.URL)
	document.name, document.mode, document.mutable, document.layout = "second", "immutable", false, "source_columns"
	document.sourceTable, document.targetTable, document.column = ownedTargetTable, ownedTargetTable, "second"
	spec := writeCLISpecFrom(c, document)
	runInference(c, c.Context(), "prepare", "--spec", spec, "--db-url", dbURL, "--run-id", "second")
	runInference(c, c.Context(), "backfill", "--spec", spec, "--db-url", dbURL, "--run-id", "second")
	generation := generationOfRun(c, c.Context(), db, "second")
	_, err = db.ExecContext(c.Context(), "ALTER TABLE "+ownedTargetTable+" RENAME TO moved_embeddings")
	c.Assert(err, qt.IsNil)

	_, refusal := runInferenceExpectingFailure(c, c.Context(), "retire", "--spec", spec, "--db-url", dbURL, "--generation", generation)

	c.Assert(refusal, qt.ErrorMatches, `(?s).*generation `+generation+` .* rows of moved_embeddings name it in column second_generation beside its vector column second; .*`)
}

// lockTable holds table so that no other session can read it, until the function
// it returns is called.
func lockTable(c *qt.C, db *sql.DB, table string) (release func()) {
	c.Helper()
	holder, err := db.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	release = func() { _ = holder.Rollback() }
	c.Cleanup(release)
	_, err = holder.ExecContext(c.Context(), "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
	c.Assert(err, qt.IsNil)
	return release
}

// withSetting is dbURL with a setting of its sessions.
func withSetting(dbURL, name, value string) string {
	parsed := must.Must(url.Parse(dbURL))
	query := parsed.Query()
	query.Set(name, value)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// deadPartition is a partitioned table with a vector column and a partition on a
// server nobody can connect to, so no read of the table ends.
const deadPartition = `CREATE EXTENSION postgres_fdw;
	CREATE SERVER dead FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host '127.0.0.1', port '1', dbname 'dead');
	CREATE USER MAPPING FOR CURRENT_USER SERVER dead OPTIONS (user 'nobody', password 'nobody');
	CREATE TABLE archive (id integer, note text, hidden vector(3)) PARTITION BY LIST (id);
	CREATE TABLE archive_near PARTITION OF archive FOR VALUES IN (1);
	CREATE FOREIGN TABLE archive_far PARTITION OF archive FOR VALUES IN (2) SERVER dead;
	`

// TestInferenceRetiresBesideATableTheServerCannotReadE2E drops the vector columns
// of a generation beside a table whose read fails. The failure neither stops the
// retirement nor ends its transaction: the plan and the retirement name the table
// with the answer of the server.
func TestInferenceRetiresBesideATableTheServerCannotReadE2E(t *testing.T) {
	c := qt.New(t)
	db, dbURL, spec, generation := preparedGeneration(c, "outbox", "public", "source_columns", "articles")
	_, err := db.ExecContext(c.Context(), deadPartition+dropBoth)
	c.Assert(err, qt.IsNil)
	const note = "Ptah could not finish reading archive, so it does not know whether vectors of the generation are there: " +
		"ERROR: could not connect to server \"dead\" (SQLSTATE 08001)"

	planned, retired := retireWithApproval(c, "--spec", spec, "--db-url", dbURL, "--generation", generation)

	c.Assert(planned, qt.Contains, "(0 rows)")
	c.Assert(planned, qt.Contains, note)
	c.Assert(retired, qt.Contains, note)
	c.Assert(retired, qt.Contains, "the outbox is gone")
}

// TestInferenceFindsAGenerationBehindATableTheServerCannotReadE2E renames the
// table of a generation beside a table whose read fails first. The search goes
// on to the renamed table and the retirement refuses.
func TestInferenceFindsAGenerationBehindATableTheServerCannotReadE2E(t *testing.T) {
	c := qt.New(t)
	db, dbURL, spec, generation := preparedGeneration(c, "immutable", "public", "source_columns", "articles")
	_, err := db.ExecContext(c.Context(), deadPartition+"ALTER TABLE articles RENAME TO docs")
	c.Assert(err, qt.IsNil)

	_, refusal := runInferenceExpectingFailure(c, c.Context(), "retire", "--spec", spec, "--db-url", dbURL, "--generation", generation)

	c.Assert(refusal, qt.ErrorMatches, `(?s).*rows of docs name it in column embedding_generation.*`)
}

// TestInferenceWaitsForATableThatIsLockedE2E drops the vector columns of a
// generation while another session holds a lock on a table with vectors, and
// retires over a connection that waits only so long. The table can be read a
// moment later, so the timeout is an error and no note.
func TestInferenceWaitsForATableThatIsLockedE2E(t *testing.T) {
	for _, test := range []struct{ setting, milliseconds, state string }{
		{setting: "lock_timeout", milliseconds: "300", state: "55P03"},
		{setting: "statement_timeout", milliseconds: "2000", state: "57014"},
	} {
		t.Run(test.setting, func(t *testing.T) {
			c := qt.New(t)
			db, dbURL, spec, generation := preparedGeneration(c, "immutable", "public", "source_columns", "articles")
			_, err := db.ExecContext(c.Context(), "CREATE TABLE archive (note text, hidden vector(3)); "+dropBoth)
			c.Assert(err, qt.IsNil)
			release := lockTable(c, db, "archive")
			retire := []string{"--spec", spec, "--db-url", withSetting(dbURL, test.setting, test.milliseconds), "--generation", generation}

			_, refusal := runInferenceExpectingFailure(c, c.Context(), append([]string{"retire"}, retire...)...)
			release()
			planned, _ := retireWithApproval(c, retire...)

			c.Assert(refusal, qt.ErrorMatches, `(?s).*look for generation `+generation+` in archive: .*`+test.state+`.*`)
			c.Assert(planned, qt.Contains, "(0 rows)")
		})
	}
}

// TestInferenceRetirementSearchesNothingUnderItsLockE2E retires a generation
// whose vector columns are gone while another session holds a lock on a table
// with vectors. The plan searches such a table, and the retirement does not: it
// locks the source, and every writer would wait for the search.
func TestInferenceRetirementSearchesNothingUnderItsLockE2E(t *testing.T) {
	c := qt.New(t)
	db, _, _, generation := preparedGeneration(c, "outbox", "public", "source_columns", "articles")
	_, err := db.ExecContext(c.Context(), "CREATE TABLE archive (note text, hidden vector(3)); "+dropBoth)
	c.Assert(err, qt.IsNil)
	lockTable(c, db, "archive")
	ctx, cancel := context.WithTimeout(c.Context(), 20*time.Second)
	defer cancel()

	release, err := embedpg.NewStore(db).RetireGenerationObjects(ctx, generation, embedstore.Pointer{}, 0,
		embedbackend.RetirementDestruction{Missing: embedbackend.MissingColumns{Vectors: true, Generations: true}})

	c.Assert(err, qt.IsNil)
	c.Assert(release.StorageGone, qt.IsTrue)
	c.Assert(release.Removed, qt.IsTrue)
}

// TestInferenceRetirementRefusesOtherMissingColumnsThanItsPlanE2E changes which
// recorded columns are there between the plan of a retirement and its run. The
// plan searched for the columns it found missing and for no others, so the run
// refuses and the generation stays.
func TestInferenceRetirementRefusesOtherMissingColumnsThanItsPlanE2E(t *testing.T) {
	both := embedbackend.MissingColumns{Vectors: true, Generations: true}
	for _, test := range []struct {
		name, changed, wantErr string
		planned                embedbackend.MissingColumns
		rows                   int
	}{
		{
			name: "both dropped since", changed: dropBoth, rows: 3,
			wantErr: "no column is missing, and now the columns embedding and embedding_generation are missing",
		},
		{
			name: "the vector column renamed since", changed: "ALTER TABLE articles RENAME embedding TO kept", rows: 3,
			wantErr: "no column is missing, and now the column embedding is missing",
		},
		{
			name: "both back since", changed: "SELECT 1", planned: both,
			wantErr: "the columns embedding and embedding_generation are missing, and now no column is missing",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, _, generation := preparedGeneration(c, "outbox", "public", "source_columns", "articles")
			_, err := db.ExecContext(c.Context(), test.changed)
			c.Assert(err, qt.IsNil)
			store := embedpg.NewStore(db)

			_, err = store.RetireGenerationObjects(c.Context(), generation, embedstore.Pointer{}, test.rows,
				embedbackend.RetirementDestruction{DropColumns: true, Missing: test.planned})
			registered, readErr := store.Generation(c.Context(), generation)

			c.Assert(err, qt.ErrorIs, embedstore.ErrConflict)
			c.Assert(err, qt.ErrorMatches, ".*the plan to retire generation "+generation+" found that "+test.wantErr+"; plan the retirement again")
			c.Assert(readErr, qt.IsNil)
			c.Assert(registered.Retired(), qt.IsFalse)
		})
	}
}

// unreadNote is the note that names the tables Ptah did not search.
var unreadNote = regexp.MustCompile(`this role cannot read every row of (?:[\w.]+, )*[\w.]+,`)
