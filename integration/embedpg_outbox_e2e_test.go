//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedpg"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// TestEmbedPGOutboxE2E is the part of #2068 the epic itself flagged as needing
// measurement rather than design: the exact PostgreSQL sequence a transactional
// outbox has to follow.
//
// Two claims, and neither can be established anywhere but against a live
// server with a second connection open:
//
// The event and the source change are ONE transaction. A rolled-back change
// leaves no event, which is the property an application writing both sides
// cannot have -- it has two writes and a hope.
//
// And a read is bounded by the snapshot's xmin rather than by a sequence. A
// sequence is allocated when a row is inserted and a transaction becomes
// visible when it commits, so an event can be committed and visible while an
// EARLIER sequence is still in flight. A cursor advanced past the visible one
// steps over the other, and that change is then processed by nothing, ever.
//
// It runs against plain PostgreSQL: an outbox holds keys and versions, and no
// part of it needs pgvector.
func TestEmbedPGOutboxE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	adminDB, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer adminDB.Close()

	name := fmt.Sprintf("ptah_outbox_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, adminDB, name)
	defer dropE2EDatabase(c, context.Background(), adminDB, name)

	url := replaceDatabaseName(c, dbURL, name)
	db, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	defer db.Close()

	spec := outboxSpec()
	_, err = db.ExecContext(ctx, `CREATE TABLE articles (
		id BIGINT PRIMARY KEY, title TEXT, body TEXT, updated_at TEXT NOT NULL)`)
	c.Assert(err, qt.IsNil)

	outbox, err := embedpg.NewOutbox(db, spec)
	c.Assert(err, qt.IsNil)
	store := embedpg.NewStore(db)
	c.Assert(store.EnsureSchema(ctx, must.Must(builtin.New()), capability.ForDialect(embedpg.Dialect)), qt.IsNil)

	assertNothingIsCapturedBeforeInstall(c, ctx, db, outbox)
	c.Assert(outbox.InstallForIsolatedSource(ctx), qt.IsNil)
	// Twice, because installing is what happens at the start of a run and a run
	// can be restarted.
	c.Assert(outbox.InstallForIsolatedSource(ctx), qt.IsNil)

	installed, err := outbox.Installed(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(installed, qt.IsTrue)
	assertAFailedReinstallKeepsTheLiveCapture(c, ctx, db, spec, outbox)

	assertEveryOperationIsCaptured(c, ctx, db, outbox)
	assertARolledBackChangeLeavesNoEvent(c, ctx, db, outbox)
	assertTheHorizonExcludesAnInFlightTransaction(c, ctx, db, url, outbox)
	assertAWriteToTheGenerationsOwnColumnsIsNotAChange(c, ctx, db, outbox)
	assertTheSequenceOrdersAndTheTransactionOnlyBounds(c, ctx, db, url, outbox)
	assertPruningRemovesOnlyWhatIsBehindTheCursor(c, ctx, store, outbox)
	assertAPageCutInsideATransactionResumesInsideIt(c, ctx, db, outbox)
	assertHalfAnInstallationIsNotInstalled(c, ctx, db, outbox)
	assertApplicationWriterCapturesChanges(c, ctx, db, outbox)
}

// assertAFailedReinstallKeepsTheLiveCapture forces a late installation error.
// The invalid watched column is reached only while creating the update trigger,
// after the installer has replaced the function and dropped both old triggers.
// All installation DDL must roll back together so a live generation never
// loses capture because a later prepare supplied a broken specification.
func assertAFailedReinstallKeepsTheLiveCapture(
	c *qt.C,
	ctx context.Context,
	db *sql.DB,
	spec embedgen.Spec,
	outbox *embedpg.Outbox,
) {
	c.Helper()
	_, err := db.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (51, 'before', 'body', '1')`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	start, err := outbox.Horizon(ctx)
	c.Assert(err, qt.IsNil)

	broken := spec
	broken.Source.InputFields = append(
		append([]string(nil), spec.Source.InputFields...), "no_such_watched_column")
	brokenOutbox, err := embedpg.NewOutbox(db, broken)
	c.Assert(err, qt.IsNil)
	err = brokenOutbox.InstallForIsolatedSource(ctx)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "no_such_watched_column")

	installed, err := outbox.Installed(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(installed, qt.IsTrue)
	_, err = db.ExecContext(ctx,
		`UPDATE articles SET title = 'after' WHERE id = 51`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	events, _, err := outbox.Since(ctx, embedcatchup.AtTransaction(start), 100)
	c.Assert(err, qt.IsNil)
	updates := eventsForKey(events, "51")
	c.Assert(updates, qt.HasLen, 1)
	c.Assert(updates[0].Operation, qt.Equals, embedcatchup.OperationUpdate)
}

// assertAPageCutInsideATransactionResumesInsideIt is stokaro/ptah#2628 measured
// against the server that produces it.
//
// One transaction writes more rows than the page holds. The read is bounded by
// the transaction and ORDERED by the sequence, so a cursor carrying only a
// transaction identity has to advance to the highest one the page held -- and
// every event of that transaction the page did not reach is then behind the
// cursor. Nothing reads it again: `Unprocessed` counts zero, the run reports
// caught up, and the rows keep whatever vector they had.
//
// The count that proves it is the UNION of two pages against the size of the
// transaction. Asserting only that the second page is non-empty passes with a
// cursor that went backwards, and asserting only its length passes with one
// that re-read the first page.
func assertAPageCutInsideATransactionResumesInsideIt(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	settleChanges(c, ctx, db)
	start, err := outbox.Horizon(ctx)
	c.Assert(err, qt.IsNil)

	transaction, err := db.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	for id := 900; id < 906; id++ {
		_, err = transaction.ExecContext(ctx,
			`INSERT INTO articles (id, title, body, updated_at) VALUES ($1, 'Bulk', 'b', '1')`, id)
		c.Assert(err, qt.IsNil)
	}
	c.Assert(transaction.Commit(), qt.IsNil)

	from := embedcatchup.AtTransaction(start)
	settleChanges(c, ctx, db)
	first, _, err := outbox.Since(ctx, from, 4)
	c.Assert(err, qt.IsNil)
	c.Assert(first, qt.HasLen, 4)
	// One transaction wrote them all, so the page ends inside it: the highest
	// transaction identity the page holds is also the lowest.
	c.Assert(first[0].Transaction, qt.Equals, first[3].Transaction)

	next := embedcatchup.After(first[3])
	second, _, err := outbox.Since(ctx, next, 4)
	c.Assert(err, qt.IsNil)
	c.Assert(second, qt.HasLen, 2)
	c.Assert(second[0].Transaction, qt.Equals, first[0].Transaction)

	c.Assert(eventKeysOf(append(first, second...)), qt.DeepEquals,
		[]string{"900", "901", "902", "903", "904", "905"})

	// And the barrier agrees: after the second page nothing is owed, which is
	// the count a cutover reads.
	unprocessed, err := outbox.Unprocessed(ctx, embedcatchup.After(second[1]))
	c.Assert(err, qt.IsNil)
	c.Assert(unprocessed, qt.Equals, 0)
}

// eventKeysOf is the single-column key of each event, in order.
func eventKeysOf(events []embedcatchup.Event) []string {
	keys := make([]string, 0, len(events))
	for _, event := range events {
		keys = append(keys, event.Key[0])
	}
	return keys
}

// assertHalfAnInstallationIsNotInstalled is what makes the completion condition
// mean anything.
//
// The capture is two triggers, and one of them can be dropped -- by a migration
// that rebuilt the table, by somebody tidying up, by a restore from a dump
// taken before the outbox existed. An installation check that answered yes to
// half of it reports a run as capturing changes while every insert, or every
// update, goes unrecorded.
func assertHalfAnInstallationIsNotInstalled(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	names := outbox.TriggerNames()
	c.Assert(names, qt.HasLen, 2)

	for _, name := range names {
		_, err := db.ExecContext(ctx,
			fmt.Sprintf(`DROP TRIGGER %q ON articles`, name))
		c.Assert(err, qt.IsNil)

		installed, err := outbox.Installed(ctx)
		c.Assert(err, qt.IsNil)
		c.Assert(installed, qt.IsFalse, qt.Commentf("with %s dropped", name))

		c.Assert(outbox.InstallForIsolatedSource(ctx), qt.IsNil)
		installed, err = outbox.Installed(ctx)
		c.Assert(err, qt.IsNil)
		c.Assert(installed, qt.IsTrue)
	}
}

// assertTheSequenceOrdersAndTheTransactionOnlyBounds separates when a row was
// WRITTEN from when its transaction first needed an identity.
//
// PostgreSQL assigns a transaction its identity at its first write ANYWHERE. So
// a transaction that touched an unrelated table, then waited, then updated this
// row holds an identity EARLIER than a transaction that reached this row and
// committed in the meantime -- and the update still happened after the insert.
//
// Ordering the outbox by transaction identity resolves that pair backwards and
// keeps the insert as the last word, which leaves the target holding a vector
// for text the row no longer has. The two orders agree in every ordinary case,
// which is why this fixture has to arrange the disagreement on purpose.
func assertTheSequenceOrdersAndTheTransactionOnlyBounds(
	c *qt.C, ctx context.Context, db *sql.DB, url string, outbox *embedpg.Outbox,
) {
	c.Helper()
	_, err := db.ExecContext(ctx, `CREATE TABLE unrelated (id BIGINT PRIMARY KEY)`)
	c.Assert(err, qt.IsNil)

	early, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	defer early.Close()

	// This transaction takes its identity now, from a table the outbox knows
	// nothing about.
	first, err := early.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	_, err = first.ExecContext(ctx, `INSERT INTO unrelated (id) VALUES (1)`)
	c.Assert(err, qt.IsNil)

	// A later transaction writes to the source and commits, so its event has
	// the SMALLER sequence and the LARGER transaction identity.
	_, err = db.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (7, 'Written', 'first', '1')`)
	c.Assert(err, qt.IsNil)

	// Now the older transaction reaches the source, and commits.
	_, err = first.ExecContext(ctx, `UPDATE articles SET title = 'Written second', updated_at = '2' WHERE id = 7`)
	c.Assert(err, qt.IsNil)
	c.Assert(first.Commit(), qt.IsNil)

	settleChanges(c, ctx, db)
	events, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 200)
	c.Assert(err, qt.IsNil)
	aboutSeven := eventsForKey(events, "7")
	c.Assert(aboutSeven, qt.HasLen, 2)
	// The disagreement is real: the second write carries the smaller identity.
	c.Assert(aboutSeven[1].Transaction < aboutSeven[0].Transaction, qt.IsTrue,
		qt.Commentf("the fixture did not produce the disagreement it exists for: %d then %d",
			aboutSeven[0].Transaction, aboutSeven[1].Transaction))
	c.Assert(aboutSeven[0].Operation, qt.Equals, embedcatchup.OperationInsert)
	c.Assert(aboutSeven[1].Operation, qt.Equals, embedcatchup.OperationUpdate)

	collapsed := embedcatchup.Collapse(aboutSeven)
	c.Assert(collapsed, qt.HasLen, 1)
	c.Assert(collapsed[0].Operation, qt.Equals, embedcatchup.OperationUpdate)
	c.Assert(collapsed[0].Version, qt.Equals, "2")
}

// eventsForKey picks out the events about one row, in the order they arrived.
func eventsForKey(events []embedcatchup.Event, key string) []embedcatchup.Event {
	var matching []embedcatchup.Event
	for _, event := range events {
		if len(event.Key) == 1 && event.Key[0] == key {
			matching = append(matching, event)
		}
	}
	return matching
}

// outboxSpec is the generation whose source the outbox watches.
func outboxSpec() embedgen.Spec {
	return embedgen.Spec{
		Source: embedgen.Source{
			Schema: "public", Table: "articles",
			KeyFields: []string{"id"}, InputFields: []string{"title", "body"},
			VersionStrategy: embedgen.VersionUpdatedAt, VersionField: "updated_at",
		},
		Preprocessing: embedgen.Preprocessing{Separator: "\n", NullPolicy: embedgen.NullAsEmpty},
		Model: embedgen.Model{
			Provider: "fake", Identifier: "fake-model", Revision: "1", ReportedDimension: 4,
		},
		Target: embedgen.Target{
			Schema: "public", Table: "articles", Column: "embedding",
			Representation: "vector", Metric: embedgen.MetricCosine,
		},
	}
}

// assertNothingIsCapturedBeforeInstall is the control the whole test needs.
//
// Without it, an outbox that captured nothing at all would satisfy the
// rolled-back-change assertion below and every other absence in this file.
func assertNothingIsCapturedBeforeInstall(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	installed, err := outbox.Installed(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(installed, qt.IsFalse)

	_, err = db.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (99, 'before', 'install', '0')`)
	c.Assert(err, qt.IsNil)
	// And the outbox table does not exist yet, so there is nowhere for it to
	// have gone. Installing below is what creates it.
	_, err = db.ExecContext(ctx, `DELETE FROM articles WHERE id = 99`)
	c.Assert(err, qt.IsNil)
}

// assertEveryOperationIsCaptured walks the three event classes.
func assertEveryOperationIsCaptured(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	settleChanges(c, ctx, db)
	start, err := outbox.Horizon(ctx)
	c.Assert(err, qt.IsNil)
	statements := []string{
		`INSERT INTO articles (id, title, body, updated_at) VALUES (1, 'First', 'a', '7')`,
		`UPDATE articles SET title = 'First again', updated_at = '8' WHERE id = 1`,
		`DELETE FROM articles WHERE id = 1`,
	}
	for _, statement := range statements {
		_, err = db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	settleChanges(c, ctx, db)
	events, horizon, err := outbox.Since(ctx, embedcatchup.AtTransaction(start), 100)

	c.Assert(err, qt.IsNil)
	c.Assert(horizon > 0, qt.IsTrue)
	c.Assert(operationsOf(events), qt.DeepEquals, []embedcatchup.Operation{
		embedcatchup.OperationInsert, embedcatchup.OperationUpdate, embedcatchup.OperationDelete,
	})
	for _, event := range events {
		c.Assert(event.Key, qt.DeepEquals, []string{"1"})
	}
	// The version travels with the change rather than being read afterwards:
	// the update's event carries what the row said at the moment it changed,
	// and the delete carries what OLD held.
	c.Assert(versionsOf(events), qt.DeepEquals, []string{"7", "8", "8"})
	// And collapsing three events about one key leaves the last word.
	collapsed := embedcatchup.Collapse(events)
	c.Assert(collapsed, qt.HasLen, 1)
	c.Assert(collapsed[0].Operation, qt.Equals, embedcatchup.OperationDelete)
}

// assertAWriteToTheGenerationsOwnColumnsIsNotAChange is why the update trigger
// carries a WHEN clause.
//
// A generation's vector column lives ON the source table, so every vector Ptah
// writes is an update to it. An outbox that recorded those would hand catch-up
// an event for each vector it had just written, which it would reread,
// re-embed, and write again. Measured before the clause existed: the catch-up
// loop did not terminate.
//
// The control is the same statement touching a column the generation reads,
// which does produce an event -- otherwise a trigger that recorded nothing at
// all would satisfy this.
func assertAWriteToTheGenerationsOwnColumnsIsNotAChange(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	for _, statement := range []string{
		`ALTER TABLE articles ADD COLUMN embedding_state TEXT`,
		`ALTER TABLE articles ADD COLUMN unrelated_note TEXT`,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (4, 'Fourth', 'text', '1')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	settleChanges(c, ctx, db)
	before, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 200)
	c.Assert(err, qt.IsNil)

	_, err = db.ExecContext(ctx, `UPDATE articles SET embedding_state = 'upsert' WHERE id = 4`)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(ctx, `UPDATE articles SET unrelated_note = 'a note' WHERE id = 4`)
	c.Assert(err, qt.IsNil)

	settleChanges(c, ctx, db)
	quiet, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 200)
	c.Assert(err, qt.IsNil)
	c.Assert(quiet, qt.HasLen, len(before))

	// The control: a column the generation reads.
	_, err = db.ExecContext(ctx, `UPDATE articles SET body = 'text again' WHERE id = 4`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	loud, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 200)
	c.Assert(err, qt.IsNil)
	c.Assert(loud, qt.HasLen, len(before)+1)
	// And so is the version, even when the input is untouched: freshness
	// compares versions, so a row whose version moved is a row whose target
	// record is out of date.
	_, err = db.ExecContext(ctx, `UPDATE articles SET updated_at = '99' WHERE id = 4`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	versioned, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 200)
	c.Assert(err, qt.IsNil)
	c.Assert(versioned, qt.HasLen, len(before)+2)

	_, err = db.ExecContext(ctx, `DELETE FROM articles WHERE id = 4`)
	c.Assert(err, qt.IsNil)
}

// assertARolledBackChangeLeavesNoEvent is the property a trigger has and an
// application write does not.
func assertARolledBackChangeLeavesNoEvent(
	c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox,
) {
	c.Helper()
	settleChanges(c, ctx, db)
	before, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)

	transaction, err := db.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	_, err = transaction.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (2, 'Rolled', 'back', '9')`)
	c.Assert(err, qt.IsNil)
	c.Assert(transaction.Rollback(), qt.IsNil)

	settleChanges(c, ctx, db)
	after, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)

	c.Assert(err, qt.IsNil)
	c.Assert(after, qt.HasLen, len(before))
	// The control: the same statement committed does produce one.
	_, err = db.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (2, 'Committed', 'yes', '9')`)
	c.Assert(err, qt.IsNil)
	settleChanges(c, ctx, db)
	committed, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)
	c.Assert(committed, qt.HasLen, len(before)+1)
}

// assertTheHorizonExcludesAnInFlightTransaction is the measurement the epic
// asked for.
//
// A second connection writes an event and holds its transaction open. That
// event is committed to nothing: it may appear or it may vanish. A reader that
// returned it would process a change that never happened; a reader that skipped
// past it would lose the change when it does commit. So it is not returned AND
// the horizon does not move past it -- and once the transaction commits, the
// same call returns it.
func assertTheHorizonExcludesAnInFlightTransaction(
	c *qt.C, ctx context.Context, db *sql.DB, url string, outbox *embedpg.Outbox,
) {
	c.Helper()
	settleChanges(c, ctx, db)
	settled, horizonBefore, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)

	// A separate pool, because a transaction held open on the shared one would
	// starve everything else in this test.
	other, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	defer other.Close()
	inFlight, err := other.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	_, err = inFlight.ExecContext(ctx,
		`INSERT INTO articles (id, title, body, updated_at) VALUES (3, 'In', 'flight', '10')`)
	c.Assert(err, qt.IsNil)
	var inFlightXID uint64
	c.Assert(inFlight.QueryRowContext(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&inFlightXID), qt.IsNil)
	// A later transaction concludes while the earlier one is still open. A
	// horizon that follows completed transactions rather than open ones passes
	// the open one here.
	_, err = db.ExecContext(ctx, `SELECT pg_current_xact_id()`)
	c.Assert(err, qt.IsNil)

	during, horizonDuring, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)
	c.Assert(during, qt.HasLen, len(settled))
	// The horizon is held back by the open transaction rather than racing past
	// it. That is what makes advancing a cursor to it safe. The bound is the
	// open transaction's own id: other sessions on a shared server conclude
	// transactions meanwhile and may move the horizon up to it, never past it.
	c.Assert(horizonDuring >= horizonBefore, qt.IsTrue,
		qt.Commentf("horizon went back from %d to %d", horizonBefore, horizonDuring))
	c.Assert(horizonDuring <= inFlightXID, qt.IsTrue,
		qt.Commentf("horizon %d moved past the open transaction %d", horizonDuring, inFlightXID))
	unprocessed, err := outbox.Unprocessed(ctx, embedcatchup.Cursor{})
	c.Assert(err, qt.IsNil)
	c.Assert(unprocessed, qt.Equals, len(settled))

	c.Assert(inFlight.Commit(), qt.IsNil)

	settleChanges(c, ctx, db)
	after, horizonAfter, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)
	c.Assert(horizonAfter > inFlightXID, qt.IsTrue,
		qt.Commentf("horizon %d did not move past the committed transaction %d", horizonAfter, inFlightXID))
	c.Assert(after, qt.HasLen, len(settled)+1)
	c.Assert(after[len(after)-1].Key, qt.DeepEquals, []string{"3"})
	c.Assert(after[len(after)-1].Operation, qt.Equals, embedcatchup.OperationInsert)
}

// assertPruningRemovesOnlyWhatIsBehindTheCursor keeps a tombstone a paused run
// still owes.
//
// An outbox nobody prunes grows for as long as the application writes. One
// pruned by time rather than by what was processed drops the delete a stopped
// run has not seen, and the target then holds a vector for a row the source no
// longer has -- which verification reports as an unexpected row and no amount of
// re-running fixes.
func assertPruningRemovesOnlyWhatIsBehindTheCursor(
	c *qt.C, ctx context.Context, store *embedpg.Store, outbox *embedpg.Outbox,
) {
	c.Helper()
	events, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)
	c.Assert(len(events) >= 3, qt.IsTrue)
	cursor := events[1].Transaction

	created := time.Now().UTC()
	generation := embedstore.Generation{
		Identity: "prune-floor-generation", SpecDigest: "prune-floor-generation",
		Name: "prune floor", TargetSchema: "public", TargetTable: "articles",
		TargetColumn: "embedding_prune_floor", SourceSchema: "public", SourceTable: "articles",
		CreatedAt: created,
	}
	_, err = store.RegisterGeneration(ctx, generation)
	c.Assert(err, qt.IsNil)
	run := embedrun.Run{
		ID: "prune-floor-run", SpecDigest: generation.SpecDigest,
		GenerationIdentity: generation.Identity, Environment: "test",
		Source: embedpg.SourceIdentity("public", "articles"), Target: "articles.embedding_prune_floor",
		ProviderProfile: "test", PtahVersion: "test", Phase: embedrun.PhaseCaughtUp,
		Status: embedrun.StatusPaused, CatchUpWatermark: fmt.Sprint(cursor),
		CreatedAt: created, UpdatedAt: created,
	}
	c.Assert(store.CreateRun(ctx, run), qt.IsNil)

	floor, found, removed, err := store.PruneOutbox(ctx, outbox)

	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(floor.Position.Transaction, qt.Equals, cursor)
	c.Assert(removed, qt.Equals, int64(1))
	remaining, _, err := outbox.Since(ctx, embedcatchup.Cursor{}, 100)
	c.Assert(err, qt.IsNil)
	c.Assert(remaining, qt.HasLen, len(events)-1)
	c.Assert(remaining[0].Transaction, qt.Equals, cursor)
}

// operationsOf lists what a set of events said happened.
func operationsOf(events []embedcatchup.Event) []embedcatchup.Operation {
	operations := make([]embedcatchup.Operation, 0, len(events))
	for _, event := range events {
		operations = append(operations, event.Operation)
	}
	return operations
}

// versionsOf lists the source versions the events carried.
func versionsOf(events []embedcatchup.Event) []string {
	versions := make([]string, 0, len(events))
	for _, event := range events {
		versions = append(versions, event.Version)
	}
	return versions
}

// A writer has DML rights on the source alone. Roll back the role together
// with its grants and writes so the fixture leaves no cluster-wide objects.
func assertApplicationWriterCapturesChanges(c *qt.C, ctx context.Context, db *sql.DB, outbox *embedpg.Outbox) {
	c.Helper()
	tx, err := db.BeginTx(ctx, nil)
	c.Assert(err, qt.IsNil)
	defer tx.Rollback()
	id := time.Now().UnixNano()
	role := fmt.Sprintf("ptah_outbox_writer_%d", id)
	_, err = tx.ExecContext(ctx, "CREATE ROLE "+role+" NOLOGIN")
	c.Assert(err, qt.IsNil)
	grant := fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON public.articles TO ptah_outbox_writer_%d", id)
	_, err = tx.ExecContext(ctx, grant)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(ctx, "SET LOCAL ROLE "+role)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(ctx, `SET LOCAL search_path=pg_catalog;
		INSERT INTO public.articles(id,title,updated_at) VALUES (812345,'first','v1');
		UPDATE public.articles SET title='second' WHERE id=812345;
		DELETE FROM public.articles WHERE id=812345`)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(ctx, "RESET ROLE")
	c.Assert(err, qt.IsNil)
	var events int
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM public."`+outbox.TableName()+`" WHERE xact=pg_current_xact_id()::text::bigint`).Scan(&events)
	c.Assert(err, qt.IsNil)
	c.Assert(events, qt.Equals, 3)
}
