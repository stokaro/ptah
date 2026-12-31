package migrationwrite

// White-box testing required: the tests inject publication failures and inspect
// the private journal to check recovery across process interruptions.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/pathguard"
	"ptah.run/migration/migrationfile"
)

func TestWriteMigrationFilesAt_CollisionRejectsStalePlan(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	// A non-cooperating writer claimed version 2 after this run allocated 1..2.
	// Publishing the stale plan must fail instead of silently moving it above
	// a migration that was never replayed.
	c.Assert(os.WriteFile(filepath.Join(dir, "2_add_email_concurrent_indexes.sql"), []byte("taken"), 0o600), qt.IsNil)
	contents := []MigrationFileContent{
		{NameSuffix: "_transactional", SQL: "SELECT 1;"},
		{NameSuffix: "_concurrent_indexes", SQL: "SELECT 2;", NoTransaction: true},
	}
	writer := openTestWriter(c, dir)

	batch, err := stageMigrationBatchAt(writer, "add_email", 1, contents)
	c.Assert(err, qt.IsNil)
	published, err := publishMigrationBatch(writer, batch)

	c.Assert(err, qt.ErrorMatches, `migration directory changed during publication: .*2_add_email_concurrent_indexes\.sql already exists`)
	c.Assert(published, qt.Equals, 1)
	c.Assert(rollBackUnjournaledBatch(writer, batch, published), qt.IsNil)
	// The colliding file kept its content and no version-1 leftover remains
	// from the aborted attempt.
	taken, readErr := os.ReadFile(filepath.Join(dir, "2_add_email_concurrent_indexes.sql"))
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(taken), qt.Equals, "taken")
	_, leftoverErr := os.Stat(filepath.Join(dir, "1_add_email_transactional.sql"))
	c.Assert(leftoverErr, qt.ErrorIs, os.ErrNotExist)
}

func TestWriteMigrationFiles_FailedWriteRollsBackEarlierFiles(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	// The second file's name exceeds the filesystem's name limit, so its
	// create fails with a non-collision error after the first file was
	// already written; the batch rolls back completely.
	oversizedSuffix := "_" + strings.Repeat("x", 512)
	writer := openTestWriter(c, dir)

	batch, err := stageMigrationBatch(writer, "add_email", []MigrationFileContent{
		{NameSuffix: "_transactional", SQL: "SELECT 1;"},
		{NameSuffix: oversizedSuffix, SQL: "SELECT 2;", NoTransaction: true},
	})
	c.Assert(err, qt.IsNil)
	published, err := publishMigrationBatch(writer, batch)

	c.Assert(err, qt.ErrorMatches, `publish migration file: .*`)
	c.Assert(published, qt.Equals, 1)
	c.Assert(rollBackUnjournaledBatch(writer, batch, published), qt.IsNil)
	_, leftoverErr := os.Stat(filepath.Join(dir, "1_add_email_transactional.sql"))
	c.Assert(leftoverErr, qt.ErrorIs, os.ErrNotExist)
}

func TestPublishMigrationBatch_ExclusiveCopyMode(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"copy",
		1,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(err, qt.IsNil)
	batch.mode = publicationModeCopy

	published, err := publishMigrationBatch(writer, batch)

	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)
	stagedInfo, err := os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.IsNil)
	finalInfo, err := os.Stat(batch.paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(os.SameFile(stagedInfo, finalInfo), qt.IsFalse)
	stagedContents, err := os.ReadFile(stagedPath(writer, batch, 0))
	c.Assert(err, qt.IsNil)
	finalContents, err := os.ReadFile(batch.paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(finalContents, qt.DeepEquals, stagedContents)
	c.Assert(rollBackUnjournaledBatch(writer, batch, published), qt.IsNil)
}

func TestWritePublicationJournal_FallsBackWithoutHardLinks(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	journal := publicationJournal{
		Version:    publicationJournalVersion,
		CommitMode: publicationCommitModeAtlasSum,
		Entries: []publicationEntry{{
			Staged: ".ptah-migrate-diff-staged.tmp",
			Final:  "1_copy.sql",
			Mode:   string(publicationModeCopy),
			Digest: contentDigest([]byte("sum")),
		}},
		Sum: []byte("sum"),
	}

	err := writePublicationJournalWithLink(
		writer,
		journal,
		func(string, string) error {
			return syscall.ENOTSUP
		},
	)

	c.Assert(err, qt.IsNil)
	journalPath := testJournalPath(writer)
	got, err := readPublicationJournal(writer)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, journal)
	backups, err := filepath.Glob(journalPath + ".*.tmp")
	c.Assert(err, qt.IsNil)
	c.Assert(backups, qt.HasLen, 1)
	c.Assert(os.WriteFile(journalPath, []byte("{"), 0o600), qt.IsNil)
	got, err = readPublicationJournal(writer)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, journal)
	c.Assert(removePublicationJournal(writer), qt.IsNil)
}

func TestMigrationWriterPublishArtifacts_PublishesCompleteBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	migrationWriter, err := OpenMigrationWriter(nil, dir)
	c.Assert(err, qt.IsNil)
	defer func() { _ = migrationWriter.Close() }()

	paths, err := migrationWriter.PublishArtifacts(
		t.Context(),
		[]PublicationArtifact{
			{Name: "1_change.up.sql", Contents: []byte("SELECT 1;\n")},
			{Name: "1_change.down.sql", Contents: []byte("SELECT 2;\n")},
			{Name: "1_change.safety.json", Contents: []byte("{}\n")},
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(paths, qt.HasLen, 3)
	up, err := os.ReadFile(paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(up), qt.Equals, "SELECT 1;\n")
	down, err := os.ReadFile(paths[1])
	c.Assert(err, qt.IsNil)
	c.Assert(string(down), qt.Equals, "SELECT 2;\n")
	report, err := os.ReadFile(paths[2])
	c.Assert(err, qt.IsNil)
	c.Assert(string(report), qt.Equals, "{}\n")
	writer := openTestWriter(c, dir)
	journalPath := testJournalPath(writer)
	_, err = os.Stat(journalPath)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(journalPath + publicationCommitMarkerSuffix)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestMigrationWriterPublishArtifacts_CollisionRollsBackWholeBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	existingPath := filepath.Join(dir, "1_change.down.sql")
	c.Assert(os.WriteFile(existingPath, []byte("existing\n"), 0o600), qt.IsNil)
	migrationWriter, err := OpenMigrationWriter(nil, dir)
	c.Assert(err, qt.IsNil)
	defer func() { _ = migrationWriter.Close() }()

	paths, err := migrationWriter.PublishArtifacts(
		t.Context(),
		[]PublicationArtifact{
			{Name: "1_change.up.sql", Contents: []byte("SELECT 1;\n")},
			{Name: "1_change.down.sql", Contents: []byte("SELECT 2;\n")},
		},
	)

	c.Assert(err, qt.ErrorMatches, `migration directory changed during publication: .* already exists`)
	c.Assert(paths, qt.IsNil)
	_, err = os.Stat(filepath.Join(dir, "1_change.up.sql"))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	existing, err := os.ReadFile(existingPath)
	c.Assert(err, qt.IsNil)
	c.Assert(string(existing), qt.Equals, "existing\n")
	staged, err := filepath.Glob(filepath.Join(dir, stagedMigrationPattern))
	c.Assert(err, qt.IsNil)
	c.Assert(staged, qt.HasLen, 0)
	writer := openTestWriter(c, dir)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestStageMigrationBatch_FallsBackToExclusiveCopy(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)

	batch, err := stageMigrationBatchAtWithModeDetector(
		writer,
		"copy",
		[]string{"1"},
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
		atlasmigrateimport.FormatAtlas,
		func(d *pathguard.OpenedDirectory, stagedName string) (publicationMode, error) {
			return detectPublicationModeWithLink(
				d,
				stagedName,
				func(string, string) error {
					return syscall.ENOTSUP
				},
			)
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(batch.mode, qt.Equals, publicationModeCopy)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)
	stagedInfo, err := os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.IsNil)
	finalInfo, err := os.Stat(batch.paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(os.SameFile(stagedInfo, finalInfo), qt.IsFalse)
	c.Assert(rollBackUnjournaledBatch(writer, batch, published), qt.IsNil)
}

func TestWriteDiffArtifacts_SumPublishFailureRollsBackMigrations(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "atlas.sum"), 0o700), qt.IsNil)
	baseSnapshot, err := migrationsnapshot.CaptureStable(os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	writer := openTestWriter(c, dir)

	result, err := WriteDiffArtifacts(
		t.Context(),
		writer,
		"add_email",
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
		baseSnapshot,
		nil,
		Layout{},
	)

	c.Assert(err, qt.ErrorMatches, `write atlas\.sum: .*`)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	entries, readErr := os.ReadDir(dir)
	c.Assert(readErr, qt.IsNil)
	c.Assert(entries, qt.HasLen, 1)
	c.Assert(entries[0].Name(), qt.Equals, "atlas.sum")
	c.Assert(entries[0].IsDir(), qt.IsTrue)
}

func TestWriteDiffArtifacts_GooseNoTransactionPublishesWholeFileDirective(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	baseSnapshot, err := migrationsnapshot.CaptureStable(os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	writer := openTestWriter(c, dir)

	result, err := WriteDiffArtifacts(
		t.Context(),
		writer,
		"concurrent_index",
		[]MigrationFileContent{{
			SQL:                  "CREATE INDEX CONCURRENTLY idx_widgets_id ON widgets (id);",
			DownSQL:              "DROP INDEX CONCURRENTLY idx_widgets_id;",
			NoTransaction:        true,
			ReverseNoTransaction: true,
			Statements:           sqlStatements("CREATE INDEX CONCURRENTLY idx_widgets_id ON widgets (id)"),
			ReverseStatements:    sqlStatements("DROP INDEX CONCURRENTLY idx_widgets_id"),
		}},
		baseSnapshot,
		nil,
		Layout{Format: atlasmigrateimport.FormatGoose},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(result.MigrationPaths, qt.HasLen, 1)
	contents, readErr := os.ReadFile(result.MigrationPaths[0])
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(contents), qt.Equals,
		"-- +goose NO TRANSACTION\n-- +goose Up\n"+
			"CREATE INDEX CONCURRENTLY idx_widgets_id ON widgets (id);\n\n"+
			"-- +goose Down\nDROP INDEX CONCURRENTLY idx_widgets_id;\n")
	_, statErr := os.Stat(filepath.Join(dir, "atlas.sum"))
	c.Assert(statErr, qt.IsNil)
}

func TestRecoverPendingPublication_RollsBackInterruptedBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	initialPath := filepath.Join(dir, "1_initial.sql")
	c.Assert(os.WriteFile(initialPath, []byte("SELECT 1;"), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"interrupted",
		2,
		[]MigrationFileContent{{SQL: "SELECT 2;"}},
	)
	c.Assert(err, qt.IsNil)
	_, _ = beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 2;"}},
	)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	_, err = os.Stat(batch.paths[0])
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	result, err := migratesum.VerifyWithFormat(os.DirFS(dir), migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(result.OK(), qt.IsTrue)
}

func TestRecoverPendingPublication_RollsBackInterruptedCopyBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	initialPath := filepath.Join(dir, "1_initial.sql")
	c.Assert(os.WriteFile(initialPath, []byte("SELECT 1;"), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"interrupted_copy",
		2,
		[]MigrationFileContent{{SQL: "SELECT 2;"}},
	)
	c.Assert(err, qt.IsNil)
	batch.mode = publicationModeCopy
	_, _ = beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 2;"}},
	)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	_, err = os.Stat(batch.paths[0])
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	result, err := migratesum.VerifyWithFormat(
		os.DirFS(dir),
		migrationfile.DirFormatAtlas,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(result.OK(), qt.IsTrue)
}

func TestRecoverPendingPublication_RollsBackInterruptedMoveBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"interrupted_move",
		1,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(err, qt.IsNil)
	batch.mode = publicationModeWriteThroughMove
	_, _ = beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)
	_, err = os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	_, err = os.Stat(batch.paths[0])
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestRecoverPendingPublication_CleansQuarantineOnlyStateForEveryMode(t *testing.T) {
	tests := []struct {
		name string
		mode publicationMode
	}{
		{name: "hard link", mode: publicationModeHardLink},
		{name: "copy", mode: publicationModeCopy},
		{name: "write-through move", mode: publicationModeWriteThroughMove},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writer := openTestWriter(c, dir)
			batch, err := stageMigrationBatchAt(
				writer,
				"interrupted",
				1,
				[]MigrationFileContent{{SQL: "SELECT 1;"}},
			)
			c.Assert(err, qt.IsNil)
			batch.mode = test.mode
			_, _ = beginTestPublication(
				c,
				writer,
				batch,
				[]MigrationFileContent{{SQL: "SELECT 1;"}},
			)
			published, err := publishMigrationBatch(writer, batch)
			c.Assert(err, qt.IsNil)
			c.Assert(published, qt.Equals, 1)
			quarantinePath := stagedPath(writer, batch, 0) + publicationRollbackSuffix
			c.Assert(os.Rename(batch.paths[0], quarantinePath), qt.IsNil)
			c.Assert(removeRootedFiles(writer.dir, batch.stagedNames), qt.IsNil)

			c.Assert(RecoverBoundPublication(writer), qt.IsNil)

			_, err = os.Stat(batch.paths[0])
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
			_, err = os.Stat(stagedPath(writer, batch, 0))
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
			_, err = os.Stat(quarantinePath)
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
			_, err = os.Stat(testJournalPath(writer))
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

func TestRemovePublicationJournal_RetireFailurePreservesCommitMarker(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	journalPath := testJournalPath(writer)
	markerPath := journalPath + publicationCommitMarkerSuffix
	c.Assert(os.WriteFile(journalPath, []byte("{}"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(markerPath, []byte("committed"), 0o600), qt.IsNil)
	retireErr := errors.New("injected journal retirement failure")

	err := removePublicationJournalWithRetirer(
		writer,
		func(*pathguard.OpenedDirectory, string, string) error {
			return retireErr
		},
	)

	c.Assert(err, qt.ErrorIs, retireErr)
	_, err = os.Stat(journalPath)
	c.Assert(err, qt.IsNil)
	_, err = os.Stat(markerPath)
	c.Assert(err, qt.IsNil)
}

func TestRecoverPendingPublication_FinalizesMarkerCommittedBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageArtifactBatch(
		writer,
		[]PublicationArtifact{
			{Name: "1_change.up.sql", Contents: []byte("SELECT 1;\n")},
			{Name: "1_change.safety.json", Contents: []byte("{}\n")},
		},
	)
	c.Assert(err, qt.IsNil)
	journal, err := beginMarkerPublication(writer, batch)
	c.Assert(err, qt.IsNil)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 2)
	c.Assert(writePublicationCommitMarker(writer, journal), qt.IsNil)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	up, err := os.ReadFile(batch.paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(up), qt.Equals, "SELECT 1;\n")
	report, err := os.ReadFile(batch.paths[1])
	c.Assert(err, qt.IsNil)
	c.Assert(string(report), qt.Equals, "{}\n")
	journalPath := testJournalPath(writer)
	_, err = os.Stat(journalPath)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(journalPath + publicationCommitMarkerSuffix)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(journalPath + publicationCleanupSuffix)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestRecoverPendingPublication_FinalizesCommittedBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"committed",
		1,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(err, qt.IsNil)
	journal, sum := beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)
	_, err = publishDirSum(writer, sum)
	c.Assert(err, qt.IsNil)
	committed, err := publicationCommitted(writer, journal)
	c.Assert(err, qt.IsNil)
	c.Assert(committed, qt.IsTrue)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	contents, err := os.ReadFile(batch.paths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "SELECT 1;")
	_, err = os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	result, err := migratesum.VerifyWithFormat(os.DirFS(dir), migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(result.OK(), qt.IsTrue)
}

func TestRecoverPendingPublication_RejectsForeignCollision(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"collision",
		1,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(err, qt.IsNil)
	_, _ = beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(os.WriteFile(batch.paths[0], []byte("foreign"), 0o600), qt.IsNil)

	err = RecoverBoundPublication(writer)

	c.Assert(err, qt.ErrorMatches, `cannot safely recover migration publication: .* content changed; preserved at .*`)
	_, err = os.Stat(batch.paths[0])
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	contents, err := os.ReadFile(stagedPath(writer, batch, 0) + publicationRollbackSuffix)
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "foreign")
	_, err = os.Stat(stagedPath(writer, batch, 0))
	c.Assert(err, qt.IsNil)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.IsNil)
}

// TestAbortPendingPublication_RejectsForeignReplacement runs every publication
// mode, because the platform picks one and the refusal has to hold under all
// three.
//
// Letting platformPublicationMode choose would make it a test of the host: Unix
// detects hard links and publishes by adding a second name, so the staging
// entry survives, while Windows publishes by an atomic rename that consumes it.
// Only the last assertion depends on that -- the refusal, the preserved foreign
// bytes and the retained journal are identical in all three modes.
//
// Pinning one mode is the smaller change and the worse one: it retires the mode
// Windows actually uses from the test that covers this path.
// retainedStagingEntries reports how many staging entries a published batch
// leaves behind, from the mode the journal recorded for it.
//
// Publishing by rename consumes the staging entry; publishing by hard link or
// by copy adds a second name and leaves it. The journal is the only place a
// test can learn which happened when the batch was staged inside the code
// under test.
func retainedStagingEntries(c *qt.C, writer *WriterDir) int {
	c.Helper()
	journal, err := readPublicationJournal(writer)
	c.Assert(err, qt.IsNil)
	c.Assert(journal.Entries, qt.Not(qt.HasLen), 0)
	retained := 0
	for _, entry := range journal.Entries {
		if publicationMode(entry.Mode) != publicationModeWriteThroughMove {
			retained++
		}
	}
	return retained
}

func TestAbortPendingPublication_RejectsForeignReplacement(t *testing.T) {
	tests := []struct {
		name string
		mode publicationMode
		// stagedSurvives records whether publication leaves the staging entry
		// behind. A rename consumes it; a link or a copy does not.
		stagedSurvives bool
	}{
		{name: "hard link", mode: publicationModeHardLink, stagedSurvives: true},
		{name: "copy", mode: publicationModeCopy, stagedSurvives: true},
		{name: "write-through move", mode: publicationModeWriteThroughMove, stagedSurvives: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writer := openTestWriter(c, dir)
			batch, err := stageMigrationBatchAt(
				writer,
				"collision",
				1,
				[]MigrationFileContent{{SQL: "SELECT 1;"}},
			)
			c.Assert(err, qt.IsNil)
			batch.mode = test.mode
			_, _ = beginTestPublication(
				c,
				writer,
				batch,
				[]MigrationFileContent{{SQL: "SELECT 1;"}},
			)
			published, err := publishMigrationBatch(writer, batch)
			c.Assert(err, qt.IsNil)
			c.Assert(published, qt.Equals, 1)
			c.Assert(os.Remove(batch.paths[0]), qt.IsNil)
			c.Assert(os.WriteFile(batch.paths[0], []byte("foreign"), 0o600), qt.IsNil)

			err = abortPendingPublication(writer, batch, published)

			c.Assert(err, qt.ErrorMatches, `roll back published migration files: cannot safely recover migration publication: .* content changed; preserved at .*`)
			_, err = os.Stat(batch.paths[0])
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
			contents, err := os.ReadFile(stagedPath(writer, batch, 0) + publicationRollbackSuffix)
			c.Assert(err, qt.IsNil)
			c.Assert(string(contents), qt.Equals, "foreign")
			_, err = os.Stat(stagedPath(writer, batch, 0))
			c.Assert(err == nil, qt.Equals, test.stagedSurvives)
			_, err = os.Stat(testJournalPath(writer))
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestAbortPendingPublication_RejectsInPlaceHardLinkMutation(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	batch, err := stageMigrationBatchAt(
		writer,
		"mutated",
		1,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	c.Assert(err, qt.IsNil)
	batch.mode = publicationModeHardLink
	_, _ = beginTestPublication(
		c,
		writer,
		batch,
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
	)
	published, err := publishMigrationBatch(writer, batch)
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.Equals, 1)
	c.Assert(os.WriteFile(batch.paths[0], []byte("foreign"), 0o600), qt.IsNil)

	err = abortPendingPublication(writer, batch, published)

	c.Assert(err, qt.ErrorMatches, `roll back published migration files: cannot safely recover migration publication: staging file content changed; preserved .*`)
	_, err = os.Stat(batch.paths[0])
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	contents, err := os.ReadFile(stagedPath(writer, batch, 0) + publicationRollbackSuffix)
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "foreign")
	stagedContents, err := os.ReadFile(stagedPath(writer, batch, 0))
	c.Assert(err, qt.IsNil)
	c.Assert(string(stagedContents), qt.Equals, "foreign")
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.IsNil)
}

func TestWriteDiffArtifacts_CommitUncertainRetainsRecoverableBatch(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	baseSnapshot, err := migrationsnapshot.CaptureStable(os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	writer := openTestWriter(c, dir)

	result, err := writeDiffArtifactsWithSumWriter(
		t.Context(),
		writer,
		"uncertain",
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
		baseSnapshot,
		nil,
		Layout{},
		func(w *WriterDir, sum *migratesum.SumFile) (string, error) {
			path, writeErr := publishDirSum(w, sum)
			c.Assert(writeErr, qt.IsNil)
			return path, &migratesum.CommitUncertainError{
				Err: errors.New("injected directory sync failure"),
			}
		},
	)

	c.Assert(err, qt.ErrorMatches, `write atlas\.sum; migration publication journal retained for recovery: injected directory sync failure`)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	sqlFiles, err := filepath.Glob(filepath.Join(dir, "*_uncertain.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(sqlFiles, qt.HasLen, 1)
	stagedFiles, err := filepath.Glob(filepath.Join(dir, stagedMigrationPattern))
	c.Assert(err, qt.IsNil)
	// How many staging entries survive publication is the publication mode's
	// answer, not this test's: a rename consumes the entry, a link or a copy
	// leaves it. The count is read from the journal rather than assumed,
	// because the platform chooses the mode -- Unix detects hard links, Windows
	// always moves -- and a fixed 1 here asserted the host.
	c.Assert(stagedFiles, qt.HasLen, retainedStagingEntries(c, writer))
	journalPath := testJournalPath(writer)
	_, err = os.Stat(journalPath)
	c.Assert(err, qt.IsNil)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)
	sqlFiles, err = filepath.Glob(filepath.Join(dir, "*_uncertain.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(sqlFiles, qt.HasLen, 1)
	stagedFiles, err = filepath.Glob(filepath.Join(dir, stagedMigrationPattern))
	c.Assert(err, qt.IsNil)
	c.Assert(stagedFiles, qt.HasLen, 0)
	_, err = os.Stat(journalPath)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	verifyResult, err := migratesum.VerifyWithFormat(
		os.DirFS(dir),
		migrationfile.DirFormatAtlas,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(verifyResult.OK(), qt.IsTrue)
}

func TestWriteDiffArtifacts_RejectsUnreplayedConcurrentMigration(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	baseSnapshot, err := migrationsnapshot.CaptureStable(os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	foreignPath := filepath.Join(dir, "99_foreign.sql")
	c.Assert(os.WriteFile(foreignPath, []byte("SELECT 99;"), 0o600), qt.IsNil)
	writer := openTestWriter(c, dir)

	result, err := WriteDiffArtifacts(
		t.Context(),
		writer,
		"planned",
		[]MigrationFileContent{{SQL: "SELECT 1;"}},
		baseSnapshot,
		nil,
		Layout{},
	)

	c.Assert(err, qt.ErrorMatches, `migration directory changed during migrate diff planning`)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	contents, err := os.ReadFile(foreignPath)
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "SELECT 99;")
	plannedFiles, err := filepath.Glob(filepath.Join(dir, "*_planned.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(plannedFiles, qt.HasLen, 0)
	_, err = os.Stat(testJournalPath(writer))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func beginTestPublication(
	c *qt.C,
	writer *WriterDir,
	batch migrationBatch,
	contents []MigrationFileContent,
) (publicationJournal, *migratesum.SumFile) {
	c.Helper()
	fsys, err := writer.FS()
	c.Assert(err, qt.IsNil)
	baseSnapshot, err := migrationsnapshot.CaptureStable(fsys)
	c.Assert(err, qt.IsNil)
	_, sum, err := preparePublicationSnapshot(baseSnapshot, batch, contents, atlasmigrateimport.FormatAtlas)
	c.Assert(err, qt.IsNil)
	journal, err := beginPublication(writer, batch, sum.Bytes())
	c.Assert(err, qt.IsNil)
	return journal, sum
}

func TestRecoverPendingPublication_RemovesOrphanTemps(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)
	stagedName, err := stageRootedFile(
		writer.dir,
		stagedMigrationPattern,
		[]byte("SELECT 1;"),
		publishedFileMode,
	)
	c.Assert(err, qt.IsNil)
	journalPath := testJournalPath(writer)
	journalTemp, err := os.CreateTemp(
		filepath.Dir(journalPath),
		filepath.Base(journalPath)+".*.tmp",
	)
	c.Assert(err, qt.IsNil)
	journalTempPath := journalTemp.Name()
	c.Assert(journalTemp.Close(), qt.IsNil)

	c.Assert(RecoverBoundPublication(writer), qt.IsNil)

	_, err = os.Stat(filepath.Join(dir, stagedName))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	_, err = os.Stat(journalTempPath)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestWriteMigrationFiles_EmptySQLIsRejected(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writer := openTestWriter(c, dir)

	batch, err := stageMigrationBatch(writer, "noop", []MigrationFileContent{{SQL: "   \n"}})

	c.Assert(err, qt.ErrorMatches, `migration SQL is empty`)
	c.Assert(batch.paths, qt.HasLen, 0)
}

// openTestWriter binds dir the way the writer does in production: one rooted
// handle for the migration directory and one for its parent.
func openTestWriter(c *qt.C, dir string) *WriterDir {
	c.Helper()
	writer, err := CreateMigrationWriterDir(nil, dir)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		c.Check(writer.Close(), qt.IsNil)
	})
	return writer
}

// testJournalPath spells the journal's pathname for assertions only. The writer
// itself never resolves it; it names the journal as a direct child of the
// opened parent handle.
func testJournalPath(writer *WriterDir) string {
	return filepath.Join(writer.parent.Path(), publicationJournalName(writer))
}

func stagedPath(writer *WriterDir, batch migrationBatch, index int) string {
	return filepath.Join(writer.path, batch.stagedNames[index])
}

func publishMigrationBatch(writer *WriterDir, batch migrationBatch) (int, error) {
	return publishMigrationBatchContext(context.Background(), writer, batch)
}

func rollBackUnjournaledBatch(
	writer *WriterDir,
	batch migrationBatch,
	published int,
) error {
	if err := removeRootedFiles(writer.dir, batch.names[:published]); err != nil {
		return fmt.Errorf("roll back published migration files: %w", err)
	}
	if err := removeRootedFiles(writer.dir, batch.stagedNames); err != nil {
		return fmt.Errorf("remove rolled back migration staging files: %w", err)
	}
	if err := writer.dir.Sync(); err != nil {
		return fmt.Errorf("sync rolled back migration directory: %w", err)
	}
	return nil
}

func TestCanonicalMigrationDirResolvesSymlinkAlias(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	realDir := filepath.Join(root, "real", "migrations")
	c.Assert(os.MkdirAll(realDir, 0o755), qt.IsNil)
	aliasDir := filepath.Join(root, "alias")
	c.Assert(os.Symlink(realDir, aliasDir), qt.IsNil)

	canonicalReal, err := canonicalMigrationDir(realDir)
	c.Assert(err, qt.IsNil)
	canonicalAlias, err := canonicalMigrationDir(aliasDir)
	c.Assert(err, qt.IsNil)

	c.Assert(canonicalAlias, qt.Equals, canonicalReal)
	c.Assert(migrationDirLockPath(canonicalAlias), qt.Equals, migrationDirLockPath(canonicalReal))
}

func TestTryAcquireDirLock_ReclaimsStaleFile(t *testing.T) {
	c := qt.New(t)
	lockPath := filepath.Join(c.TempDir(), ".migrations"+lockFileName)
	c.Assert(os.WriteFile(lockPath, []byte("stale"), 0o600), qt.IsNil)

	lock, err := tryAcquireDirLock(lockPath)
	c.Assert(err, qt.IsNil)
	c.Assert(lock.Release(), qt.IsNil)

	lock, err = tryAcquireDirLock(lockPath)
	c.Assert(err, qt.IsNil)
	c.Assert(lock.Release(), qt.IsNil)
}

// TestDirLockRelease_LeavesNoFile pins that a run removes the lock file it
// created beside the migration directory, and that the lock is still exclusive
// while it is held and free again once it is not.
func TestDirLockRelease_LeavesNoFile(t *testing.T) {
	c := qt.New(t)
	lockPath := filepath.Join(c.TempDir(), ".migrations"+lockFileName)

	held, err := tryAcquireDirLock(lockPath)
	c.Assert(err, qt.IsNil)
	_, err = tryAcquireDirLock(lockPath)
	c.Assert(err, qt.ErrorIs, errDirLocked)
	c.Assert(held.Release(), qt.IsNil)

	_, err = os.Stat(lockPath)
	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	again, err := tryAcquireDirLock(lockPath)
	c.Assert(err, qt.IsNil)
	c.Assert(again.Release(), qt.IsNil)
}

func TestStagedArtifactDigest_RejectsChangedBytes(t *testing.T) {
	c := qt.New(t)
	writer := openTestWriter(c, c.TempDir())
	want := []byte("SELECT 1;\n")
	name, err := stageRootedFile(writer.dir, stagedMigrationPattern, want, publishedFileMode)
	c.Assert(err, qt.IsNil)
	digest, err := stagedArtifactDigest(writer.dir, name, want)
	c.Assert(err, qt.IsNil)
	c.Assert(digest, qt.Equals, contentDigest(want))

	c.Assert(os.WriteFile(filepath.Join(writer.path, name), []byte("SELECT 2;\n"), 0o600), qt.IsNil)
	digest, err = stagedArtifactDigest(writer.dir, name, want)
	c.Assert(err, qt.ErrorMatches, "staged contents differ from the generated artifact")
	c.Assert(digest, qt.Equals, "")
}
