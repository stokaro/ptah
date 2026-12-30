package generator_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/migration/generator"
)

func TestPlanMigration_DoesNotWriteArtifacts(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)

	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))

	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.IsNotNil)
	c.Assert(matches, qt.HasLen, 0)
}

func TestPlanMigration_RecoversPendingPublicationBeforePlanning(t *testing.T) {
	c := qt.New(t)
	outputDir := c.TempDir()
	pendingPaths, err := generator.WritePendingPublicationForTest(outputDir)
	c.Assert(err, qt.IsNil)

	plan := newSQLiteMigrationPlanAt(c, outputDir)

	c.Assert(plan, qt.IsNotNil)
	for _, path := range pendingPaths {
		_, err = os.Stat(path)
		c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	}
	files, err := plan.WriteFilesContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	c.Assert(files.Files[0].Version < 9_999_999_999, qt.IsTrue)
}

func TestMigrationPlanWriteFiles_HappyPath(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)

	files, err := plan.WriteFiles()

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 2)
}

func TestMigrationPlanWriteFiles_FailurePath(t *testing.T) {
	c := qt.New(t)
	plan, _ := newSQLiteMigrationPlan(c)
	files, err := plan.WriteFiles()
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)

	files, err = plan.WriteFiles()

	c.Assert(err, qt.ErrorMatches, `migration plan has already been written`)
	c.Assert(files, qt.IsNil)
}

// TestMigrationPlanWriteFiles_FailedPublicationSpendsThePlan is the portable
// half of the handle-release measurement, and the reason the release is safe:
// once a publication attempt has returned, the plan no longer holds the
// migration directory, so a second attempt has nothing to publish through and
// says so instead of reaching for a released handle.
//
// Retrying is not what the caller wants anyway. Both the contents the plan
// verifies against and the version it chose describe the directory as it was
// before the attempt, so the honest retry is a fresh PlanMigration.
func TestMigrationPlanWriteFiles_FailedPublicationSpendsThePlan(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	concurrentMigration := filepath.Join(outputDir, "20000101000000_concurrent.up.sql")
	c.Assert(os.WriteFile(concurrentMigration, []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	files, err := plan.WriteFiles()
	c.Assert(err, qt.ErrorIs, generator.ErrMigrationDirectoryChanged)
	c.Assert(files, qt.IsNil)

	files, err = plan.WriteFiles()

	c.Assert(err, qt.ErrorMatches, `migration plan was released by a failed publication`)
	c.Assert(files, qt.IsNil)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.DeepEquals, []string{concurrentMigration})
}

func TestMigrationPlanWriteFiles_ReportsAClosedPlanAsClosed(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	plan.Close()

	files, err := plan.WriteFiles()

	c.Assert(err, qt.ErrorMatches, `migration plan was closed`)
	c.Assert(files, qt.IsNil)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 0)
}

func TestMigrationPlanClose_AfterPublicationKeepsTheWrittenFiles(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	files, err := plan.WriteFiles()
	c.Assert(err, qt.IsNil)
	c.Assert(files.Files, qt.HasLen, 1)

	plan.Close()

	// One migration is a pair of files on disk, up and down.
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 2)
}

func TestMigrationPlanWriteFiles_RejectsChangedDirectory(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	concurrentMigration := filepath.Join(outputDir, "20000101000000_concurrent.up.sql")
	c.Assert(os.WriteFile(concurrentMigration, []byte("SELECT 1;\n"), 0o600), qt.IsNil)

	files, err := plan.WriteFiles()

	c.Assert(err, qt.ErrorIs, generator.ErrMigrationDirectoryChanged)
	c.Assert(files, qt.IsNil)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.DeepEquals, []string{concurrentMigration})
}

func TestMigrationPlanWriteFiles_RejectsHistoryChangedBeforePlanning(t *testing.T) {
	c := qt.New(t)
	outputDir := c.TempDir()
	migrationPath := filepath.Join(outputDir, "0000000001_seed.up.sql")
	c.Assert(os.WriteFile(migrationPath, []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	authorized, err := migrationsnapshot.CaptureDirectory(outputDir)
	c.Assert(err, qt.IsNil)
	// This mutation lands before PlanMigration binds the directory, so the
	// ordinary plan-vs-publication contents check sees only the changed bytes.
	// The authorized snapshot is the additional boundary that must reject it.
	c.Assert(os.WriteFile(migrationPath, []byte("SELECT 2;\n"), 0o600), qt.IsNil)
	opts := newSQLiteMigrationOptions(c, outputDir)
	opts.PriorMigrationsFS = authorized
	plan, err := generator.PlanMigration(t.Context(), opts)
	c.Assert(err, qt.IsNil)

	files, err := plan.WriteFilesContext(t.Context())

	c.Assert(err, qt.ErrorIs, generator.ErrMigrationDirectoryChanged)
	c.Assert(files, qt.IsNil)
	contents, err := os.ReadFile(migrationPath)
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "SELECT 2;\n")
}

func TestMigrationPlanWriteFilesContext_RejectsConcurrentUse(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- migrationwrite.WithMigrationDirectoryLock(
			t.Context(),
			outputDir,
			0,
			func(context.Context) error {
				close(lockHeld)
				<-releaseLock
				return nil
			},
		)
	}()
	<-lockHeld

	type writeResult struct {
		files *generator.MigrationFiles
		err   error
	}
	writeDone := make(chan writeResult, 1)
	go func() {
		files, err := plan.WriteFilesContext(t.Context())
		writeDone <- writeResult{files: files, err: err}
	}()
	time.Sleep(50 * time.Millisecond)

	files, err := plan.WriteFilesContext(t.Context())

	c.Assert(err, qt.ErrorIs, generator.ErrMigrationPlanInUse)
	c.Assert(files, qt.IsNil)
	close(releaseLock)
	firstResult := <-writeDone
	c.Assert(firstResult.err, qt.IsNil)
	c.Assert(firstResult.files, qt.IsNotNil)
	c.Assert(<-lockDone, qt.IsNil)
}

func TestMigrationPlanWriteFilesContext_RejectsCanceledContext(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	files, err := plan.WriteFilesContext(ctx)

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(files, qt.IsNil)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 0)
}

func TestMigrationPlanWriteFilesContext_CancelsWhileWaitingForLock(t *testing.T) {
	c := qt.New(t)
	plan, outputDir := newSQLiteMigrationPlan(c)
	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- migrationwrite.WithMigrationDirectoryLock(
			t.Context(),
			outputDir,
			0,
			func(context.Context) error {
				close(lockHeld)
				<-releaseLock
				return nil
			},
		)
	}()
	<-lockHeld

	ctx, cancel := context.WithCancel(t.Context())
	type writeResult struct {
		files *generator.MigrationFiles
		err   error
	}
	writeDone := make(chan writeResult, 1)
	go func() {
		files, err := plan.WriteFilesContext(ctx)
		writeDone <- writeResult{files: files, err: err}
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	result := <-writeDone
	close(releaseLock)

	c.Assert(result.err, qt.ErrorIs, context.Canceled)
	c.Assert(result.files, qt.IsNil)
	c.Assert(<-lockDone, qt.IsNil)
	matches, err := filepath.Glob(filepath.Join(outputDir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 0)
}

func TestGenerateMigration_CancelsWhileWaitingForRecoveryLock(t *testing.T) {
	c := qt.New(t)
	outputDir := c.TempDir()
	opts := newSQLiteMigrationOptions(c, outputDir)
	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- migrationwrite.WithMigrationDirectoryLock(
			t.Context(),
			outputDir,
			0,
			func(context.Context) error {
				close(lockHeld)
				<-releaseLock
				return nil
			},
		)
	}()
	<-lockHeld
	ctx, cancel := context.WithCancel(t.Context())
	type generateResult struct {
		files *generator.MigrationFiles
		err   error
	}
	generateDone := make(chan generateResult, 1)
	go func() {
		files, err := generator.GenerateMigration(ctx, opts)
		generateDone <- generateResult{files: files, err: err}
	}()
	time.Sleep(50 * time.Millisecond)

	cancel()
	result := <-generateDone
	close(releaseLock)

	c.Assert(result.err, qt.ErrorIs, context.Canceled)
	c.Assert(result.files, qt.IsNil)
	c.Assert(<-lockDone, qt.IsNil)
}

func newSQLiteMigrationPlan(c *qt.C) (*generator.MigrationPlan, string) {
	c.Helper()
	outputDir := c.TempDir()
	return newSQLiteMigrationPlanAt(c, outputDir), outputDir
}

func newSQLiteMigrationPlanAt(c *qt.C, outputDir string) *generator.MigrationPlan {
	c.Helper()
	opts := newSQLiteMigrationOptions(c, outputDir)
	plan, err := generator.PlanMigration(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	// A plan holds outputDir open until it is published or closed, and the
	// tests that never publish would otherwise leave it held until the garbage
	// collector got there. TempDir removes outputDir during cleanup, which on
	// Windows fails while a handle is open, so the release has to happen here
	// rather than be left to the runtime. Closing a published plan is a no-op,
	// so this is correct for the publishing tests too.
	c.Cleanup(plan.Close)
	return plan
}

func newSQLiteMigrationOptions(
	c *qt.C,
	outputDir string,
) generator.GenerateMigrationOptions {
	c.Helper()
	devURL := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "dev.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), devURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		c.Check(conn.Close(), qt.IsNil)
	})
	return generator.GenerateMigrationOptions{Runtime: must.Must(builtin.New()), Generated: &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users"},
		},
		Fields: []schemamodel.Field{
			{
				StructName: "User",
				FieldName:  "ID",
				Name:       "id",
				Type:       "INTEGER",
				Primary:    true,
			},
		},
	},
		DBConn:        conn,
		MigrationName: "create_users",
		OutputDir:     outputDir,
	}
}
