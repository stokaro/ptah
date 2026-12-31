package atlasmigrate

// White-box testing required: filesystem publication races and post-replay
// fault injection cannot be staged deterministically through the exported
// GenerateDiff API.

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devclean"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/schemascope"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/schemadiff"
)

const undecidedSequenceDiagnostic = "warning: sequence \"order_seq\" is declared by --to but no change was planned for it:" +
	" the replayed migration directory records `ptah:not-described sequence`," +
	" so this comparison cannot tell it apart from one that already exists," +
	" and the creation Ptah renders for it cannot safely converge from an unknown current state\n"

// TestCompareReplayedState_CarriesTheDropPolicyIntoTheVirtualTableGuard is
// `migrate diff`'s half of the plumbing internal/atlasschema and
// migration/generator pin.
//
// A migration directory can create an FTS5 index that a --to SQLite SQL
// document leaves out, so the replayed state holds a virtual table the desired
// side never names. That document describes virtual tables, so its silence
// asks for the drop -- the shape the SQLite virtual-table guard refuses
// because it plans DROP TABLE. That refusal happens inside the comparison, while
// schemacompare.ApplyDiffPolicy deletes the drop afterwards, so a project
// carrying `diff { skip { drop_table = true } }` was refused for a statement it
// had configured away.
//
// The zero-policy row is the control: without it this would pass just as well
// against a guard that had been switched off.
func TestCompareReplayedState_CarriesTheDropPolicyIntoTheVirtualTableGuard(t *testing.T) {
	tests := []struct {
		name         string
		policy       atlasschema.DiffPolicy
		exclude      []string
		wantErr      bool
		wantContains string
	}{
		{
			name:         "a plan that would drop the virtual table is refused",
			policy:       atlasschema.DiffPolicy{},
			wantErr:      true,
			wantContains: `virtual table "docs" (module fts5)`,
		},
		{
			name:    "an excluded table is outside the comparison",
			exclude: []string{"docs"},
		},
		{
			name:    "a plan whose table drops the policy removes is not refused",
			policy:  atlasschema.DiffPolicy{SkipChangeKinds: []planext.ChangeKind{planext.DropTable}},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			conn := connectDiffComparisonSQLite(c)
			replayed := &catalog.Database{
				Tables: []catalog.Table{
					{Name: "docs", Type: "TABLE", Facets: must.Must(schemaext.NewFacets(&sqlitetable.ObservedVirtual{Virtual: sqlitetable.Virtual{Module: "fts5", Arguments: "title, body"}}))},
				},
			}
			runtime := diffRuntime{
				readDevSchema: func(
					context.Context,
					*dbschema.DatabaseConnection,
					[]string,
					string,
				) (*catalog.Database, error) {
					return replayed, nil
				},
			}

			_, err := compareReplayedState(
				c.Context(), conn, runtime, nil, atlasfilter.Naming{DefaultSchema: conn.Info().Schema},
				&schemamodel.Database{FeatureCoverage: must.Must(sqlitetable.VirtualCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))},
				devclean.Baseline{}, comparisonSelection{exclusion: must.Must(atlasfilter.NewExclusion(selectedRuntime(c), tt.exclude)), info: conn.Info()},
				nil, nil, tt.policy, selectedRuntime(c),
			)

			c.Assert(err != nil, qt.Equals, tt.wantErr)
			c.Assert(errorTextOf(err), qt.Contains, tt.wantContains)
		})
	}
}

// errorTextOf renders an error for a Contains assertion that also has to accept
// the nil case, where the expected fragment is empty.
func errorTextOf(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestCompareReplayedState_SchemaScopeKeepsDatabaseWideExtensionSynced(t *testing.T) {
	c := qt.New(t)
	conn := connectDiffComparisonSQLite(c)
	schemas := []string{"app"}
	current := &catalog.Database{
		FeatureObjects:  must.Must(schemaext.NewObjects(must.Must(pgextension.ObservedObject(pgextension.Ref("pgcrypto"), pgextension.ObservedExtension{Schema: "public"})), must.Must(pgextension.ObservedObject(pgextension.Ref("citext"), pgextension.ObservedExtension{Schema: "extensions"})), must.Must(pgextension.ObservedObject(pgextension.Ref("unrelated"), pgextension.ObservedExtension{Schema: "other"})))),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Observed)),
	}
	desired, scopeErr := schemascope.FilterGeneratedWithDefaultSchema(c.Context(), selectedRuntime(c).Selections(), &schemamodel.Database{
		FeatureObjects:  must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("pgcrypto"), pgextension.DesiredExtension{Schema: "public"})), must.Must(pgextension.DesiredObject(pgextension.Ref("citext"), pgextension.DesiredExtension{Schema: "extensions"})), must.Must(pgextension.DesiredObject(pgextension.Ref("unrelated"), pgextension.DesiredExtension{Schema: "other"})))),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired)),
	}, schemas, "public")
	c.Assert(scopeErr, qt.IsNil)
	runtime := diffRuntime{
		readDevSchema: func(
			context.Context,
			*dbschema.DatabaseConnection,
			[]string,
			string,
		) (*catalog.Database, error) {
			return current, nil
		},
	}

	compared, err := compareReplayedState(
		c.Context(), conn, runtime, schemas, atlasfilter.Naming{DefaultSchema: "public"}, desired, devclean.Baseline{}, comparisonSelection{info: conn.Info()}, nil, nil,
		atlasschema.DiffPolicy{}, selectedRuntime(c),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(compared.current.FeatureObjects.Refs(), qt.DeepEquals, current.FeatureObjects.Refs())
	c.Assert(compared.diff.HasChanges(), qt.IsFalse)
}

func TestCompareReplayedState_ReportsUndecidedAddition(t *testing.T) {
	c := qt.New(t)
	conn := connectDiffComparisonSQLite(c)
	current := &catalog.Database{
		NotDescribed: coverage.Set{}.WithKind(coverage.Sequence),
	}
	runtime := diffRuntime{
		readDevSchema: func(
			context.Context,
			*dbschema.DatabaseConnection,
			[]string,
			string,
		) (*catalog.Database, error) {
			return current, nil
		},
	}
	diagnostics := &bytes.Buffer{}

	compared, err := compareReplayedState(
		c.Context(), conn, runtime, nil, atlasfilter.Naming{DefaultSchema: conn.Info().Schema},
		&schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "order_seq"}}},
		devclean.Baseline{}, comparisonSelection{info: conn.Info()}, diagnostics, nil, atlasschema.DiffPolicy{}, selectedRuntime(c),
	)

	c.Assert(err, qt.ErrorIs, schemadiff.ErrIncompleteComparison)
	c.Assert(compared.diff, qt.IsNil)
	c.Assert(diagnostics.String(), qt.Equals, undecidedSequenceDiagnostic)
}

func connectDiffComparisonSQLite(c *qt.C) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(
		c.Context(),
		atlasurl.SQLiteURLFromPath(c.TempDir()+"/currentCatalog.db"),
	)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

func TestGenerateDiff_RoutesUndecidedAdditionDiagnostics(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	desiredPath := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(
		desiredPath,
		[]byte("sequence \"order_seq\" {}\n"),
		0o600,
	), qt.IsNil)
	desired, err := atlassource.ClassifySet(
		"--to",
		[]string{"file://" + desiredPath},
		atlassource.ProjectEnv{}, nil,
	)
	c.Assert(err, qt.IsNil)
	conn := connectDiffComparisonSQLite(c)
	diagnostics := &bytes.Buffer{}

	result, err := generateDiff(c.Context(), conn, DiffOptions{
		Runtime:     selectedRuntime(c),
		Dir:         migrationsDir,
		Desired:     desired,
		Name:        "undecided_sequence",
		Diagnostics: diagnostics,
	}, diffRuntime{
		readDevSchema: func(
			context.Context,
			*dbschema.DatabaseConnection,
			[]string,
			string,
		) (*catalog.Database, error) {
			return &catalog.Database{
				NotDescribed: coverage.Set{}.WithKind(coverage.Sequence),
			}, nil
		},
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})
	artifacts, readErr := os.ReadDir(migrationsDir)

	c.Assert(err, qt.ErrorIs, schemadiff.ErrIncompleteComparison)
	c.Assert(result.Synced, qt.IsFalse)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	c.Assert(result.SumPath, qt.Equals, "")
	c.Assert(diagnostics.String(), qt.Equals, undecidedSequenceDiagnostic)
	c.Assert(readErr, qt.IsNil)
	c.Assert(artifacts, qt.HasLen, 0)
}

func TestGenerateDiff_PostReplayReadFailureCleansAndReleasesLock(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	readErr := errors.New("injected schema read failure")

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema: func(
			context.Context,
			*dbschema.DatabaseConnection,
			[]string,
			string,
		) (*catalog.Database, error) {
			return nil, readErr
		},
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.ErrorIs, readErr)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryReleased(c, opts.Dir)
}

// A dry run publishes nothing, so no later check sees a directory that another
// run wrote to while this one planned.
func TestGenerateDiff_DryRunRefusesADirectoryThatChanges(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	opts.DryRun = true

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema: func(
			ctx context.Context,
			conn *dbschema.DatabaseConnection,
			readNames []string,
			defaultSchema string,
		) (*catalog.Database, error) {
			written := os.WriteFile(filepath.Join(opts.Dir, "2_other.sql"), []byte("CREATE TABLE other (id INTEGER);\n"), 0o600)
			schema, err := readReplayedSchema(ctx, conn, readNames, defaultSchema)
			return schema, errors.Join(written, err)
		},
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.ErrorMatches, "migration directory changed during migrate diff planning")
	c.Assert(result.SQL, qt.Equals, "")
}

func TestGenerateDiff_FinalCleanupFailureIsNotRetried(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	cleanupErr := errors.New("injected final cleanup failure")
	cleanupCalls := 0

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema: readReplayedSchema,
		withReplayedSnapshot: func(
			ctx context.Context,
			conn *dbschema.DatabaseConnection,
			snapshot fs.FS,
			format migrationfile.DirFormat,
			consume migrationreplay.Consumer,
			options ...migrationreplay.SnapshotOption,
		) error {
			cleanupCalls++
			return errors.Join(
				migrationreplay.WithReplayedSnapshotLocked(ctx, conn, snapshot, format, consume, options...),
				cleanupErr,
			)
		},
	})

	c.Assert(err, qt.ErrorIs, cleanupErr)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	c.Assert(cleanupCalls, qt.Equals, 1)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryReleased(c, opts.Dir)
}

func TestGenerateDiff_JoinsPostReplayFailureAndCleanupFailure(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	readErr := errors.New("injected schema read failure")
	cleanupErr := errors.New("injected cleanup failure")
	cleanupCalls := 0

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema: func(
			context.Context,
			*dbschema.DatabaseConnection,
			[]string,
			string,
		) (*catalog.Database, error) {
			return nil, readErr
		},
		withReplayedSnapshot: func(
			ctx context.Context,
			conn *dbschema.DatabaseConnection,
			snapshot fs.FS,
			format migrationfile.DirFormat,
			consume migrationreplay.Consumer,
			options ...migrationreplay.SnapshotOption,
		) error {
			cleanupCalls++
			return errors.Join(
				migrationreplay.WithReplayedSnapshotLocked(ctx, conn, snapshot, format, consume, options...),
				cleanupErr,
			)
		},
	})

	c.Assert(err, qt.ErrorIs, readErr)
	c.Assert(err, qt.ErrorIs, cleanupErr)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	c.Assert(cleanupCalls, qt.Equals, 1)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryReleased(c, opts.Dir)
}

func TestGenerateDiff_CancellationDuringCleanupPreventsArtifacts(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	ctx, cancel := context.WithCancel(t.Context())
	cleanupCalls := 0

	result, err := generateDiff(ctx, conn, opts, diffRuntime{
		readDevSchema: readReplayedSchema,
		withReplayedSnapshot: func(
			replayCtx context.Context,
			replayConn *dbschema.DatabaseConnection,
			snapshot fs.FS,
			format migrationfile.DirFormat,
			consume migrationreplay.Consumer,
			options ...migrationreplay.SnapshotOption,
		) error {
			cleanupCalls++
			return migrationreplay.WithReplayedSnapshotLocked(
				replayCtx,
				replayConn,
				snapshot,
				format,
				func(conn *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
					consumeErr := consume(conn, baseline)
					cancel()
					return errors.Join(consumeErr, replayCtx.Err())
				},
				options...,
			)
		},
	})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	c.Assert(cleanupCalls, qt.Equals, 1)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryReleased(c, opts.Dir)
}

func TestGenerateDiff_PreparePublicationFailurePreservesExistingArtifacts(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	previousSum, err := os.ReadFile(
		filepath.Join(opts.Dir, migratesum.AtlasFileName),
	)
	c.Assert(err, qt.IsNil)
	prepareErr := errors.New("injected preparation failure")
	opts.PreparePublication = func(stagedPaths []string) error {
		writeErr := os.WriteFile(
			stagedPaths[0],
			[]byte("SELECT 99;\n"),
			0o600,
		)
		return errors.Join(writeErr, prepareErr)
	}

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema:        readReplayedSchema,
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.ErrorIs, prepareErr)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	sqlFiles, err := filepath.Glob(filepath.Join(opts.Dir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(sqlFiles, qt.HasLen, 1)
	restoredSum, err := os.ReadFile(
		filepath.Join(opts.Dir, migratesum.AtlasFileName),
	)
	c.Assert(err, qt.IsNil)
	c.Assert(restoredSum, qt.DeepEquals, previousSum)
	verification, err := migratesum.VerifyWithFormat(
		os.DirFS(opts.Dir),
		migrationfile.DirFormatAtlas,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(verification.OK(), qt.IsTrue)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryLockReleased(c, opts.Dir)
}

func TestGenerateDiff_PreparedContentsArePublishedWithMatchingChecksum(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	opts.PreparePublication = func(stagedPaths []string) error {
		return os.WriteFile(
			stagedPaths[0],
			[]byte("SELECT 99;\n"),
			0o600,
		)
	}

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema:        readReplayedSchema,
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.MigrationPaths, qt.HasLen, 1)
	sqlFiles, err := filepath.Glob(filepath.Join(opts.Dir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(sqlFiles, qt.HasLen, 2)
	contents, err := os.ReadFile(result.MigrationPaths[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "SELECT 99;\n")
	verification, err := migratesum.VerifyWithFormat(
		os.DirFS(opts.Dir),
		migrationfile.DirFormatAtlas,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(verification.OK(), qt.IsTrue)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryLockReleased(c, opts.Dir)
}

func TestGenerateDiff_PreparePublicationRunsUnderDirectoryLock(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	var competingLock *migrationwrite.DirectoryLock
	var competingErr error
	opts.LockTimeout = time.Millisecond
	opts.PreparePublication = func([]string) error {
		competingLock, competingErr = migrationwrite.AcquireDirLock(
			t.Context(),
			opts.Dir,
			opts.LockTimeout,
		)
		return competingErr
	}

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema:        readReplayedSchema,
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.ErrorMatches, `.*migration directory lock timeout after 1ms: .*`)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	c.Assert(competingLock, qt.IsNil)
	c.Assert(competingErr, qt.IsNotNil)
	assertSQLiteCleanupObjectCount(c, conn, 0)
	assertDiffDirectoryReleased(c, opts.Dir)
}

func TestGenerateDiff_SerializesSQLiteDevDatabaseAcrossDirectories(t *testing.T) {
	c := qt.New(t)
	conn, opts := prepareGenerateDiffFaultTest(c)
	opts.Dir = filepath.Join(c.TempDir(), "other-migrations")
	opts.LockTimeout = time.Millisecond
	devLock, err := acquireDevDatabaseLock(t.Context(), conn, 0)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		c.Check(devLock.release(), qt.IsNil)
	})

	result, err := generateDiff(t.Context(), conn, opts, diffRuntime{
		readDevSchema:        readReplayedSchema,
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})

	c.Assert(err, qt.ErrorMatches, `acquire migrate diff dev database lock: acquire sqlite dev database realm lock: lock timeout after 1ms`)
	c.Assert(result.MigrationPaths, qt.HasLen, 0)
	_, err = os.Stat(opts.Dir)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func prepareGenerateDiffFaultTest(c *qt.C) (*dbschema.DatabaseConnection, DiffOptions) {
	c.Helper()
	dir := c.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte(`
CREATE TABLE replayed_users (id INTEGER PRIMARY KEY);
CREATE VIEW replayed_user_ids AS SELECT id FROM replayed_users;
`),
		0o600,
	), qt.IsNil)
	_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(
		schemaPath,
		[]byte("CREATE TABLE desired_users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	desired, err := atlassource.ClassifySet(
		"--to",
		[]string{"file://" + schemaPath},
		atlassource.ProjectEnv{}, nil,
	)
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(
		c.Context(),
		atlasurl.SQLiteURLFromPath(filepath.Join(dir, "dev.db")),
	)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		dbschema.CloseAndWarn(conn)
	})
	return conn, DiffOptions{
		Runtime: selectedRuntime(c),
		Dir:     migrationsDir,
		Desired: desired,
		Name:    "fault_injection",
	}
}

func assertSQLiteCleanupObjectCount(
	c *qt.C,
	conn *dbschema.DatabaseConnection,
	want int,
) {
	c.Helper()
	var count int
	err := conn.QueryRowContext(c.Context(), `
		SELECT COUNT(*)
		FROM pragma_table_list
		WHERE schema = ?
		  AND type IN ('table', 'view', 'virtual')
		  AND name NOT LIKE 'sqlite_%'
		  AND name <> 'schema_migrations'
	`, "main").Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, want)
}

func assertDiffDirectoryReleased(c *qt.C, dir string) {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 2)
	assertDiffDirectoryLockReleased(c, dir)
}

func assertDiffDirectoryLockReleased(c *qt.C, dir string) {
	c.Helper()
	lock, err := migrationwrite.AcquireDirLock(c.Context(), dir, time.Second)
	c.Assert(err, qt.IsNil)
	c.Assert(lock.Release(), qt.IsNil)
}

// TestDiffOptionsVerifyDirRoutesThroughTheCallersPredicate pins the seam
// stokaro/ptah#1086 added.
//
// `migrate diff` re-checks the directory's integrity file once the migration
// directory lock is held. A private verifier there would have rules of its
// own: accepting a directory carrying no atlas.sum at all, and reporting a
// stale one in wording no other verb uses. The compatibility surface supplies
// the same predicate its preflight refused with, so a
// directory edited between the two is refused with the community binary's bytes
// instead of a second verifier's.
//
// Reverting the routing -- calling migrationwrite.VerifyDirSum unconditionally -- prints
// `got nil error but want non-nil` on the "caller's predicate refuses" row,
// because the default accepts exactly what the caller rejects. The nil rows are
// the control: they must keep answering nil, so the seam cannot be "always
// refuse".
func TestDiffOptionsVerifyDirRoutesThroughTheCallersPredicate(t *testing.T) {
	errCallerRefused := errors.New("caller refused")

	tests := []struct {
		name string
		// opts carries the hook under test.
		opts DiffOptions
		// wantErr is what the returned error must be in the chain, nil for the
		// rows the seam has to keep accepting.
		wantErr error
	}{
		{
			name: "nil hook keeps the permissive default",
			opts: DiffOptions{},
		},
		{
			name:    "caller's predicate refuses",
			opts:    DiffOptions{VerifyDir: func(fs.FS) error { return errCallerRefused }},
			wantErr: errCallerRefused,
		},
		{
			name: "caller's predicate accepts",
			opts: DiffOptions{VerifyDir: func(fs.FS) error { return nil }},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			// A directory holding one migration and no atlas.sum: the state the
			// default accepts and the compatibility gate refuses.
			dir := c.TempDir()
			c.Assert(os.WriteFile(
				filepath.Join(dir, "1_init.sql"),
				[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
				0o600,
			), qt.IsNil)
			snapshot, captureErr := migrationsnapshot.CaptureStable(os.DirFS(dir))
			c.Assert(captureErr, qt.IsNil)

			c.Assert(tt.opts.verifyDir(snapshot), qt.ErrorIs, tt.wantErr)
		})
	}
}

func TestCaptureVerifiedMigrationDirSeparatesPublicationAndReplaySources(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	rawMigration := []byte("CREATE TABLE {{ .table }} (id INTEGER PRIMARY KEY);\n")
	renderedMigration := []byte("CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "1_init.sql"), rawMigration, 0o600), qt.IsNil)
	rendered := fstest.MapFS{
		"1_init.sql": &fstest.MapFile{Data: renderedMigration, Mode: 0o444},
		"atlas.sum":  &fstest.MapFile{Data: []byte("rendered sum\n"), Mode: 0o444},
	}
	verified := false
	writer, err := migrationwrite.CreateMigrationWriterDir(nil, dir)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(writer.Close(), qt.IsNil) }()
	defer func() {
		c.Assert(writer.Close(), qt.IsNil)
	}()

	snapshots, err := captureVerifiedMigrationDir(writer, DiffOptions{
		Runtime:      selectedRuntime(c),
		ReplaySource: rendered,
		VerifyDir: func(fsys fs.FS) error {
			verified = true
			contents, readErr := fs.ReadFile(fsys, "1_init.sql")
			c.Assert(readErr, qt.IsNil)
			c.Assert(contents, qt.DeepEquals, renderedMigration)
			return nil
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(verified, qt.IsTrue)
	publicationContents, err := fs.ReadFile(snapshots.publication, "1_init.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(publicationContents, qt.DeepEquals, rawMigration)
	replayContents, err := fs.ReadFile(snapshots.replay, "1_init.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(replayContents, qt.DeepEquals, renderedMigration)
	_, err = fs.Stat(snapshots.publication, "atlas.sum")
	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	_, err = fs.Stat(snapshots.replay, "atlas.sum")
	c.Assert(err, qt.IsNil)
}
