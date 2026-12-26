package atlasmigrate_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

func TestPrepareApplyExecute_HappyPathAppliesSelectedAmount(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_one.sql", "CREATE TABLE apply_amount_one (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "2_two.sql", "CREATE TABLE apply_amount_two (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "3_three.sql", "CREATE TABLE apply_amount_three (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "apply.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
		Amount:    2,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{1, 2})

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsTrue)
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{1, 2})
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(2))
	c.Assert(sqliteTableExists(c, conn, "apply_amount_one"), qt.IsTrue)
	c.Assert(sqliteTableExists(c, conn, "apply_amount_two"), qt.IsTrue)
	c.Assert(sqliteTableExists(c, conn, "apply_amount_three"), qt.IsFalse)
}

func TestPrepareApplyExecute_AppliesConvertedExternalFormatFS(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_widgets.sql",
		"-- +goose Up\nCREATE TABLE goose_up (id INTEGER PRIMARY KEY);\n-- +goose Down\nCREATE TABLE goose_down (id INTEGER PRIMARY KEY);\n")
	migrationFS, err := resolveApplySource(
		os.DirFS(migrationsDir),
		migrationsDir,
		"goose",
		nil,
	)
	c.Assert(err, qt.IsNil)
	conn := connectSQLite(c, filepath.Join(dir, "goose.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        migrationFS,
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{1})

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsTrue)
	// Only the converted up section ran; the down section was dropped during
	// conversion, so its table was never created.
	c.Assert(sqliteTableExists(c, conn, "goose_up"), qt.IsTrue)
	c.Assert(sqliteTableExists(c, conn, "goose_down"), qt.IsFalse)
}

func TestPrepareApplyExecute_BaselineRecordsAtlasRevisions(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_one.sql", "CREATE TABLE baseline_one (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "2_two.sql", "CREATE TABLE baseline_two (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "3_three.sql", "CREATE TABLE baseline_three (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "baseline.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:             migrationsDir,
		FS:              os.DirFS(migrationsDir),
		ExecOrder:       migrator.ExecOrderLinear,
		TxMode:          migrator.MigrationTxModeFile,
		BaselineVersion: 2,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.CurrentVersion, qt.Equals, int64(2))
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{3})

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsTrue)
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(3))
	c.Assert(sqliteTableExists(c, conn, "baseline_one"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "baseline_two"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "baseline_three"), qt.IsTrue)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"2", "3"})
}

func TestPrepareApplyExecute_SQLiteMainRevisionsSchema(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_one.sql", "CREATE TABLE main_revisions_schema_one (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "main-revisions-schema.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:             migrationsDir,
		FS:              os.DirFS(migrationsDir),
		ExecOrder:       migrator.ExecOrderLinear,
		TxMode:          migrator.MigrationTxModeFile,
		RevisionsSchema: "main",
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{1})
	c.Assert(plan.RevisionsTableIdentifier, qt.Equals, `"main"."atlas_schema_revisions"`)

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsTrue)
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(1))
	c.Assert(sqliteTableExists(c, conn, "main_revisions_schema_one"), qt.IsTrue)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"1"})
}

func TestPrepareApplyExecute_DryRunBaselinePlansRemaining(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_one.sql", "CREATE TABLE dry_baseline_one (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "2_two.sql", "CREATE TABLE dry_baseline_two (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "3_three.sql", "CREATE TABLE dry_baseline_three (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dry-baseline.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:             migrationsDir,
		FS:              os.DirFS(migrationsDir),
		DryRun:          true,
		ExecOrder:       migrator.ExecOrderLinear,
		TxMode:          migrator.MigrationTxModeFile,
		BaselineVersion: 2,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.CurrentVersion, qt.Equals, int64(2))
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{3})

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.CurrentVersion, qt.Equals, int64(2))
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{3})
	c.Assert(sqliteTableExists(c, conn, "dry_baseline_one"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "dry_baseline_two"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "dry_baseline_three"), qt.IsFalse)
}

func TestPrepareApplyExecute_DryRunBaselineKeepsExactRevisionIdentity(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "10_half.sql", "CREATE TABLE dry_exact_half (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "20_two.sql", "CREATE TABLE dry_exact_two (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dry-exact-baseline.db"))
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasmigrate.PrepareApply(c.Context(), conn, atlasmigrate.ApplyOptions{
		Dir:              migrationsDir,
		FS:               os.DirFS(migrationsDir),
		DryRun:           true,
		ExecOrder:        migrator.ExecOrderLinear,
		TxMode:           migrator.MigrationTxModeFile,
		BaselineVersion:  10,
		RevisionVersions: map[int64]string{10: "1.5", 20: "2"},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.CurrentVersion, qt.Equals, int64(10))
	c.Assert(plan.CurrentKey, qt.Equals, "1.5")
	c.Assert(plan.CurrentKeySet, qt.IsTrue)
	c.Assert(plan.SelectedVersions, qt.DeepEquals, []int64{20})
	c.Assert(plan.SelectedKeys, qt.DeepEquals, []string{"2"})

	result, err := plan.Execute(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(result.CurrentKey, qt.Equals, "1.5")
	c.Assert(result.CurrentKeySet, qt.IsTrue)
	c.Assert(result.SelectedKeys, qt.DeepEquals, []string{"2"})
}

func TestPrepareApplyExecute_DryRunUsesStoredRevisionState(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_one.sql", "CREATE TABLE dry_state_one (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "2_two.sql", "CREATE TABLE dry_state_two (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "3_three.sql", "CREATE TABLE dry_state_three (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dry-state.db"))
	defer dbschema.CloseAndWarn(conn)

	applyPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
		Amount:    2,
	})
	c.Assert(err, qt.IsNil)
	_, err = applyPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)

	dryRunPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		DryRun:    true,
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(dryRunPlan.CurrentVersion, qt.Equals, int64(2))
	c.Assert(dryRunPlan.Status.AppliedMigrations, qt.DeepEquals, []int64{1, 2})
	c.Assert(dryRunPlan.Status.PendingMigrations, qt.DeepEquals, []int64{3})
	c.Assert(dryRunPlan.SelectedVersions, qt.DeepEquals, []int64{3})

	result, err := dryRunPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"1", "2"})
	c.Assert(sqliteTableExists(c, conn, "dry_state_three"), qt.IsFalse)
}

func TestPrepareApplyExecute_DryRunRejectsDirtyRevision(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_users.sql", "CREATE TABLE dry_dirty_users (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dry-dirty.db"))
	defer dbschema.CloseAndWarn(conn)

	applyPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	_, err = applyPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, `UPDATE atlas_schema_revisions
SET applied = 0, total = 1, error = 'broken'
WHERE version = '1'`)
	c.Assert(err, qt.IsNil)

	dryRunPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		DryRun:    true,
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)

	result, err := dryRunPlan.Execute(ctx)
	c.Assert(err, qt.ErrorMatches, `error applying migrations: migration 1 is dirty:.*`)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.ApplyError, qt.IsNotNil)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"1"})
	c.Assert(sqliteTableExists(c, conn, "dry_dirty_users"), qt.IsTrue)
}

func TestPrepareApplyExecute_DirtyPreflightIsNotReportedAsApplyAttempt(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_users.sql", "CREATE TABLE dirty_apply_users (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dirty-apply.db"))
	defer dbschema.CloseAndWarn(conn)

	applyPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	_, err = applyPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, `UPDATE atlas_schema_revisions
SET applied = 0, total = 1, error = 'broken'
WHERE version = '1'`)
	c.Assert(err, qt.IsNil)

	retryPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)

	result, err := retryPlan.Execute(ctx)
	c.Assert(err, qt.ErrorMatches, `error applying migrations: migration 1 is dirty:.*`)
	c.Assert(result.Applied, qt.IsFalse)
	var dirty *migrator.DirtyMigrationError
	c.Assert(result.ApplyError, qt.ErrorAs, &dirty)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"1"})
	c.Assert(sqliteTableExists(c, conn, "dirty_apply_users"), qt.IsTrue)
}

func TestPrepareApplyExecute_DryRunRejectsChecksumMismatch(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_users.sql", "CREATE TABLE dry_checksum_users (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "dry-checksum.db"))
	defer dbschema.CloseAndWarn(conn)

	applyPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	_, err = applyPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, `UPDATE atlas_schema_revisions SET hash = 'deadbeef' WHERE version = '1'`)
	c.Assert(err, qt.IsNil)

	dryRunPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		DryRun:    true,
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)

	result, err := dryRunPlan.Execute(ctx)
	c.Assert(err, qt.ErrorMatches, `(?s)error applying migrations: migration 1 checksum mismatch:.*`)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.ApplyError, qt.IsNotNil)
	c.Assert(sqliteAtlasRevisionVersions(c, conn), qt.DeepEquals, []string{"1"})
	c.Assert(sqliteTableExists(c, conn, "dry_checksum_users"), qt.IsTrue)
}

func TestPrepareApplyExecute_NoopReturnsResult(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_noop.sql", "CREATE TABLE apply_noop (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "noop.db"))
	defer dbschema.CloseAndWarn(conn)
	firstPlan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	_, err = firstPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)

	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.Noop(), qt.IsTrue)

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.CurrentVersion, qt.Equals, int64(1))
	c.Assert(result.SelectedVersions, qt.HasLen, 0)
}

func TestPrepareApplyExecute_StalePlanUsesLockedState(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_stale.sql", "CREATE TABLE apply_stale (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "stale.db"))
	defer dbschema.CloseAndWarn(conn)
	opts := atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	}

	stalePlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	freshPlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	_, err = freshPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)

	result, err := stalePlan.ExecuteWithPreflight(
		ctx,
		func(context.Context, migrator.MigrationPlan) error {
			c.Fatal("preflight must not run for a fresh no-op plan")
			return nil
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.SelectedVersions, qt.HasLen, 0)
	c.Assert(result.CurrentVersion, qt.Equals, int64(1))
	c.Assert(result.FinalStatus, qt.IsNotNil)
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(1))
}

func TestPrepareApplyExecute_StaleDryRunUsesLockedState(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_stale.sql", "CREATE TABLE apply_stale_dry (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "stale-dry.db"))
	defer dbschema.CloseAndWarn(conn)
	dryOpts := atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		DryRun:    true,
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	}

	staleDryPlan, err := atlasmigrate.PrepareApply(ctx, conn, dryOpts)
	c.Assert(err, qt.IsNil)
	applyOpts := dryOpts
	applyOpts.DryRun = false
	freshPlan, err := atlasmigrate.PrepareApply(ctx, conn, applyOpts)
	c.Assert(err, qt.IsNil)
	_, err = freshPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)

	result, err := staleDryPlan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.SelectedVersions, qt.HasLen, 0)
	c.Assert(result.CurrentVersion, qt.Equals, int64(1))
	c.Assert(result.FinalStatus, qt.IsNotNil)
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(1))
}

func TestPrepareApplyExecute_StaleNoopBecomesWork(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_reapply.sql", "CREATE TABLE apply_reappeared (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "reappeared.db"))
	defer dbschema.CloseAndWarn(conn)
	opts := atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	}

	firstPlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	_, err = firstPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	staleNoopPlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(staleNoopPlan.Noop(), qt.IsTrue)
	_, err = conn.ExecContext(ctx, "DROP TABLE apply_reappeared")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "DELETE FROM atlas_schema_revisions WHERE version = '1'")
	c.Assert(err, qt.IsNil)
	var observed migrator.MigrationPlan

	result, err := staleNoopPlan.ExecuteWithPreflight(
		ctx,
		func(_ context.Context, plan migrator.MigrationPlan) error {
			observed = plan
			return nil
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(observed.CurrentVersion, qt.Equals, int64(0))
	c.Assert(observed.Versions, qt.DeepEquals, []int64{1})
	c.Assert(result.Applied, qt.IsTrue)
	c.Assert(result.CurrentVersion, qt.Equals, int64(0))
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{1})
	c.Assert(result.FinalStatus.CurrentVersion, qt.Equals, int64(1))
	c.Assert(sqliteTableExists(c, conn, "apply_reappeared"), qt.IsTrue)
}

func TestPrepareApplyExecute_StaleNoopDryRunBecomesWork(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_reapply.sql", "CREATE TABLE apply_reappeared_dry (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "reappeared-dry.db"))
	defer dbschema.CloseAndWarn(conn)
	opts := atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	}

	firstPlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	_, err = firstPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)
	dryOpts := opts
	dryOpts.DryRun = true
	staleNoopPlan, err := atlasmigrate.PrepareApply(ctx, conn, dryOpts)
	c.Assert(err, qt.IsNil)
	c.Assert(staleNoopPlan.Noop(), qt.IsTrue)
	_, err = conn.ExecContext(ctx, "DROP TABLE apply_reappeared_dry")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "DELETE FROM atlas_schema_revisions WHERE version = '1'")
	c.Assert(err, qt.IsNil)

	result, err := staleNoopPlan.Execute(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.CurrentVersion, qt.Equals, int64(0))
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{1})
	c.Assert(result.FinalStatus, qt.IsNil)
	c.Assert(sqliteTableExists(c, conn, "apply_reappeared_dry"), qt.IsFalse)
}

func TestPrepareApplyExecute_ValidationErrorUsesLockedPlan(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_valid.sql", "CREATE TABLE apply_valid (id INTEGER PRIMARY KEY);")
	writeAtlasApplyMigrationFile(c, migrationsDir, "2_invalid.sql", "-- atlas:txmode bogus\n\nCREATE TABLE apply_invalid (id INTEGER PRIMARY KEY);")
	conn := connectSQLite(c, filepath.Join(dir, "validation-plan.db"))
	defer dbschema.CloseAndWarn(conn)
	opts := atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
		Amount:    1,
	}

	stalePlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(stalePlan.SelectedVersions, qt.DeepEquals, []int64{1})
	freshPlan, err := atlasmigrate.PrepareApply(ctx, conn, opts)
	c.Assert(err, qt.IsNil)
	_, err = freshPlan.Execute(ctx)
	c.Assert(err, qt.IsNil)

	result, err := stalePlan.ExecuteWithPreflight(
		ctx,
		func(context.Context, migrator.MigrationPlan) error {
			c.Fatal("preflight must not run after transaction-mode validation fails")
			return nil
		},
	)

	var txModeErr *migrationfile.AtlasTxModeDirectiveError
	c.Assert(err, qt.ErrorAs, &txModeErr)
	c.Assert(err, qt.ErrorMatches, `unknown txmode "bogus" found in file directive "2_invalid.sql"`)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(result.CurrentVersion, qt.Equals, int64(1))
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{2})
	c.Assert(result.ApplyError, qt.IsNotNil)
	c.Assert(sqliteTableExists(c, conn, "apply_invalid"), qt.IsFalse)
}

func TestPrepareApplyExecute_ReturnsPlannedResultOnApplyError(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_error.sql", "CREATE TABLE apply_error_before (id INTEGER PRIMARY KEY); SELECT * FROM missing_table;")
	conn := connectSQLite(c, filepath.Join(dir, "error.db"))
	defer dbschema.CloseAndWarn(conn)
	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.ErrorMatches, `sql/migrate: executing statement "SELECT \* FROM missing_table;" from version "1": .*no such table: missing_table.*`)
	c.Assert(result.Applied, qt.IsTrue)
	c.Assert(result.ApplyError, qt.IsNotNil)
	c.Assert(result.ErrorText, qt.Contains, "missing_table")
	c.Assert(result.SelectedVersions, qt.DeepEquals, []int64{1})
	c.Assert(result.Status.CurrentVersion, qt.Equals, int64(0))
	c.Assert(result.EndedAt.IsZero(), qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "apply_error_before"), qt.IsFalse)
}

// A statement the migrator refused before sending it was never executed, so
// the run keeps Ptah's wording rather than the community binary's line, which
// claims it was. SQLite runs VACUUM only outside a transaction, and the
// migrator refuses it in a transactional file before the run applies any
// file, so the report lists none as applied.
func TestPrepareApplyExecute_RefusalBeforeAStatementRanKeepsPtahsWording(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	migrationsDir := filepath.Join(dir, "migrations")
	writeAtlasApplyMigrationFile(c, migrationsDir, "1_vacuum.sql", "CREATE TABLE apply_vacuum (id INTEGER PRIMARY KEY);\nVACUUM;\n")
	conn := connectSQLite(c, filepath.Join(dir, "vacuum.db"))
	defer dbschema.CloseAndWarn(conn)
	plan, err := atlasmigrate.PrepareApply(ctx, conn, atlasmigrate.ApplyOptions{
		Dir:       migrationsDir,
		FS:        os.DirFS(migrationsDir),
		ExecOrder: migrator.ExecOrderLinear,
		TxMode:    migrator.MigrationTxModeFile,
	})
	c.Assert(err, qt.IsNil)

	result, err := plan.Execute(ctx)

	c.Assert(err, qt.ErrorMatches, `(?s)error applying migrations: 1_vacuum.sql cannot run inside a transaction: .*VACUUM.*`)
	c.Assert(result.ErrorText, qt.Matches, `(?s)1_vacuum.sql cannot run inside a transaction: .*`)
	c.Assert(result.Applied, qt.IsFalse)
	c.Assert(sqliteTableExists(c, conn, "apply_vacuum"), qt.IsFalse)
}

func TestPrepareApply_FailurePath(t *testing.T) {
	t.Run("nil database connection", func(t *testing.T) {
		c := qt.New(t)
		plan, err := atlasmigrate.PrepareApply(context.Background(), nil, atlasmigrate.ApplyOptions{
			Dir: c.TempDir(),
		})
		c.Assert(err, qt.ErrorMatches, "migrate apply requires database connection")
		c.Assert(plan.SelectedVersions, qt.HasLen, 0)
	})

	t.Run("missing migration directory", func(t *testing.T) {
		c := qt.New(t)
		conn := connectSQLite(c, filepath.Join(c.TempDir(), "missing-dir.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasmigrate.PrepareApply(context.Background(), conn, atlasmigrate.ApplyOptions{})
		c.Assert(err, qt.ErrorMatches, "migrate apply requires migration directory")
		c.Assert(plan.SelectedVersions, qt.HasLen, 0)
	})

	t.Run("missing migration filesystem", func(t *testing.T) {
		c := qt.New(t)
		conn := connectSQLite(c, filepath.Join(c.TempDir(), "missing-fs.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasmigrate.PrepareApply(context.Background(), conn, atlasmigrate.ApplyOptions{
			Dir: c.TempDir(),
		})
		c.Assert(err, qt.ErrorMatches, "migrate apply requires migration filesystem")
		c.Assert(plan.SelectedVersions, qt.HasLen, 0)
	})

	t.Run("negative baseline version", func(t *testing.T) {
		c := qt.New(t)
		conn := connectSQLite(c, filepath.Join(c.TempDir(), "negative-baseline.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasmigrate.PrepareApply(context.Background(), conn, atlasmigrate.ApplyOptions{
			Dir:             c.TempDir(),
			FS:              os.DirFS(c.TempDir()),
			BaselineVersion: -1,
		})
		c.Assert(err, qt.ErrorMatches, "migrate apply baseline version must be greater than or equal to zero")
		c.Assert(plan.SelectedVersions, qt.HasLen, 0)
	})

	t.Run("dry-run baseline without matching migrations", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TempDir()
		migrationsDir := filepath.Join(dir, "migrations")
		writeAtlasApplyMigrationFile(c, migrationsDir, "3_three.sql", "CREATE TABLE missing_baseline_three (id INTEGER PRIMARY KEY);")
		conn := connectSQLite(c, filepath.Join(dir, "missing-baseline.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasmigrate.PrepareApply(context.Background(), conn, atlasmigrate.ApplyOptions{
			Dir:             migrationsDir,
			FS:              os.DirFS(migrationsDir),
			DryRun:          true,
			BaselineVersion: 2,
		})
		c.Assert(err, qt.ErrorMatches, `baseline version "2" not found`)
		c.Assert(plan.SelectedVersions, qt.HasLen, 0)
	})
}

// TestParseApplyAmount_HappyPath reads each amount the pinned community binary
// applies, measured on SQLite: a sign and a leading zero are allowed.
func TestParseApplyAmount_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want uint64
	}{
		{name: "empty", args: nil, want: 0},
		{name: "positive amount", args: []string{"2"}, want: 2},
		{name: "plus sign", args: []string{"+1"}, want: 1},
		{name: "leading zero", args: []string{"01"}, want: 1},
		{name: "largest signed 64-bit integer", args: []string{"9223372036854775807"}, want: 9223372036854775807},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrate.ParseApplyAmount(tt.args)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

// TestParseApplyAmount_FailurePath refuses each amount the pinned community
// binary refuses, with the line it prints, measured on SQLite.
func TestParseApplyAmount_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "too many arguments",
			args:    []string{"1", "2"},
			wantErr: "accepts at most 1 arg(s), received 2",
		},
		{
			name:    "not a number",
			args:    []string{"x"},
			wantErr: `invalid amount argument "x" (invalid syntax). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "empty argument",
			args:    []string{""},
			wantErr: `invalid amount argument "" (invalid syntax). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "surrounding space",
			args:    []string{" 1"},
			wantErr: `invalid amount argument " 1" (invalid syntax). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "fraction",
			args:    []string{"1.5"},
			wantErr: `invalid amount argument "1.5" (invalid syntax). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "hexadecimal",
			args:    []string{"0x1"},
			wantErr: `invalid amount argument "0x1" (invalid syntax). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "past 64 bits",
			args:    []string{"9223372036854775808"},
			wantErr: `invalid amount argument "9223372036854775808" (value out of range). Omit the argument or pass a valid integer instead`,
		},
		{
			name:    "zero",
			args:    []string{"0"},
			wantErr: "cannot apply '0' migration files",
		},
		{
			name:    "negative zero",
			args:    []string{"-0"},
			wantErr: "cannot apply '0' migration files",
		},
		{
			name:    "negative",
			args:    []string{"-1"},
			wantErr: "cannot apply '-1' migration files",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrate.ParseApplyAmount(tt.args)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(tt.wantErr))
			c.Assert(got, qt.Equals, uint64(0))
		})
	}
}

// TestResolveApplyBaseline_HappyPath resolves the version a file name spells, and a
// number that one version has. The exact spelling comes first.
func TestResolveApplyBaseline_HappyPath(t *testing.T) {
	dir := fstest.MapFS{
		"1_a.sql":      {Data: []byte("CREATE TABLE a (id int);\n")},
		"000002_b.sql": {Data: []byte("CREATE TABLE b (id int);\n")},
	}
	tests := []struct {
		name  string
		value string
		want  int64
	}{
		{name: "no baseline", value: "", want: 0},
		{name: "plain version", value: "1", want: 1},
		{name: "version spelled with leading zeros", value: "000002", want: 2},
		{name: "number of a version with leading zeros", value: "2", want: 2},
		{name: "leading zero in the operand", value: "01", want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrate.ResolveApplyBaseline(dir, atlasmigrate.BaselineOperand{Value: tt.value})
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

// TestResolveApplyBaseline_FailurePath refuses each operand that names no file or
// more than one. The refusal begins with the line the community binary prints.
func TestResolveApplyBaseline_FailurePath(t *testing.T) {
	dir := fstest.MapFS{
		"1_a.sql":      {Data: []byte("CREATE TABLE a (id int);\n")},
		"000002_b.sql": {Data: []byte("CREATE TABLE b (id int);\n")},
	}
	const versions = `; the file names in the directory spell its versions, from "000002" to "1"`
	exact := func(value string) atlasmigrate.BaselineOperand {
		return atlasmigrate.BaselineOperand{Value: value, Exact: true}
	}
	number := func(value string) atlasmigrate.BaselineOperand {
		return atlasmigrate.BaselineOperand{Value: value}
	}
	tests := []struct {
		name    string
		operand atlasmigrate.BaselineOperand
		wantErr string
	}{
		{name: "absent version", operand: number("7"), wantErr: `baseline version "7" not found` + versions},
		{name: "not a number", operand: number("abc"), wantErr: `baseline version "abc" not found` + versions},
		{name: "zero", operand: number("0"), wantErr: `baseline version "0" not found` + versions},
		{name: "negative", operand: number("-1"), wantErr: `baseline version "-1" not found` + versions},
		{name: "plus sign", operand: number("+1"), wantErr: `baseline version "+1" not found` + versions},
		{name: "surrounding space", operand: number(" 1"), wantErr: `baseline version " 1" not found` + versions},
		{name: "exact, absent version", operand: exact("7"), wantErr: `baseline version "7" not found`},
		{name: "exact, leading zero", operand: exact("01"), wantErr: `baseline version "01" not found`},
		{name: "exact, version without its leading zeros", operand: exact("2"), wantErr: `baseline version "2" not found`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrate.ResolveApplyBaseline(dir, tt.operand)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(tt.wantErr))
			c.Assert(got, qt.Equals, int64(0))
		})
	}
}

// TestResolveApplyBaseline_RefusesANumberTwoFilesHave takes no guess between two
// files, and takes either one by its spelling.
func TestResolveApplyBaseline_RefusesANumberTwoFilesHave(t *testing.T) {
	c := qt.New(t)
	dir := fstest.MapFS{
		"02_a.sql":  {Data: []byte("CREATE TABLE a (id int);\n")},
		"002_b.sql": {Data: []byte("CREATE TABLE b (id int);\n")},
	}

	_, err := atlasmigrate.ResolveApplyBaseline(dir, atlasmigrate.BaselineOperand{Value: "2"})
	c.Assert(err, qt.ErrorMatches, `baseline version "2" not found; .*`)
	named, err := atlasmigrate.ResolveApplyBaseline(dir, atlasmigrate.BaselineOperand{Value: "02"})
	c.Assert(err, qt.IsNil)
	c.Assert(named, qt.Not(qt.Equals), int64(0))
}

func TestParseMigrationVersionFlag_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int64
	}{
		{
			name:  "empty",
			value: "",
			want:  0,
		},
		{
			name:  "positive version",
			value: "42",
			want:  42,
		},
		{
			name:  "trimmed version",
			value: " 7 ",
			want:  7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrate.ParseMigrationVersionFlag("to-version", tt.value)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

func TestParseMigrationVersionFlag_FailurePath(t *testing.T) {
	t.Run("invalid integer", func(t *testing.T) {
		c := qt.New(t)
		got, err := atlasmigrate.ParseMigrationVersionFlag("to-version", "nope")
		c.Assert(err, qt.ErrorMatches, `--to-version "nope" is not a valid migration version: .*`)
		c.Assert(got, qt.Equals, int64(0))
	})

	t.Run("zero", func(t *testing.T) {
		c := qt.New(t)
		got, err := atlasmigrate.ParseMigrationVersionFlag("to-version", "0")
		c.Assert(err, qt.ErrorMatches, "--to-version must be greater than zero")
		c.Assert(got, qt.Equals, int64(0))
	})

	t.Run("negative", func(t *testing.T) {
		c := qt.New(t)
		got, err := atlasmigrate.ParseMigrationVersionFlag("to-version", "-1")
		c.Assert(err, qt.ErrorMatches, "--to-version must be greater than zero")
		c.Assert(got, qt.Equals, int64(0))
	})
}

func writeAtlasApplyMigrationFile(c *qt.C, dir, name, sql string) {
	c.Helper()
	c.Assert(os.MkdirAll(dir, 0755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
}

func sqliteTableExists(c *qt.C, conn *dbschema.DatabaseConnection, table string) bool {
	c.Helper()
	var count int
	err := conn.QueryRowContext(
		context.Background(),
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`,
		table,
	).Scan(&count)
	c.Assert(err, qt.IsNil)
	return count == 1
}

func sqliteAtlasRevisionVersions(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	rows, err := conn.QueryContext(context.Background(), `SELECT version FROM atlas_schema_revisions ORDER BY CAST(version AS INTEGER)`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	versions := make([]string, 0)
	for rows.Next() {
		var version string
		c.Assert(rows.Scan(&version), qt.IsNil)
		versions = append(versions, version)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return versions
}
