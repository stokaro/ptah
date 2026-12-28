package atlasschema_test

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devlock"
	"ptah.run/migration/migrator"
)

// prepareSimulationPlan builds a runtime plan for a sqlite target that already
// contains sim_existing and whose desired state adds sim_added.
func prepareSimulationPlan(c *qt.C, dbPath string) atlasschema.ApplyRuntimePlan {
	c.Helper()
	schemaPath := filepath.Join(filepath.Dir(dbPath), "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE sim_existing (
  id INTEGER PRIMARY KEY
);
CREATE TABLE sim_added (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	c.Assert(atlasschema.ApplySQL(c.Context(), conn, migrator.MigrationTxModeAll, `
CREATE TABLE sim_existing (
  id INTEGER PRIMARY KEY
);
`), qt.IsNil)

	plan, err := atlasschema.PrepareApply(c.Context(), conn, atlasschema.ApplyRuntimeOptions{
		Runtime: inspectFeatureRuntime(c),
		ToURLs:  []string{"file://" + schemaPath},
		TxMode:  migrator.MigrationTxModeAll,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	return plan
}

func TestSimulateOnDev_HappyPath(t *testing.T) {
	t.Run("plan rehearses on the dev database and hands it back empty", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "dev.db")
		plan := prepareSimulationPlan(c, dbPath)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(devPath),
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		})

		c.Assert(err, qt.IsNil)
		// The dev database is scratch space, borrowed and handed back: nothing
		// the rehearsal created is left behind. The target only has the
		// baseline.
		c.Assert(sqliteTableExists(c, devPath, "sim_existing"), qt.IsFalse)
		c.Assert(sqliteTableExists(c, devPath, "sim_added"), qt.IsFalse)
		c.Assert(sqliteTableExists(c, dbPath, "sim_added"), qt.IsFalse)
	})

	t.Run("the baseline and the plan really execute on the dev database", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "dev.db")
		plan := prepareSimulationPlan(c, dbPath)

		// Cleaning the dev database afterwards must not be mistaken for a
		// rehearsal that did nothing, so every statement here depends on the
		// one before it: the ALTERs only parse against tables the reset,
		// baseline recreation, and plan actually created.
		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(devPath),
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
			Statements: []string{
				"CREATE TABLE sim_added (id INTEGER PRIMARY KEY)",
				"ALTER TABLE sim_existing ADD COLUMN probe_baseline TEXT",
				"ALTER TABLE sim_added ADD COLUMN probe_plan TEXT",
			},
		})

		c.Assert(err, qt.IsNil)
		c.Assert(sqliteTableExists(c, devPath, "sim_added"), qt.IsFalse)
		c.Assert(sqliteTableExists(c, dbPath, "sim_added"), qt.IsFalse)
	})

	t.Run("empty dev URL skips simulation", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		plan := prepareSimulationPlan(c, filepath.Join(dir, "target.db"))

		c.Assert(plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{}), qt.IsNil)
	})

	t.Run("edited statements are rehearsed instead of the plan", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "dev.db")
		plan := prepareSimulationPlan(c, dbPath)

		// The prepared plan also creates sim_added, so this list only runs
		// clean if the plan was replaced rather than added to: had both
		// rehearsed, the second CREATE would collide.
		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(devPath),
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
			Statements: []string{
				"CREATE TABLE sim_edited (id INTEGER PRIMARY KEY)",
				"CREATE TABLE sim_added (id INTEGER PRIMARY KEY)",
				"ALTER TABLE sim_edited ADD COLUMN probe_edited TEXT",
			},
		})

		c.Assert(err, qt.IsNil)
		c.Assert(sqliteTableExists(c, devPath, "sim_edited"), qt.IsFalse)
	})
}

func TestSimulateOnDev_FailedRehearsalStillEmptiesTheDevDatabase(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "target.db")
	devPath := filepath.Join(dir, "dev.db")
	plan := prepareSimulationPlan(c, dbPath)

	// The first statement succeeds and the second fails, so the dev database
	// holds a half-applied plan at the moment the rehearsal gives up. The
	// pinned community binary v1.3.0 leaves its dev database empty when its own
	// dev-database work fails (measured 2026-08-07, live MySQL 9.7, Error 3780
	// on an incompatible foreign key); Ptah matches that on the failure path,
	// not only on the success path.
	err := plan.SimulateOnDev(t.Context(), atlasschema.SimulateOptions{
		DevURL:    atlasurl.SQLiteURLFromPath(devPath),
		TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		Statements: []string{
			"CREATE TABLE sim_half (id INTEGER PRIMARY KEY)",
			"CREATE TABLE sim_existing (id INTEGER PRIMARY KEY)",
		},
	})

	c.Assert(atlasschema.IsSimulationFailure(err), qt.IsTrue, qt.Commentf("error: %v", err))
	c.Assert(sqliteTableExists(c, devPath, "sim_half"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, devPath, "sim_existing"), qt.IsFalse)
	// The failed rehearsal changed nothing in the target.
	c.Assert(sqliteTableExists(c, dbPath, "sim_existing"), qt.IsTrue)
	c.Assert(sqliteTableExists(c, dbPath, "sim_half"), qt.IsFalse)
	c.Assert(sqliteTableExists(c, dbPath, "sim_added"), qt.IsFalse)
}

func TestSimulateOnDev_FailedSimulationLeavesTargetUnchanged(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "target.db")
	devPath := filepath.Join(dir, "dev.db")
	plan := prepareSimulationPlan(c, dbPath)

	err := plan.SimulateOnDev(t.Context(), atlasschema.SimulateOptions{
		DevURL:    atlasurl.SQLiteURLFromPath(devPath),
		TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		// sim_existing is part of the recreated baseline, so this statement
		// fails on the dev database exactly as it would on the target.
		Statements: []string{"CREATE TABLE sim_existing (id INTEGER PRIMARY KEY)"},
	})

	var simulationErr *atlasschema.SimulationError
	c.Assert(err, qt.ErrorAs, &simulationErr)
	c.Assert(simulationErr.Stage, qt.Equals, "plan")
	c.Assert(atlasschema.IsSimulationFailure(err), qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, `(?s)dev database simulation failed during plan: .*sim_existing.*; the plan was not applied to the target database`)
	// The failed rehearsal must not have touched the target.
	c.Assert(sqliteTableExists(c, dbPath, "sim_existing"), qt.IsTrue)
	c.Assert(sqliteTableExists(c, dbPath, "sim_added"), qt.IsFalse)
}

func TestSimulateOnDev_FailurePath(t *testing.T) {
	// The rehearsal provisions a docker:// dev URL rather than refusing it
	// (stokaro/ptah#844), so the row asserts that the value reached the
	// provisioning layer.
	//
	// Reaching it at all is the substance of this row. The two alias checks in
	// front -- is the dev database the target, is it the desired state -- answer
	// a docker URL `unsupported database URL dialect`, so unless they skip a URL
	// naming a container that does not exist yet, every docker dev database on
	// this verb is refused with a sentence about a dialect the operator never
	// chose.
	//
	// `docker://sqlite/3/dev` starts nothing: measured, the pinned community
	// binary v1.3.0 answers `unsupported docker image "sqlite"` and exits 1.
	t.Run("docker dev URL reaches the provisioner", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		plan := prepareSimulationPlan(c, filepath.Join(dir, "target.db"))

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL: "docker://sqlite/3/dev",
		})
		c.Assert(err, qt.ErrorMatches, `unsupported docker image "sqlite"`)
	})

	t.Run("dev URL dialect mismatch rejected before connecting", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		plan := prepareSimulationPlan(c, filepath.Join(dir, "target.db"))

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL: "postgres://localhost/dev",
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url dialect "postgres" does not match --url dialect "sqlite"`)
	})

	t.Run("dev URL must not equal the target URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		plan := prepareSimulationPlan(c, dbPath)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(dbPath),
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the target database: the dev database is reset destructively before the plan is rehearsed on it`)
		c.Assert(sqliteTableExists(c, dbPath, "sim_existing"), qt.IsTrue)
	})

	t.Run("dev URL must not alias the target URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		plan := prepareSimulationPlan(c, dbPath)
		aliasPath := filepath.Dir(dbPath) + string(os.PathSeparator) + "." +
			string(os.PathSeparator) + filepath.Base(dbPath)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(aliasPath) + "?mode=rwc",
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the target database: the dev database is reset destructively before the plan is rehearsed on it`)
		c.Assert(sqliteTableExists(c, dbPath, "sim_existing"), qt.IsTrue)
	})

	t.Run("percent-encoded dev URL must not alias the target URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		plan := prepareSimulationPlan(c, dbPath)
		encodedPath := url.PathEscape(filepath.ToSlash(dbPath))

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    "sqlite:file:" + encodedPath + "?mode=rwc",
			TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the target database: the dev database is reset destructively before the plan is rehearsed on it`)
		c.Assert(sqliteTableExists(c, dbPath, "sim_existing"), qt.IsTrue)
	})

	t.Run("dev URL must not equal a database desired-state URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "desired.db")
		plan := prepareSimulationPlan(c, dbPath)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:      atlasurl.SQLiteURLFromPath(devPath),
			TargetURL:   atlasurl.SQLiteURLFromPath(dbPath),
			DesiredURLs: []string{atlasurl.SQLiteURLFromPath(devPath)},
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the --to desired-state database ".*desired\.db": the dev database is reset destructively before the plan is rehearsed on it`)
	})

	t.Run("dev URL must not alias a database desired-state URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		desiredPath := filepath.Join(dir, "desired.db")
		plan := prepareSimulationPlan(c, dbPath)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:      atlasurl.SQLiteURLFromPath(desiredPath) + "?mode=rwc",
			TargetURL:   atlasurl.SQLiteURLFromPath(dbPath),
			DesiredURLs: []string{atlasurl.SQLiteURLFromPath(desiredPath)},
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the --to desired-state database ".*desired\.db": the dev database is reset destructively before the plan is rehearsed on it`)
	})

	t.Run("percent-encoded dev URL must not alias a database desired-state URL", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		desiredPath := filepath.Join(dir, "desired.db")
		plan := prepareSimulationPlan(c, dbPath)
		desiredConn := connectSQLite(c, desiredPath)
		c.Assert(atlasschema.ApplySQL(c.Context(), desiredConn, migrator.MigrationTxModeAll,
			"CREATE TABLE desired_kept (id INTEGER PRIMARY KEY);"), qt.IsNil)
		dbschema.CloseAndWarn(desiredConn)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:      "sqlite:file:" + url.PathEscape(filepath.ToSlash(desiredPath)) + "?mode=rwc",
			TargetURL:   atlasurl.SQLiteURLFromPath(dbPath),
			DesiredURLs: []string{atlasurl.SQLiteURLFromPath(desiredPath)},
		})
		c.Assert(err, qt.ErrorMatches, `--dev-url must not point at the --to desired-state database ".*desired\.db": the dev database is reset destructively before the plan is rehearsed on it`)
		c.Assert(sqliteTableExists(c, desiredPath, "desired_kept"), qt.IsTrue)
	})

	t.Run("malformed target URL fails closed before resetting dev", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "dev.db")
		plan := prepareSimulationPlan(c, dbPath)
		devConn := connectSQLite(c, devPath)
		c.Assert(atlasschema.ApplySQL(c.Context(), devConn, migrator.MigrationTxModeAll,
			"CREATE TABLE dev_kept (id INTEGER PRIMARY KEY);"), qt.IsNil)
		dbschema.CloseAndWarn(devConn)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:    atlasurl.SQLiteURLFromPath(devPath),
			TargetURL: "sqlite:file:%ZZ",
		})
		c.Assert(err, qt.ErrorMatches, `compare --dev-url with target database: invalid SQLite database URL`)
		c.Assert(sqliteTableExists(c, devPath, "dev_kept"), qt.IsTrue)
	})

	t.Run("malformed desired URL fails closed before resetting dev", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		dbPath := filepath.Join(dir, "target.db")
		devPath := filepath.Join(dir, "dev.db")
		plan := prepareSimulationPlan(c, dbPath)
		devConn := connectSQLite(c, devPath)
		c.Assert(atlasschema.ApplySQL(c.Context(), devConn, migrator.MigrationTxModeAll,
			"CREATE TABLE dev_kept (id INTEGER PRIMARY KEY);"), qt.IsNil)
		dbschema.CloseAndWarn(devConn)

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL:      atlasurl.SQLiteURLFromPath(devPath),
			TargetURL:   atlasurl.SQLiteURLFromPath(dbPath),
			DesiredURLs: []string{"sqlite:file:%ZZ"},
		})
		c.Assert(err, qt.ErrorMatches, `compare --dev-url with --to desired-state database "sqlite:file:%ZZ": invalid SQLite database URL`)
		c.Assert(sqliteTableExists(c, devPath, "dev_kept"), qt.IsTrue)
	})

	t.Run("unreachable dev database", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TB.TempDir()
		plan := prepareSimulationPlan(c, filepath.Join(dir, "target.db"))

		err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
			DevURL: atlasurl.SQLiteURLFromPath(filepath.Join(dir, "missing-dir", "sub", "dev.db")),
		})
		c.Assert(err, qt.ErrorMatches, `connect to --dev-url: .*`)
	})
}

// TestSimulateOnDev_RefusesADevDatabaseThatHoldsATable rehearses a plan on a
// dev database that already holds a table. The rehearsal resets the dev
// database first and cleans it after, so it refuses before either, as the
// pinned community binary does, and the table and its row are still there
// (stokaro/ptah#3797).
func TestSimulateOnDev_RefusesADevDatabaseThatHoldsATable(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	dbPath := filepath.Join(dir, "target.db")
	devPath := filepath.Join(dir, "dev.db")
	plan := prepareSimulationPlan(c, dbPath)
	devConn := connectSQLite(c, devPath)
	c.Assert(atlasschema.ApplySQL(c.Context(), devConn, migrator.MigrationTxModeAll,
		"CREATE TABLE dev_kept (id INTEGER PRIMARY KEY);\nINSERT INTO dev_kept (id) VALUES (1);"), qt.IsNil)
	dbschema.CloseAndWarn(devConn)

	err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
		DevURL:    atlasurl.SQLiteURLFromPath(devPath),
		TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
	})

	c.Assert(err, qt.ErrorMatches, `connected database is not clean: found table "dev_kept"; `+
		`Ptah resets a dev database before and after it uses one, so point --dev-url at an empty database`)
	devConn = connectSQLite(c, devPath)
	defer dbschema.CloseAndWarn(devConn)
	var rows int
	c.Assert(devConn.QueryRowContext(c.Context(), "SELECT count(*) FROM dev_kept").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
	c.Assert(sqliteTableExists(c, devPath, "sim_existing"), qt.IsFalse)
}

// TestSimulateOnDev_RefusesADevDatabaseThatHoldsAView rehearses on a dev
// database holding a view alone. The pinned binary counts tables only; the
// reset drops the view, so the rehearsal refuses before it and the view is
// still there (stokaro/ptah#3851).
func TestSimulateOnDev_RefusesADevDatabaseThatHoldsAView(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	dbPath := filepath.Join(dir, "target.db")
	devPath := filepath.Join(dir, "dev.db")
	plan := prepareSimulationPlan(c, dbPath)
	devConn := connectSQLite(c, devPath)
	c.Assert(atlasschema.ApplySQL(c.Context(), devConn, migrator.MigrationTxModeAll,
		"CREATE VIEW sim_stale AS SELECT 1 AS id;"), qt.IsNil)
	dbschema.CloseAndWarn(devConn)

	err := plan.SimulateOnDev(c.Context(), atlasschema.SimulateOptions{
		DevURL:    atlasurl.SQLiteURLFromPath(devPath),
		TargetURL: atlasurl.SQLiteURLFromPath(dbPath),
	})

	c.Assert(err, qt.ErrorMatches, `connected database is not clean: found view "sim_stale"; .*`)
	c.Assert(sqliteObjectCount(c, devPath, "sim_stale"), qt.Equals, 1)
	c.Assert(sqliteTableExists(c, devPath, "sim_existing"), qt.IsFalse)
}

func TestSimulateOnDevWaitsForRealmLock(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	target, dev := filepath.Join(dir, "target.db"), filepath.Join(dir, "dev.db")
	plan := prepareSimulationPlan(c, target)
	owner := connectSQLite(c, dev)
	defer dbschema.CloseAndWarn(owner)
	lock, err := devlock.Acquire(c.Context(), owner, 0)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(lock.Release(), qt.IsNil) }()
	ctx, cancel := context.WithTimeout(c.Context(), 300*time.Millisecond)
	defer cancel()
	err = plan.SimulateOnDev(ctx, atlasschema.SimulateOptions{DevURL: atlasurl.SQLiteURLFromPath(dev), TargetURL: atlasurl.SQLiteURLFromPath(target)})
	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
	c.Assert(err, qt.ErrorMatches, "(?s).*dev database realm lock.*")
	c.Assert(sqliteTableExists(c, dev, "sim_existing"), qt.IsFalse)
}
