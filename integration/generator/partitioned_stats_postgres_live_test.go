//go:build integration

package generator_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrator"
)

// TestGenerateMigration_PartitionedParentAvoidsConcurrentIndexWithRealPostgres
// pins the whole round trip for a declaratively partitioned parent.
//
// The parent reports pg_class.reltuples for every row in every partition, so
// the populated-table heuristic selected it and emitted CREATE INDEX
// CONCURRENTLY -- which PostgreSQL answers with SQLSTATE 0A000 at execution
// time, after the migration file, its checksum and its commit already exist.
// The rollback half is refused the same way ("cannot drop partitioned index
// ... concurrently"), so both directions are executed here rather than
// inspected.
func TestGenerateMigration_PartitionedParentAvoidsConcurrentIndexWithRealPostgres(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	adminURL := requireGeneratorPostgresURL(t)
	admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(admin)
	c.Assert(platform.NormalizeDialect(admin.Info().Dialect), qt.Equals, platform.Postgres)
	targetURL, targetDatabase := createGeneratorTestPostgres(c, admin, adminURL, "ptah_generator_partitioned")
	defer dropGeneratorTestPostgres(c, admin, targetDatabase)
	target, err := dbschema.ConnectToDatabase(ctx, targetURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(target)

	_, err = target.ExecContext(ctx, `
		CREATE TABLE events (
			id BIGINT NOT NULL,
			tenant TEXT NOT NULL,
			created_at DATE NOT NULL
		) PARTITION BY RANGE (created_at);
		CREATE TABLE events_2026 PARTITION OF events
			FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
		INSERT INTO events
			SELECT g, 'tenant-' || (g % 7), DATE '2026-01-01' + (g % 300)
			FROM generate_series(1, 5000) AS g;
		ANALYZE;
	`)
	c.Assert(err, qt.IsNil)

	// The precondition the whole test rests on: the parent is relkind 'p' and
	// reports the partitions' rows as its own, so the heuristic sees a
	// populated table.
	var relkind string
	var estimatedRows int64
	c.Assert(target.QueryRowContext(ctx, `
		SELECT relkind::text, reltuples::bigint FROM pg_class WHERE relname = 'events'
	`).Scan(&relkind, &estimatedRows), qt.IsNil)
	c.Assert(relkind, qt.Equals, "p")
	c.Assert(estimatedRows, qt.Equals, int64(5000))

	dir := t.TempDir()
	entitiesDir := writePartitionedIndexEntities(c, dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)

	files, err := generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
		Runtime:       must.Must(builtin.New()),
		GoEntitiesDir: entitiesDir,
		DatabaseURL:   targetURL,
		MigrationName: "add_events_tenant_index",
		OutputDir:     migrationsDir,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	c.Assert(files.Files[0].NoTransaction, qt.IsFalse)

	upSQL, err := os.ReadFile(files.Files[0].UpFile)
	c.Assert(err, qt.IsNil)
	c.Assert(string(upSQL), qt.Contains, `CREATE INDEX "idx_events_tenant" ON "public"."events" ("tenant");`)
	c.Assert(string(upSQL), qt.Not(qt.Contains), "CONCURRENTLY")
	downSQL, err := os.ReadFile(files.Files[0].DownFile)
	c.Assert(err, qt.IsNil)
	c.Assert(string(downSQL), qt.Contains, `DROP INDEX "public"."idx_events_tenant";`)
	c.Assert(string(downSQL), qt.Not(qt.Contains), "CONCURRENTLY")

	provider, err := migrator.NewFSMigrationProvider(os.DirFS(migrationsDir))
	c.Assert(err, qt.IsNil)
	migrations := migrator.NewMigrator(target, provider)
	c.Assert(migrations.MigrateUp(ctx), qt.IsNil)
	exists, valid := readGeneratorPostgresIndexState(c, target, "idx_events_tenant")
	c.Assert(exists, qt.IsTrue)
	c.Assert(valid, qt.IsTrue)

	c.Assert(migrations.MigrateDown(ctx), qt.IsNil)
	exists, _ = readGeneratorPostgresIndexState(c, target, "idx_events_tenant")
	c.Assert(exists, qt.IsFalse)

	// up/down/up: the pair has to be replayable, not merely runnable once.
	c.Assert(migrations.MigrateUp(ctx), qt.IsNil)
	exists, valid = readGeneratorPostgresIndexState(c, target, "idx_events_tenant")
	c.Assert(exists, qt.IsTrue)
	c.Assert(valid, qt.IsTrue)
}

// TestGenerateMigration_EmptyNeverAnalyzedTableStaysTransactionalWithRealPostgres
// is the other side of the tri-state, and it is the common case rather than the
// exotic one.
//
// pg_class.reltuples is -1 for ANY relation nothing has analyzed, which
// includes every table that has never had a row inserted -- so "statistics are
// unusable" on its own marks a freshly created empty table as populated, and
// the concurrent build it then selects arrives as CREATE INDEX CONCURRENTLY in
// its own non-transactional migration file for a table with nothing in it. The
// storage the relation occupies is the fact that separates the two, because it
// is read from the file system rather than from statistics.
//
// The table carries a text column on purpose. That gives it a TOAST relation
// whose index occupies a page while the table itself occupies none, so
// pg_table_size -- the size function this reads as the obvious one -- reports
// 8192 for an empty table and cannot be the probe. The assertions below pin
// both numbers so the distinction cannot be quietly re-collapsed.
func TestGenerateMigration_EmptyNeverAnalyzedTableStaysTransactionalWithRealPostgres(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	adminURL := requireGeneratorPostgresURL(t)
	admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(admin)
	c.Assert(platform.NormalizeDialect(admin.Info().Dialect), qt.Equals, platform.Postgres)
	targetURL, targetDatabase := createGeneratorTestPostgres(c, admin, adminURL, "ptah_generator_empty_stats")
	defer dropGeneratorTestPostgres(c, admin, targetDatabase)
	target, err := dbschema.ConnectToDatabase(ctx, targetURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(target)

	_, err = target.ExecContext(ctx, `
		CREATE TABLE members (
			id BIGINT NOT NULL,
			email TEXT NOT NULL
		) WITH (autovacuum_enabled = false)
	`)
	c.Assert(err, qt.IsNil)

	// The precondition: the table is empty and nothing has analyzed it, so it
	// reports exactly the statistics a bulk-loaded table reports before its
	// first ANALYZE -- and its main fork, unlike pg_table_size, is empty too.
	var reltuples, liveTuples, mainFork, tableSize, actualRows int64
	c.Assert(target.QueryRowContext(ctx, `
		SELECT c.reltuples::bigint,
		       COALESCE(st.n_live_tup, 0),
		       pg_relation_size(c.oid),
		       pg_table_size(c.oid),
		       (SELECT COUNT(*) FROM members)
		FROM pg_class c
		LEFT JOIN pg_stat_all_tables st ON st.relid = c.oid
		WHERE c.relname = 'members'
	`).Scan(&reltuples, &liveTuples, &mainFork, &tableSize, &actualRows), qt.IsNil)
	c.Assert(reltuples, qt.Equals, int64(-1))
	c.Assert(liveTuples, qt.Equals, int64(0))
	c.Assert(actualRows, qt.Equals, int64(0))
	c.Assert(mainFork, qt.Equals, int64(0))
	c.Assert(tableSize > 0, qt.IsTrue, qt.Commentf("pg_table_size was %d", tableSize))

	dir := t.TempDir()
	entitiesDir := writeUnknownStatsIndexEntities(c, dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)

	files, err := generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
		Runtime:       must.Must(builtin.New()),
		GoEntitiesDir: entitiesDir,
		DatabaseURL:   targetURL,
		MigrationName: "add_members_email_index",
		OutputDir:     migrationsDir,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	c.Assert(files.Files[0].NoTransaction, qt.IsFalse)

	upSQL, err := os.ReadFile(files.Files[0].UpFile)
	c.Assert(err, qt.IsNil)
	c.Assert(string(upSQL), qt.Contains, `CREATE INDEX "idx_members_email" ON "public"."members" ("email");`)
	c.Assert(string(upSQL), qt.Not(qt.Contains), "CONCURRENTLY")
	c.Assert(string(upSQL), qt.Not(qt.Contains), "no_transaction")
	downSQL, err := os.ReadFile(files.Files[0].DownFile)
	c.Assert(err, qt.IsNil)
	c.Assert(string(downSQL), qt.Contains, `DROP INDEX "public"."idx_members_email";`)
	c.Assert(string(downSQL), qt.Not(qt.Contains), "CONCURRENTLY")

	provider, err := migrator.NewFSMigrationProvider(os.DirFS(migrationsDir))
	c.Assert(err, qt.IsNil)
	migrations := migrator.NewMigrator(target, provider)
	c.Assert(migrations.MigrateUp(ctx), qt.IsNil)
	exists, valid := readGeneratorPostgresIndexState(c, target, "idx_members_email")
	c.Assert(exists, qt.IsTrue)
	c.Assert(valid, qt.IsTrue)

	c.Assert(migrations.MigrateDown(ctx), qt.IsNil)
	exists, _ = readGeneratorPostgresIndexState(c, target, "idx_members_email")
	c.Assert(exists, qt.IsFalse)

	c.Assert(migrations.MigrateUp(ctx), qt.IsNil)
	exists, valid = readGeneratorPostgresIndexState(c, target, "idx_members_email")
	c.Assert(exists, qt.IsTrue)
	c.Assert(valid, qt.IsTrue)
}

// writePartitionedIndexEntities declares events, its index and its partition
// events_2026. The parent names its partition key: a Go table that omits
// partition_by declares an ordinary table, and comparing it with the
// partitioned parent is a key change the server cannot make in place.
func writePartitionedIndexEntities(c *qt.C, dir string) string {
	c.Helper()
	return writeGeneratorEntities(c, dir, `package entities

//ptah:schema:table name="events" platform.postgres.partition_by="RANGE (created_at)"
type Event struct {
	//ptah:schema:field name="id" type="BIGINT" not_null="true"
	ID int64

	//ptah:schema:field name="tenant" type="TEXT" not_null="true"
	//ptah:schema:index name="idx_events_tenant" fields="tenant"
	Tenant string

	//ptah:schema:field name="created_at" type="DATE" not_null="true"
	CreatedAt string
}

//ptah:schema:table name="events_2026"
type Event2026 struct {
	//ptah:schema:field name="id" type="BIGINT" not_null="true"
	ID int64

	//ptah:schema:field name="tenant" type="TEXT" not_null="true"
	Tenant string

	//ptah:schema:field name="created_at" type="DATE" not_null="true"
	CreatedAt string
}
`)
}

func writeUnknownStatsIndexEntities(c *qt.C, dir string) string {
	c.Helper()
	return writeGeneratorEntities(c, dir, `package entities

//ptah:schema:table name="members"
type Member struct {
	//ptah:schema:field name="id" type="BIGINT" not_null="true"
	ID int64

	//ptah:schema:field name="email" type="TEXT" not_null="true"
	//ptah:schema:index name="idx_members_email" fields="email"
	Email string
}
`)
}

func writeGeneratorEntities(c *qt.C, dir, content string) string {
	c.Helper()
	entitiesDir := filepath.Join(dir, "entities")
	c.Assert(os.MkdirAll(entitiesDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(entitiesDir, "schema.go"), []byte(content), 0o600), qt.IsNil)
	return entitiesDir
}
