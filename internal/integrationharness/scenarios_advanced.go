package integrationharness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/dblock"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
)

// testOperationPlanning tests generating detailed operation plans
func testOperationPlanning(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	mig, err := migrator.NewFSMigrator(conn, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to create migrator: %w", err)
	}

	// Get migration status to see the plan
	status, err := mig.GetMigrationStatus(ctx)
	if err != nil {
		return fmt.Errorf("failed to get migration status: %w", err)
	}

	// Verify we have pending migrations
	if len(status.PendingMigrations) == 0 {
		return fmt.Errorf("expected to have pending migrations")
	}

	// Verify current version is 0
	if status.CurrentVersion != 0 {
		return fmt.Errorf("expected current version 0, got %d", status.CurrentVersion)
	}

	// Verify total migrations count
	if status.TotalMigrations != 3 {
		return fmt.Errorf("expected 3 total migrations, got %d", status.TotalMigrations)
	}

	return nil
}

// testSchemaDiff compares the database with the entities it was built from, and
// with the next version of them, and checks the exact difference.
func testSchemaDiff(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	vem, err := NewVersionedEntityManager(fixtures)
	if err != nil {
		return fmt.Errorf("failed to create versioned entity manager: %w", err)
	}
	defer vem.Cleanup()
	if err := vem.MigrateToVersion(ctx, conn, "000-initial", "Create initial tables"); err != nil {
		return err
	}
	if err := validateSchemaConsistency(ctx, conn, vem, "000-initial"); err != nil {
		return err
	}
	return expectSchemaDiff(ctx, conn, vem, "001-add-fields",
		"index products.idx_products_active added",
		"index products.idx_products_category added",
		"index users.idx_users_active added",
		"products: column active added",
		"products: column category added",
		"products: column description added",
		"users: column active added",
		"users: column age added",
		"users: column bio added",
	)
}

// expectSchemaDiff compares the live database with one version of the entities
// and requires exactly the given table, column and index changes, and no change
// of any other kind.
func expectSchemaDiff(ctx context.Context, conn *dbschema.DatabaseConnection, vem *VersionedEntityManager, versionDir string, want ...string) error {
	if err := vem.LoadEntityVersion(versionDir); err != nil {
		return fmt.Errorf("failed to load entity version %s: %w", versionDir, err)
	}
	expected, err := vem.GenerateSchemaFromEntities()
	if err != nil {
		return fmt.Errorf("failed to generate schema from entities: %w", err)
	}
	actual, err := conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return fmt.Errorf("failed to read database schema: %w", err)
	}
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, expected, actual, nil, vem.runtime)
	if err != nil {
		return fmt.Errorf("failed to compare schemas for version %s: %w", versionDir, err)
	}
	if got := schemaChanges(diff); !slices.Equal(got, want) {
		return fmt.Errorf("comparing with %s found %q, want %q", versionDir, got, want)
	}
	return nil
}

// schemaChanges lists the table, column and index changes of a diff, sorted. A
// change of another kind, such as a constraint or a view, is one entry with the
// whole rest of the diff.
func schemaChanges(diff *difftypes.SchemaDiff) []string {
	var changes []string
	for _, table := range diff.TablesAdded {
		changes = append(changes, "table "+table.Table.Name+" added")
	}
	for _, table := range diff.TablesRemoved {
		changes = append(changes, "table "+table.Name+" removed")
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsAdded {
			changes = append(changes, table.TableName+": column "+column.Name+" added")
		}
		for _, column := range table.ColumnsRemoved {
			changes = append(changes, table.TableName+": column "+column.Name+" removed")
		}
		for _, column := range table.ColumnsModified {
			changes = append(changes, table.TableName+": column "+column.ColumnName+" modified")
		}
	}
	for _, index := range diff.IndexAdditions() {
		changes = append(changes, "index "+index.TableName+"."+index.Name+" added")
	}
	for _, index := range diff.IndexRemovals() {
		changes = append(changes, "index "+index.TableName+"."+index.Name+" removed")
	}
	rest := *diff
	rest.TablesAdded, rest.TablesRemoved, rest.TablesModified = nil, nil, nil
	rest.SetIndexAdditions(nil)
	rest.SetIndexRemovals(nil)
	if rest.HasChanges() {
		changes = append(changes, fmt.Sprintf("other changes: %+v", rest))
	}
	slices.Sort(changes)
	return changes
}

// testFailureDiagnostics tests handling of failing migrations
func testFailureDiagnostics(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	// Use the failing migrations set
	migrationsFS, err := GetMigrationsFS(fixtures, conn, "failing")
	if err != nil {
		return fmt.Errorf("failed to get failing migrations filesystem: %w", err)
	}

	helper := NewDatabaseHelper(conn)

	// Try to apply migrations - this should fail
	err = helper.ApplyMigrations(ctx, migrationsFS)
	if err == nil {
		return fmt.Errorf("expected migration to fail, but it succeeded")
	}

	message := strings.ToLower(err.Error())
	if !strings.Contains(message, "migration 2") || !strings.Contains(message, "invalid_type_that_does_not_exist") && !strings.Contains(message, "nonexistent_table") && !strings.Contains(message, "foreign key") {
		return fmt.Errorf("expected migration 2 to report its invalid type or foreign key: %w", err)
	}
	var state string
	if scanErr := conn.QueryRowContext(ctx, "SELECT state FROM schema_migrations WHERE version = 2").Scan(&state); scanErr != nil {
		return fmt.Errorf("read failed migration 2: %w", scanErr)
	}
	if state != "failed" {
		return fmt.Errorf("migration 2 has state %q, want failed", state)
	}

	// Check that we can still query the database state
	version, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("should be able to query version even after failure: %w", err)
	}

	if version != 1 {
		return fmt.Errorf("unexpected version after failure: %d", version)
	}

	return nil
}

// testIdempotencyReapply tests re-applying already applied migrations
func testIdempotencyReapply(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	helper := NewDatabaseHelper(conn)

	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	// Apply migrations first time
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations first time: %w", err)
	}

	// Get version after first application
	version1, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to get version after first application: %w", err)
	}

	// Apply migrations second time - should be idempotent
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations second time: %w", err)
	}

	// Get version after second application
	version2, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to get version after second application: %w", err)
	}

	// Versions should be the same
	if version1 != version2 {
		return fmt.Errorf("versions should be the same after idempotent application: %d vs %d", version1, version2)
	}

	return nil
}

// testIdempotencyUpToDate tests running migrate up when already up-to-date
func testIdempotencyUpToDate(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	helper := NewDatabaseHelper(conn)

	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	// Apply all migrations
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations: %w", err)
	}

	mig, err := migrator.NewFSMigrator(conn, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to create migrator: %w", err)
	}

	// Check status - should have no pending changes
	status, err := mig.GetMigrationStatus(ctx)
	if err != nil {
		return fmt.Errorf("failed to get migration status: %w", err)
	}

	if status.HasPendingChanges {
		return fmt.Errorf("should not have pending changes after applying all migrations")
	}

	if len(status.PendingMigrations) != 0 {
		return fmt.Errorf("should have no pending migrations, got %d", len(status.PendingMigrations))
	}

	// Try to apply again - should be no-op
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations when up-to-date: %w", err)
	}

	return nil
}

// testParallelMigrateSmoke runs the same migrations in two runners at once. On
// an engine where Ptah takes a migration lock, the second runner waits and then
// finds nothing to do, so neither may fail. Without a lock one of them can lose
// the race, and the final version is what counts.
func testParallelMigrateSmoke(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	// Create two separate connections for parallel execution
	conn1, err := dbschema.ConnectToDatabase(ctx, conn.Info().URL)
	if err != nil {
		return fmt.Errorf("failed to create first connection: %w", err)
	}
	defer func() {
		if cerr := conn1.Close(); cerr != nil {
			slog.Warn("failed to close first parallel connection", "error", cerr)
		}
	}()

	conn2, err := dbschema.ConnectToDatabase(ctx, conn.Info().URL)
	if err != nil {
		return fmt.Errorf("failed to create second connection: %w", err)
	}
	defer func() {
		if cerr := conn2.Close(); cerr != nil {
			slog.Warn("failed to close second parallel connection", "error", cerr)
		}
	}()

	// Use channels to collect results from goroutines (race-safe)
	const numParallelMigrations = 2
	errChan := make(chan error, numParallelMigrations)

	// Launch two parallel migrations
	for _, connection := range []*dbschema.DatabaseConnection{conn1, conn2} {
		go migrationWorker(errChan, func() error {
			m, err := migrator.NewFSMigrator(connection, migrationsFS)
			if err != nil {
				return err
			}
			return m.MigrateUp(ctx)
		})
	}
	err1 := <-errChan
	err2 := <-errChan

	if err := errors.Join(err1, err2); err != nil && dblock.Supported(conn.Info().Dialect) {
		return fmt.Errorf("a runner failed although the migration lock serializes them: %w", err)
	}
	if failure := workerFailure(err1, err2); failure != nil {
		return failure
	}

	// Verify final state is correct
	helper := NewDatabaseHelper(conn)
	version, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to get final version: %w", err)
	}

	if version != 3 {
		return fmt.Errorf("expected final version 3, got %d", version)
	}

	return nil
}

// testPartialFailureRecovery tests handling of partial migration failures
func testPartialFailureRecovery(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	// Use the partial failure migrations set
	migrationsFS, err := GetMigrationsFS(fixtures, conn, "partial_failure")
	if err != nil {
		return fmt.Errorf("failed to get partial failure migrations filesystem: %w", err)
	}

	helper := NewDatabaseHelper(conn)

	// Try to apply migrations - should fail partway through
	err = helper.ApplyMigrations(ctx, migrationsFS)
	if err == nil {
		return fmt.Errorf("expected migration to fail, but it succeeded")
	}

	mig, err := migrator.NewFSMigrator(conn, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to create migrator after partial failure: %w", err)
	}
	status, err := mig.GetMigrationStatus(ctx)
	if err != nil {
		return fmt.Errorf("failed to get migration status after partial failure: %w", err)
	}
	if status.DirtyRevision == nil {
		return fmt.Errorf("expected dirty migration revision after partial failure")
	}
	if status.DirtyRevision.Version != 3 {
		return fmt.Errorf("expected dirty migration version 3, got %d", status.DirtyRevision.Version)
	}
	if status.DirtyRevision.Total < 2 {
		return fmt.Errorf("expected dirty migration to record multi-statement progress, got total=%d", status.DirtyRevision.Total)
	}

	err = helper.ApplyMigrations(ctx, migrationsFS)
	if err == nil {
		return fmt.Errorf("expected retry to fail while dirty migration state exists")
	}
	if !migrator.IsDirtyMigration(err) {
		return fmt.Errorf("expected dirty migration error on retry, got %w", err)
	}

	// Check what was applied before failure.
	version, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("should be able to query version after partial failure: %w", err)
	}

	if version != 2 {
		return fmt.Errorf("expected completed migration version 2 after failure, got %d", version)
	}

	// Verify we can still interact with the database
	exists, err := helper.TableExists(ctx, "users")
	if err != nil {
		return fmt.Errorf("should be able to check table existence after partial failure: %w", err)
	}

	if !exists {
		return fmt.Errorf("users table should exist after partial failure")
	}

	return nil
}

// testMigrationGeneratorValidation tests the migration generator with forward and rollback migrations
// This test validates the correctness of migration generation and application using the ptah/migration/generator module.
// It ensures that the resulting database schema is consistent with goschema, and that schemadiff reports no differences.
func testMigrationGeneratorValidation(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fixtures fs.FS,
	recorder *StepRecorder,
	cleanup databaseCleanupFunc,
) error {
	// Create versioned entity manager
	vem, err := NewVersionedEntityManager(fixtures)
	if err != nil {
		return fmt.Errorf("failed to create versioned entity manager: %w", err)
	}
	defer vem.Cleanup()

	migrationsDir, err := os.MkdirTemp("", "ptah_integration_test_migrations_*")
	if err != nil {
		return fmt.Errorf("failed to create migrations directory: %w", err)
	}
	defer os.RemoveAll(migrationsDir)
	migrationsFs := os.DirFS(migrationsDir)
	dh := NewDatabaseHelper(conn)

	err = recorder.RecordStep("1.1 Initial Migration", "Apply migrations from 000-initial", func() error {
		// Step 1: Initial Migration (000-initial)
		if err := vem.LoadEntityVersion("000-initial"); err != nil {
			return err
		}

		_, err := generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
			Runtime:       vem.runtime,
			GoEntitiesDir: vem.GetEntitiesDir(),
			DBConn:        conn,
			OutputDir:     migrationsDir,
		})
		if err != nil {
			return err
		}
		if err := dh.MigrateUp(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("1.2 Validate Initial Migration", "Validate schema consistency after initial migration", func() error {
		// Validate Step 1: Database schema matches goschema output for 000-initial
		if err := validateSchemaConsistency(ctx, conn, vem, "000-initial"); err != nil {
			return fmt.Errorf("step 1 validation failed: %w", err)
		}
		return err
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("1.3 Reject Populated Schema As Empty", "Verify empty-schema validation fails while tables exist", func() error {
		if err := validateEmptySchema(ctx, conn); err == nil {
			return errors.New("empty-schema validation accepted a populated schema")
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("2.1 Add Fields Migration", "Apply migrations from 001-add-fields", func() error {
		// Step 2: Add Fields (001-add-fields)
		if err := vem.LoadEntityVersion("001-add-fields"); err != nil {
			return err
		}

		_, err = generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
			Runtime:       vem.runtime,
			GoEntitiesDir: vem.GetEntitiesDir(),
			DBConn:        conn,
			OutputDir:     migrationsDir,
		})
		if err != nil {
			return err
		}
		if err := dh.MigrateUp(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("2.2 Validate Add Fields Migration", "Validate schema consistency after add fields migration", func() error {
		// Validate Step 2: Database schema matches goschema output for 001-add-fields
		if err := validateSchemaConsistency(ctx, conn, vem, "001-add-fields"); err != nil {
			return fmt.Errorf("step 2 validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("3.1 Add Posts Migration", "Apply migrations from 002-add-posts", func() error {
		// Step 3: Add Posts (002-add-posts)
		if err := vem.LoadEntityVersion("002-add-posts"); err != nil {
			return err
		}
		_, err = generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
			Runtime:       vem.runtime,
			GoEntitiesDir: vem.GetEntitiesDir(),
			DBConn:        conn,
			OutputDir:     migrationsDir,
		})
		if err != nil {
			return err
		}
		if err := dh.MigrateUp(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("3.2 Validate Add Posts Migration", "Validate schema consistency after add posts migration", func() error {
		// Validate Step 3: Database schema matches goschema output for 002-add-posts
		if err := validateSchemaConsistency(ctx, conn, vem, "002-add-posts"); err != nil {
			return fmt.Errorf("step 3 validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("4.1 Rollback to Add Fields", "Rollback to step 2 (001-add-fields)", func() error {
		// Step 4: Rollback to Step 2 (001-add-fields)
		if err := dh.MigrateDown(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("4.2 Validate Rollback to Add Fields", "Validate schema consistency after rollback to add fields", func() error {
		// Validate Step 4: Database schema matches goschema output for 001-add-fields
		if err := vem.LoadEntityVersion("001-add-fields"); err != nil {
			return err
		}
		if err := validateSchemaConsistency(ctx, conn, vem, "001-add-fields"); err != nil {
			return fmt.Errorf("step 4 validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("5.1 Rollback to Initial", "Rollback to step 1 (000-initial)", func() error {
		// Step 5: Rollback to Step 1 (000-initial)
		if err := dh.MigrateDown(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("5.2 Validate Rollback to Initial", "Validate schema consistency after rollback to initial", func() error {
		// Validate Step 5: Database schema matches goschema output for 000-initial
		if err := vem.LoadEntityVersion("000-initial"); err != nil {
			return err
		}
		if err := validateSchemaConsistency(ctx, conn, vem, "000-initial"); err != nil {
			return fmt.Errorf("step 5 validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("6.1 Rollback to Empty State", "Rollback to empty database state", func() error {
		// Step 6: Rollback to Empty State
		if err := dh.MigrateDown(ctx, migrationsFs); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("6.2 Validate Empty State", "Validate that database schema is empty", func() error {
		// Validate Step 6: Database schema is empty
		if err := validateEmptySchema(ctx, conn); err != nil {
			return fmt.Errorf("step 6 validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("7.1 Apply All Migrations at Once", "Apply all 3 migrations sequentially from empty state", func() error {
		// Step 7: Apply all migrations at once
		if err := dh.MigrateUp(ctx, migrationsFs); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("7.2 Validate Final State", "Validate schema consistency after applying all migrations", func() error {
		// Validate final state: Database schema matches goschema output for 002-add-posts
		if err := validateSchemaConsistency(ctx, conn, vem, "002-add-posts"); err != nil {
			return fmt.Errorf("final state validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("7.3 Drop Schema", "Drop all tables to clean up", func() error {
		// Step 7.3: Drop the schema to clean up
		if err := cleanup(ctx); err != nil {
			return fmt.Errorf("failed to drop schema: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	err = recorder.RecordStep("7.4 Validate Clean State", "Validate that database is clean after dropping schema", func() error {
		// Validate clean state: Database schema is empty
		if err := validateEmptySchema(ctx, conn); err != nil {
			return fmt.Errorf("clean state validation failed: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// validateSchemaConsistency validates that the database schema matches the goschema output for a given version
// and that schemadiff reports no differences
func validateSchemaConsistency(ctx context.Context, conn *dbschema.DatabaseConnection, vem *VersionedEntityManager, versionDir string) error {
	// Load entities for the specified version
	if err := vem.LoadEntityVersion(versionDir); err != nil {
		return fmt.Errorf("failed to load entity version %s: %w", versionDir, err)
	}

	// Generate expected schema from entities
	expectedSchema, err := vem.GenerateSchemaFromEntities()
	if err != nil {
		return fmt.Errorf("failed to generate schema from entities: %w", err)
	}

	// Read actual database schema
	return compareLiveSchema(ctx, conn, vem, versionDir, expectedSchema)
}

func compareLiveSchema(ctx context.Context, conn *dbschema.DatabaseConnection, vem *VersionedEntityManager, versionDir string, expectedSchema *schemamodel.Database) error {
	actualSchema, err := conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return fmt.Errorf("failed to read database schema: %w", err)
	}

	diff, err := schemadiff.CompareWithDatabase(
		ctx,
		conn,
		expectedSchema,
		actualSchema,
		nil, vem.runtime,
	)
	if err != nil {
		return fmt.Errorf("failed to compare schemas for version %s: %w", versionDir, err)
	}

	// Check if there are any differences
	if hasSchemaChanges(diff) {
		return fmt.Errorf("schema differences detected for version %s: %+v", versionDir, diff)
	}

	return nil
}

// validateEmptySchema validates that the database schema is empty (no tables)
func validateEmptySchema(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	// Read current schema
	schema, err := conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return fmt.Errorf("failed to read database schema: %w", err)
	}

	// Check that there are no tables
	if len(schema.Tables) > 0 {
		return fmt.Errorf("expected empty schema but found %d tables", len(schema.Tables))
	}

	return nil
}

// hasSchemaChanges checks if a SchemaDiff contains any changes
func hasSchemaChanges(diff *difftypes.SchemaDiff) bool {
	return diff.HasChanges()
}
