package integrationharness

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// testTimestampVerification tests that applied_at timestamps are stored correctly
func testTimestampVerification(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	helper := NewDatabaseHelper(conn)

	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	// Apply migrations
	before := time.Now().UTC()
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations: %w", err)
	}

	// Query the schema_migrations table directly (it's excluded from schema introspection)
	// Check that the table exists and has the expected structure
	after := time.Now().UTC()
	// The database and the runner may have different clocks. Compare every
	// row, including drivers that return timestamps as text.
	const skew = 30 * time.Second
	var total, valid int
	query := sqlutil.Rebind(conn.Info().Dialect, "SELECT COUNT(*), COUNT(CASE WHEN version > 0 AND description <> '' AND applied_at BETWEEN ? AND ? THEN 1 END) FROM schema_migrations")
	if err := conn.QueryRowContext(ctx, query, before.Add(-skew), after.Add(skew)).Scan(&total, &valid); err != nil {
		return fmt.Errorf("read migration timestamps: %w", err)
	}
	if total != 3 || valid != total {
		return fmt.Errorf("%d of %d migration records have a positive version, description and applied_at in the run window %s to %s (tolerance %s), want 3", valid, total, before, after, skew)
	}
	return nil
}

// testManualPatchDetection changes the database by hand and checks that the
// comparison with the entities reports that change and nothing else.
func testManualPatchDetection(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	vem, err := NewVersionedEntityManager(fixtures)
	if err != nil {
		return fmt.Errorf("failed to create versioned entity manager: %w", err)
	}
	defer vem.Cleanup()
	if err := vem.MigrateToVersion(ctx, conn, "000-initial", "Create initial tables"); err != nil {
		return err
	}
	manualSQL := "ALTER TABLE users ADD COLUMN manual_column VARCHAR(255)"
	if err := NewDatabaseHelper(conn).ExecuteSQL(ctx, manualSQL); err != nil {
		return fmt.Errorf("failed to execute manual SQL: %w", err)
	}
	return expectSchemaDiff(ctx, conn, vem, "000-initial", "users: column manual_column removed")
}

// MySQL server error numbers for a statement the account is not permitted to
// issue.
//
//   - 1227 ER_SPECIFIC_ACCESS_DENIED_ERROR: "Access denied; you need (at least
//     one of) the CREATE USER privilege(s) for this operation", which is what
//     an ordinary application account gets for CREATE USER.
//   - 1044 ER_DBACCESS_DENIED_ERROR and 1142 ER_TABLEACCESS_DENIED_ERROR, the
//     database- and table-level refusals a GRANT draws without GRANT OPTION.
const (
	errSpecificAccessDenied = 1227
	errGrantDatabaseDenied  = 1044
	errGrantTableDenied     = 1142
)

// isMySQLPrivilegeRefusal reports whether the server refused the statement for
// want of a privilege, rather than failing it for any other reason.
//
// Asked of the server by error number: the message names the privilege, and
// its wording differs between MySQL and MariaDB and across their versions, so
// matching text would make this brittle in exactly the setups it has to read.
func isMySQLPrivilegeRefusal(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	switch mysqlErr.Number {
	case errSpecificAccessDenied, errGrantDatabaseDenied, errGrantTableDenied:
		return true
	default:
		return false
	}
}

// restrictedAccount is a new account that may read the tables of the scenario
// database and change nothing, connected to it.
type restrictedAccount struct {
	conn *dbschema.DatabaseConnection
	drop func()
}

// restrictedMySQLAccount creates the account on MySQL or MariaDB.
func restrictedMySQLAccount(ctx context.Context, conn *dbschema.DatabaseConnection, dialect string) (restrictedAccount, error) {
	// MySQL caps a user name at 32 characters and refuses a longer one with
	// ER_WRONG_STRING_LENGTH, so the suffix is seconds rather than the
	// nanoseconds every other name in this suite uses.
	account := fmt.Sprintf("ptah_restricted_%d", time.Now().Unix())

	if _, err := conn.ExecContext(ctx, fmt.Sprintf(
		"CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", account, restrictedPassword)); err != nil {
		// The suite connects as an ordinary application account on purpose --
		// it is checking that Ptah works without administrative rights -- so a
		// refusal here is the harness working as designed, and the scenario
		// has no question left to ask. Granting the account CREATE USER would
		// answer it at the cost of the premise; skipping keeps both.
		if isMySQLPrivilegeRefusal(err) {
			return restrictedAccount{}, fmt.Errorf(
				"%w: creating a restricted %s account needs the CREATE USER privilege, "+
					"which this connection does not hold: %w",
				ErrPreconditionUnavailable, dialect, err)
		}
		return restrictedAccount{}, fmt.Errorf("create restricted %s account: %w", dialect, err)
	}
	drop := func() {
		_, _ = conn.ExecContext(ctx, fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", account))
	}
	// Ptah asks for TRIGGER before it runs a migration in a transaction, because
	// a hidden trigger could write outside it. With the right in place the
	// migration reaches the server.
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(
		"GRANT SELECT, TRIGGER ON %s.* TO '%s'@'%%'", quoteMySQLDatabaseName(conn.Info().Schema), account)); err != nil {
		drop()
		if isMySQLPrivilegeRefusal(err) {
			return restrictedAccount{}, fmt.Errorf(
				"%w: granting the restricted %s account its own schema needs GRANT OPTION, "+
					"which this connection does not hold: %w",
				ErrPreconditionUnavailable, dialect, err)
		}
		return restrictedAccount{}, fmt.Errorf("grant the restricted %s account its own schema: %w", dialect, err)
	}
	return connectRestricted(ctx, restrictedURL(conn.Info().URL, account), drop)
}

// restrictedPostgresAccount creates the account on PostgreSQL. It owns no
// table, and it may not create one in the schema of the scenario.
func restrictedPostgresAccount(ctx context.Context, conn *dbschema.DatabaseConnection) (restrictedAccount, error) {
	account := fmt.Sprintf("ptah_restricted_%d", time.Now().UnixNano())
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(
		"CREATE ROLE %s LOGIN PASSWORD '%s'", account, restrictedPassword)); err != nil {
		if isPostgresPrivilegeRefusal(err) {
			return restrictedAccount{}, fmt.Errorf(
				"%w: creating a restricted PostgreSQL account needs CREATEROLE, which this connection does not hold: %w",
				ErrPreconditionUnavailable, err)
		}
		return restrictedAccount{}, fmt.Errorf("create restricted PostgreSQL account: %w", err)
	}
	drop := func() {
		_, _ = conn.ExecContext(ctx, "DROP OWNED BY "+account)
		_, _ = conn.ExecContext(ctx, "DROP ROLE IF EXISTS "+account)
	}
	if _, err := conn.ExecContext(ctx, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO "+account); err != nil {
		drop()
		return restrictedAccount{}, fmt.Errorf("grant the restricted PostgreSQL account its tables: %w", err)
	}
	return connectRestricted(ctx, restrictedURL(conn.Info().URL, account), drop)
}

const restrictedPassword = "ptah_restricted_password"

func connectRestricted(ctx context.Context, url string, drop func()) (restrictedAccount, error) {
	conn, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		drop()
		return restrictedAccount{}, fmt.Errorf("connect as the restricted account: %w", err)
	}
	return restrictedAccount{conn: conn, drop: func() {
		dbschema.CloseAndWarn(conn)
		drop()
	}}, nil
}

// isPostgresPrivilegeRefusal reports whether the server answered with SQLSTATE
// 42501, insufficient_privilege.
func isPostgresPrivilegeRefusal(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42501"
}

// quoteMySQLDatabaseName wraps a database name in backticks for a GRANT.
func quoteMySQLDatabaseName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// restrictedURL swaps the account in a URL, keeping the host, port and database
// the scenario is already pointed at.
func restrictedURL(dbURL, account string) string {
	scheme, rest, _ := strings.Cut(dbURL, "://")
	_, tail, found := strings.Cut(rest, "@")
	if !found {
		tail = rest
	}
	return fmt.Sprintf("%s://%s:%s@%s", scheme, account, restrictedPassword, tail)
}

// testPermissionRestrictions runs a migration under an account that may only
// read the tables, and checks the refusal Ptah reports and that the table and
// the migration history stay as they were.
//
// MySQL and MariaDB refuse the write to the history. On PostgreSQL Ptah itself
// refuses before that, because the history table belongs to another account.
func testPermissionRestrictions(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error {
	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}
	if err := NewDatabaseHelper(conn).ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations: %w", err)
	}

	var restricted restrictedAccount
	refused := refusesForeignHistory
	switch dialect := platform.NormalizeDialect(conn.Info().Dialect); dialect {
	case platform.Postgres:
		restricted, err = restrictedPostgresAccount(ctx, conn)
	case platform.MySQL, platform.MariaDB:
		refused = isMySQLPrivilegeRefusal
		restricted, err = restrictedMySQLAccount(ctx, conn, dialect)
	default:
		return notApplicable("Restricted accounts are created on PostgreSQL, MySQL and MariaDB")
	}
	if err != nil {
		return err
	}
	defer restricted.drop()

	migration := migrator.CreateMigrationFromSQL(4, "Change a table without the right to",
		"ALTER TABLE users ADD COLUMN restricted_column VARCHAR(10);",
		"ALTER TABLE users DROP COLUMN restricted_column;")
	err = migrator.NewMigrator(restricted.conn, migrator.NewRegisteredMigrationProvider(migration)).MigrateUp(ctx)
	if !refused(err) {
		return fmt.Errorf("a migration of a read-only account ended with %w, want a refusal for its missing rights", cmp.Or(err, errors.New("no error")))
	}

	exists, err := columnExists(ctx, conn, "users", "restricted_column")
	if err != nil {
		return err
	}
	if exists {
		return errors.New("the refused migration changed the table")
	}
	version, err := getCurrentMigrationVersion(ctx, conn)
	if err != nil {
		return fmt.Errorf("failed to get current version: %w", err)
	}
	if version != 3 {
		return fmt.Errorf("expected version 3 after the refused migration, got %d", version)
	}
	return nil
}

// refusesForeignHistory reports whether Ptah refused a history table that
// another account owns.
func refusesForeignHistory(err error) bool {
	return err != nil && strings.Contains(err.Error(), `refusing to use metadata table "public"."schema_migrations": it is owned by`)
}

// columnExists reports whether a read of the database finds the column.
func columnExists(ctx context.Context, conn *dbschema.DatabaseConnection, tableName, columnName string) (bool, error) {
	schema, err := conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to read database schema: %w", err)
	}
	for _, table := range schema.Tables {
		if table.Name == tableName && slices.ContainsFunc(table.Columns, func(column catalog.Column) bool { return column.Name == columnName }) {
			return true, nil
		}
	}
	return false, nil
}

// testCleanupSupport tests dropping all tables and re-running migrations
func testCleanupSupport(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fixtures fs.FS,
	_ *StepRecorder,
	cleanup databaseCleanupFunc,
) error {
	helper := NewDatabaseHelper(conn)

	migrationsFS, err := GetMigrationsFS(fixtures, conn, "basic")
	if err != nil {
		return fmt.Errorf("failed to get migrations filesystem: %w", err)
	}

	// Apply migrations first
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations initially: %w", err)
	}

	// Verify tables exist
	exists, err := helper.TableExists(ctx, "users")
	if err != nil {
		return fmt.Errorf("failed to check if users table exists: %w", err)
	}
	if !exists {
		return fmt.Errorf("users table should exist after initial migration")
	}

	// Drop all tables (cleanup)
	if err := cleanup(ctx); err != nil {
		return fmt.Errorf("failed to drop all tables: %w", err)
	}

	// Verify tables no longer exist
	exists, err = helper.TableExists(ctx, "users")
	if err != nil {
		return fmt.Errorf("failed to check if users table exists after cleanup: %w", err)
	}
	if exists {
		return fmt.Errorf("users table should not exist after cleanup")
	}

	// Re-run migrations from empty state
	if err := helper.ApplyMigrations(ctx, migrationsFS); err != nil {
		return fmt.Errorf("failed to apply migrations after cleanup: %w", err)
	}

	// Verify tables exist again
	exists, err = helper.TableExists(ctx, "users")
	if err != nil {
		return fmt.Errorf("failed to check if users table exists after re-migration: %w", err)
	}
	if !exists {
		return fmt.Errorf("users table should exist after re-migration")
	}

	// Verify final version is correct
	version, err := helper.GetCurrentVersion(ctx, migrationsFS)
	if err != nil {
		return fmt.Errorf("failed to get final version: %w", err)
	}

	if version != 3 {
		return fmt.Errorf("expected final version 3, got %d", version)
	}

	return nil
}
