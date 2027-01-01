package integrationharness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"ptah.run/core/goschema"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/integrationfixture"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/testsummary"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestStep represents a single step within a test scenario
type TestStep struct {
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Success     bool          `json:"success"`
	Duration    time.Duration `json:"duration"`
	Error       string        `json:"error,omitempty"`
}

// TestResult represents the result of a single test scenario
type TestResult struct {
	Name        string        `json:"name"`
	Database    string        `json:"database"`
	Success     bool          `json:"success"`
	Skipped     bool          `json:"skipped"`
	Duration    time.Duration `json:"duration"`
	Error       string        `json:"error,omitempty"`
	SkipReason  string        `json:"skip_reason,omitempty"`
	Description string        `json:"description"`
	Steps       []TestStep    `json:"steps,omitempty"`
}

// TestReport represents the complete test report
type TestReport struct {
	StartTime    time.Time    `json:"start_time"`
	EndTime      time.Time    `json:"end_time"`
	TotalTests   int          `json:"total_tests"`
	PassedTests  int          `json:"passed_tests"`
	FailedTests  int          `json:"failed_tests"`
	SkippedTests int          `json:"skipped_tests"`
	Results      []TestResult `json:"results"`
	Summary      string       `json:"summary"`
}

// StepRecorder allows test functions to record individual steps
type StepRecorder struct {
	steps []TestStep
	mu    sync.Mutex
}

// RecordStep records a step in the test execution
func (sr *StepRecorder) RecordStep(name, description string, fn func() error) error {
	start := time.Now()
	step := TestStep{
		Name:        name,
		Description: description,
	}

	err := fn()
	step.Duration = time.Since(start)

	if err != nil {
		step.Success = false
		step.Error = err.Error()
	} else {
		step.Success = true
	}

	sr.mu.Lock()
	sr.steps = append(sr.steps, step)
	sr.mu.Unlock()

	return err
}

// GetSteps returns all recorded steps
func (sr *StepRecorder) GetSteps() []TestStep {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return append([]TestStep(nil), sr.steps...)
}

// TestScenario represents a single test scenario
type TestScenario struct {
	// Timeout covers connection setup, cleanup and scenario execution. Zero selects five minutes.
	Timeout     time.Duration
	Name        string
	Description string
	TestFunc    func(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS) error
	// Optional enhanced test function that supports step recording
	EnhancedTestFunc func(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS, recorder *StepRecorder) error
	cleanupTestFunc  func(
		ctx context.Context,
		conn *dbschema.DatabaseConnection,
		fixtures fs.FS,
		recorder *StepRecorder,
		cleanup databaseCleanupFunc,
	) error
	// ClickHouseCompatible opts a scenario in to running against a live
	// ClickHouse connection. Default false because most existing scenarios
	// exercise features ClickHouse cannot meaningfully support (functions,
	// RLS, policies, roles, global enums, foreign keys, UNIQUE constraints,
	// ALTER COLUMN TYPE round-trips, etc.). Setting this to true is an
	// explicit opt-in that the scenario authors have verified works on
	// ClickHouse end-to-end. The runner skips non-opted-in scenarios on
	// ClickHouse with a single recorded "Skip" step rather than running
	// them and producing confusing failures.
	ClickHouseCompatible bool
	// PostgresDistributedCompatible opts a scenario in to running against
	// PostgreSQL-family distributed-SQL targets. Default false because many
	// existing scenarios exercise PostgreSQL features outside the common
	// distributed-SQL subset (functions, RLS, roles, XML, and concurrent
	// index policy).
	PostgresDistributedCompatible bool
	// SQLServerCompatible opts a scenario in to running against SQL Server.
	// Default false because most legacy scenarios use PostgreSQL/MySQL syntax
	// or schema-evolution surfaces that SQL Server support has not yet made
	// portable. Opted-in scenarios must be verified against the T-SQL renderer,
	// migrator, and reader end to end.
	SQLServerCompatible bool
}

// IsRunnable reports whether the scenario has an executable test function.
func (s TestScenario) IsRunnable() bool {
	return s.TestFunc != nil || s.RecordsSteps()
}

// RecordsSteps reports whether the runner supplies a step recorder to this scenario.
func (s TestScenario) RecordsSteps() bool {
	return s.EnhancedTestFunc != nil || s.cleanupTestFunc != nil
}

// TestRunner manages and executes integration tests
type TestRunner struct {
	scenarios []TestScenario
	databases map[string]databaseTarget
	fixtures  fs.FS
	report    *TestReport
	mu        sync.Mutex
}

type databaseTarget struct {
	connectionURL string
	cleanupURL    string
}

type databaseCleanupFunc func(context.Context) error

// NewTestRunner creates a new test runner
func NewTestRunner(fixtures fs.FS) *TestRunner {
	return &TestRunner{
		scenarios: make([]TestScenario, 0),
		databases: make(map[string]databaseTarget),
		fixtures:  fixtures,
		report: &TestReport{
			Results: make([]TestResult, 0),
		},
	}
}

// AddDatabase adds a database connection used for both scenarios and cleanup.
func (tr *TestRunner) AddDatabase(name, connectionURL string) {
	tr.databases[name] = databaseTarget{
		connectionURL: connectionURL,
		cleanupURL:    connectionURL,
	}
}

// AddDatabaseWithCleanup adds separate scenario and cleanup credentials for
// the same database. The cleanup URL may grant broader destructive privileges,
// but it must not address a different database realm.
func (tr *TestRunner) AddDatabaseWithCleanup(name, connectionURL, cleanupURL string) error {
	sameDatabase, err := atlasurl.SameDatabaseEndpoint(connectionURL, cleanupURL)
	if err != nil {
		return fmt.Errorf("validate %s cleanup database URL: %w", name, err)
	}
	if !sameDatabase {
		return fmt.Errorf("%s cleanup URL must address the scenario database", name)
	}
	tr.databases[name] = databaseTarget{
		connectionURL: connectionURL,
		cleanupURL:    cleanupURL,
	}
	return nil
}

// AddScenario adds a test scenario
func (tr *TestRunner) AddScenario(scenario TestScenario) {
	tr.scenarios = append(tr.scenarios, scenario)
}

// RunAll executes all test scenarios against all databases
func (tr *TestRunner) RunAll(ctx context.Context) error {
	tr.report.StartTime = time.Now()

	for _, dbName := range slices.Sorted(maps.Keys(tr.databases)) {
		target := tr.databases[dbName]
		var unavailable string
		for _, scenario := range tr.scenarios {
			var result TestResult
			if unavailable != "" {
				result = TestResult{
					Name: scenario.Name + "_" + dbName, Database: dbName, Description: scenario.Description,
					Error: fmt.Sprintf("cannot run %s on %s: %s", scenario.Name, dbName, unavailable),
				}
			} else {
				var stillRunning bool
				result, stillRunning = tr.runWithDeadline(ctx, scenario, dbName, target)
				if stillRunning {
					unavailable = fmt.Sprintf("scenario %s did not stop by its deadline, so the database is unavailable", scenario.Name)
				}
			}
			tr.mu.Lock()
			tr.report.Results = append(tr.report.Results, result)
			tr.report.TotalTests++
			switch {
			case result.Skipped:
				tr.report.SkippedTests++
			case result.Success:
				tr.report.PassedTests++
			default:
				tr.report.FailedTests++
			}
			tr.mu.Unlock()
		}
	}

	tr.report.EndTime = time.Now()
	tr.report.Summary = testsummary.Format(
		tr.report.StartTime,
		tr.report.EndTime,
		tr.report.PassedTests,
		tr.report.FailedTests,
		tr.report.SkippedTests,
	)

	return nil
}

func (tr *TestRunner) runWithDeadline(parent context.Context, scenario TestScenario, dbName string, target databaseTarget) (TestResult, bool) {
	fmt.Printf("Starting scenario %s on %s\n", scenario.Name, dbName)
	limit := scenario.Timeout
	if limit <= 0 {
		limit = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	start := time.Now()
	// A blocked driver may ignore cancellation. Its worker owns the connection
	// until it returns, and the buffered send cannot block after a timeout.
	done := make(chan TestResult, 1)
	go func() { done <- tr.runSingleTest(ctx, scenario, dbName, target) }()
	// A worker can ignore cancellation or remain in connection cleanup.
	// Reuse the target only after receiving its result, which follows Close.
	var stillRunning bool
	select {
	case result := <-done:
		if ctx.Err() == nil {
			return result, false
		}
	case <-ctx.Done():
		select {
		case <-done:
		default:
			stillRunning = true
		}
	}
	return TestResult{
		Name: scenario.Name + "_" + dbName, Database: dbName, Description: scenario.Description,
		Duration: time.Since(start), Error: fmt.Sprintf("scenario %s on %s: %v", scenario.Name, dbName, ctx.Err()),
	}, stillRunning
}

var errScenarioPanic = errors.New("scenario panic")

func panicError(value any) error {
	return fmt.Errorf("%w: %v\n%s", errScenarioPanic, value, debug.Stack())
}

// A panic in either worker must fail the scenario even when its peer succeeds.
func migrationWorker(done chan<- error, run func() error) {
	defer func() {
		if value := recover(); value != nil {
			done <- panicError(value)
		}
	}()
	done <- run()
}

func workerFailure(first, second error) error {
	if errors.Is(first, errScenarioPanic) || errors.Is(second, errScenarioPanic) || (first != nil && second != nil) {
		return errors.Join(first, second)
	}
	return nil
}

// runSingleTest executes a single test scenario against a specific database.
//
// The return value is named so the deferred Close handler can promote a
// connection-close failure into a test failure when the scenario itself
// succeeded — otherwise the close error would be silently lost.
func (tr *TestRunner) runSingleTest(
	ctx context.Context,
	scenario TestScenario,
	dbName string,
	target databaseTarget,
) (result TestResult) {
	start := time.Now()

	result = TestResult{
		Name:        fmt.Sprintf("%s_%s", scenario.Name, dbName),
		Database:    dbName,
		Description: scenario.Description,
	}

	// Connect to database
	defer func() {
		if value := recover(); value != nil {
			result.Error = panicError(value).Error()
			result.Success = false
			result.Skipped = false
			result.SkipReason = ""
			result.Duration = time.Since(start)
		}
	}()
	conn, err := dbschema.ConnectToDatabase(ctx, target.connectionURL)
	if err != nil {
		result.Success = false
		result.Error = fmt.Sprintf("Failed to connect to database: %v", err)
		result.Duration = time.Since(start)
		return result
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil && result.Success {
			result.Success = false
			result.Error = fmt.Sprintf("Failed to close database connection: %v", cerr)
		}
	}()

	// Gate ClickHouse runs BEFORE touching the database. Most existing
	// scenarios exercise features ClickHouse cannot support (functions, RLS,
	// policies, roles, global enums, foreign keys, UNIQUE constraints,
	// ALTER COLUMN TYPE round-trips), so running them against a live
	// ClickHouse server produces confusing failures rather than signal.
	// Skipping before cleanDatabase avoids issuing a DropAllTables per skip.
	if conn.Info().Dialect == "clickhouse" && !scenario.ClickHouseCompatible {
		recorder := &StepRecorder{}
		_ = recorder.RecordStep(
			"Skip Non-ClickHouse-Compatible Scenario",
			"Scenario has not opted in via ClickHouseCompatible; skipping on ClickHouse",
			func() error { return nil },
		)
		result.Skipped = true
		result.SkipReason = "Scenario has not opted in via ClickHouseCompatible; skipping on ClickHouse"
		result.Steps = recorder.GetSteps()
		result.Duration = time.Since(start)
		return result
	}
	if isPostgresDistributedSQL(conn.Info().Dialect) && !scenario.PostgresDistributedCompatible {
		recorder := &StepRecorder{}
		_ = recorder.RecordStep(
			"Skip Non-Distributed-SQL-Compatible Scenario",
			"Scenario has not opted in via PostgresDistributedCompatible; skipping on PostgreSQL-family distributed SQL",
			func() error { return nil },
		)
		result.Skipped = true
		result.SkipReason = "Scenario has not opted in via PostgresDistributedCompatible; skipping on PostgreSQL-family distributed SQL"
		result.Steps = recorder.GetSteps()
		result.Duration = time.Since(start)
		return result
	}
	if platform.NormalizeDialect(conn.Info().Dialect) == platform.SQLServer && !scenario.SQLServerCompatible {
		recorder := &StepRecorder{}
		_ = recorder.RecordStep(
			"Skip Non-SQL-Server-Compatible Scenario",
			"Scenario has not opted in via SQLServerCompatible; skipping on SQL Server",
			func() error { return nil },
		)
		result.Skipped = true
		result.SkipReason = "Scenario has not opted in via SQLServerCompatible; skipping on SQL Server"
		result.Steps = recorder.GetSteps()
		result.Duration = time.Since(start)
		return result
	}

	// Clean database before test
	if err := tr.cleanDatabase(ctx, conn, target.cleanupURL); err != nil {
		result.Success = false
		result.Error = fmt.Sprintf("Failed to clean database: %v", err)
		result.Duration = time.Since(start)
		return result
	}

	// Create step recorder
	recorder := &StepRecorder{}

	cleanup := func(cleanupCtx context.Context) error {
		return tr.cleanDatabase(cleanupCtx, conn, target.cleanupURL)
	}

	// Run the test scenario - use cleanup-aware or enhanced functions when available.
	switch {
	case scenario.cleanupTestFunc != nil:
		err = scenario.cleanupTestFunc(ctx, conn, tr.fixtures, recorder, cleanup)
	case scenario.EnhancedTestFunc != nil:
		err = scenario.EnhancedTestFunc(ctx, conn, tr.fixtures, recorder)
	default:
		err = scenario.TestFunc(ctx, conn, tr.fixtures)
	}

	applyScenarioOutcome(&result, err)

	// Capture recorded steps when the selected scenario function supports them.
	if scenario.RecordsSteps() {
		result.Steps = recorder.GetSteps()
	}

	result.Duration = time.Since(start)
	return result
}

// applyScenarioOutcome records on result how the scenario ended.
//
// Split out from the run so the three outcomes can be checked without a live
// server: which one a given error lands in is the whole point, and the
// precondition case has to be read before the general error case, or a skip
// lands in the failure arm.
func applyScenarioOutcome(result *TestResult, err error) {
	switch {
	case errors.Is(err, ErrPreconditionUnavailable), errors.Is(err, ErrNotApplicable):
		// A scenario that could not set up its own precondition, or whose
		// question the engine does not have, has not found a defect. Reporting it as a failure is how the nightly capability
		// matrix stayed red for weeks over a privilege the suite account is not
		// meant to have (stokaro/ptah#1901).
		//
		// Success stays false, as it does for the dialect gates in the run:
		// every reader switches on Skipped first, and leaving Success false
		// also keeps the deferred close handler from turning a skip into a
		// half-failed result.
		result.Skipped = true
		result.SkipReason = err.Error()
	case err != nil:
		result.Success = false
		result.Error = err.Error()
	default:
		result.Success = true
	}
}

// ErrPreconditionUnavailable marks a scenario that cannot ask its question on
// this target, as opposed to one whose answer was wrong.
//
// The dialect gates above decide before the run, from what a scenario declares.
// This one cannot: whether the connected account may create a user is a fact
// about the account, and only the server can answer it. The suite connects as
// an ordinary application account on purpose -- `suiteURL` is ptah_user while
// the probe's own `url` is root -- so the account not having CREATE USER is the
// suite working as designed, and the scenario that needs one has nothing to
// report.
//
// Wrap rather than return it bare, so the reason travels into SkipReason and
// the report says which precondition was missing.
var ErrPreconditionUnavailable = errors.New("scenario precondition unavailable")

// ErrNotApplicable marks a scenario that is written for other engines than the
// one it was started on. The run reports it as skipped. A scenario that returned
// no error there would count as passed without a check.
var ErrNotApplicable = errors.New("scenario does not apply to this engine")

// notApplicable is [ErrNotApplicable] with the reason the report shows.
func notApplicable(reason string) error {
	return fmt.Errorf("%w: %s", ErrNotApplicable, reason)
}

func isPostgresDistributedSQL(dialect string) bool {
	switch platform.NormalizeDialect(dialect) {
	case platform.CockroachDB, platform.YugabyteDB:
		return true
	default:
		return false
	}
}

// cleanDatabase drops all scenario-owned objects and resets the database to a clean state.
func (tr *TestRunner) cleanDatabase(
	ctx context.Context,
	scenarioConn *dbschema.DatabaseConnection,
	cleanupURL string,
) (resultErr error) {
	cleanupConn := scenarioConn
	if cleanupURL != scenarioConn.Info().URL {
		var err error
		cleanupConn, err = dbschema.ConnectToDatabase(ctx, cleanupURL)
		if err != nil {
			return fmt.Errorf("connect to cleanup database: %w", err)
		}
		defer func() {
			resultErr = errors.Join(resultErr, cleanupConn.Close())
		}()
	}
	if err := cleanupConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return err
	}
	if platform.NormalizeDialect(cleanupConn.Info().Dialect) == platform.Postgres {
		return cleanPostgresFixtureFunctions(ctx, cleanupConn)
	}
	return nil
}

func cleanPostgresFixtureFunctions(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	for _, signature := range []string{
		"get_current_tenant_id()",
		"set_tenant_context(TEXT)",
		"validate_user_access(INTEGER, TEXT)",
	} {
		if _, err := conn.ExecContext(ctx, "DROP FUNCTION IF EXISTS "+signature); err != nil {
			return fmt.Errorf("failed to drop PostgreSQL fixture function %s: %w", signature, err)
		}
	}
	return nil
}

// VersionedEntityManager manages versioned entity fixtures for tests
type VersionedEntityManager struct {
	rolePrefix  string // Isolate server-wide PostgreSQL role names for each scenario.
	runtime     generator.Runtime
	fixturesFS  fs.FS
	tempDir     string
	entitiesDir string
	version     int // Current migration version
}

// NewVersionedEntityManager creates a new versioned entity manager
func NewVersionedEntityManager(fixturesFS fs.FS) (*VersionedEntityManager, error) {
	runtime, err := builtin.New()
	if err != nil {
		return nil, err
	}
	tempDir, err := os.MkdirTemp("", "ptah_integration_test_*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp directory: %w", err)
	}

	entitiesDir := filepath.Join(tempDir, "entities")
	if err := os.MkdirAll(entitiesDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create entities directory: %w", err)
	}

	return &VersionedEntityManager{
		runtime:     runtime,
		fixturesFS:  fixturesFS,
		tempDir:     tempDir,
		entitiesDir: entitiesDir,
		version:     0,
	}, nil
}

// Cleanup removes the temporary directory
func (vem *VersionedEntityManager) Cleanup() error {
	return os.RemoveAll(vem.tempDir)
}

// GetEntitiesDir returns the path to the entities directory
func (vem *VersionedEntityManager) GetEntitiesDir() string {
	return vem.entitiesDir
}

// GetCurrentVersion returns the current migration version
func (vem *VersionedEntityManager) GetCurrentVersion() int {
	return vem.version
}

// LoadEntityVersion loads entities from a specific version directory
func (vem *VersionedEntityManager) LoadEntityVersion(versionDir string) error {
	// Clear current entities directory
	if err := os.RemoveAll(vem.entitiesDir); err != nil {
		return fmt.Errorf("failed to clear entities directory: %w", err)
	}
	if err := os.MkdirAll(vem.entitiesDir, 0755); err != nil {
		return fmt.Errorf("failed to recreate entities directory: %w", err)
	}

	// Copy entities from version directory
	// Use forward slashes for filesystem paths
	// Try both possible paths: with and without "fixtures/" prefix
	var versionPath string
	var entries []fs.DirEntry
	var err error

	// First try with "fixtures/" prefix (for embedded filesystem)
	versionPath = path.Join("fixtures", "entities", versionDir) // using path and not filepath see: https://github.com/golang/go/issues/44305
	entries, err = fs.ReadDir(vem.fixturesFS, versionPath)
	if err != nil {
		// If that fails, try without "fixtures/" prefix (for mounted filesystem)
		versionPath = path.Join("entities", versionDir)
		entries, err = fs.ReadDir(vem.fixturesFS, versionPath)
		if err != nil {
			return fmt.Errorf("failed to read version directory %s (tried both fixtures/entities/%s and entities/%s): %w", versionDir, versionDir, versionDir, err)
		}
	}

	// Copy each file
	for _, entry := range entries {
		if entry.IsDir() {
			continue // Skip subdirectories
		}

		// Read file from fixtures
		filePath := path.Join(versionPath, entry.Name())
		content, err := fs.ReadFile(vem.fixturesFS, filePath)
		if err != nil {
			return fmt.Errorf("failed to read fixture file %s: %w", filePath, err)
		}

		// Write to temp entities directory
		if vem.rolePrefix != "" {
			content = []byte(strings.ReplaceAll(string(content), "ptah_fixture_", vem.rolePrefix))
		}
		destPath := path.Join(vem.entitiesDir, entry.Name())
		if err := os.WriteFile(destPath, content, 0644); err != nil { // #nosec G306 -- 0644 is fine
			return fmt.Errorf("failed to write entity file %s: %w", destPath, err)
		}
	}

	return nil
}

// GenerateSchemaFromEntities parses the current entities and returns the schema
func (vem *VersionedEntityManager) GenerateSchemaFromEntities() (*schemamodel.Database, error) {
	annotations, err := builtin.Annotations()
	if err != nil {
		return nil, err
	}
	return goschema.ParseDir(annotations, vem.entitiesDir)
}

// GenerateMigrationSQL compares current entities with database and generates migration SQL.
func (vem *VersionedEntityManager) GenerateMigrationSQL(ctx context.Context, conn *dbschema.DatabaseConnection) ([]string, bool, error) {
	// Parse current entities
	desired, err := vem.GenerateSchemaFromEntities()
	if err != nil {
		return nil, false, fmt.Errorf("failed to parse entities: %w", err)
	}

	// Read current database schema
	dbSchema, err := conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read database schema: %w", err)
	}

	diff, err := schemadiff.CompareWithDatabase(ctx, conn, desired, dbSchema, nil, vem.runtime)
	if err != nil {
		return nil, false, fmt.Errorf("failed to compare schemas: %w", err)
	}

	// Generate migration SQL
	info := conn.Info()
	plan, err := planner.GenerateSchemaDiffTextPlan(
		ctx, vem.runtime,
		diff, info.Dialect, planext.Options{
			Capabilities: info.Capabilities,
			Statements:   planstyle.Statements,
		},
	)

	if err != nil {
		return nil, false, fmt.Errorf("error generating migration plan: %w", err)
	}
	statements, err := plan.Statements()
	if err != nil {
		return nil, false, fmt.Errorf("error generating migration SQL: %w", err)
	}

	return statements, planner.RequiresNoTransaction(info.Dialect, plan.Request.Nodes), nil
}

// ApplyMigrationFromEntities generates and applies a migration from current entities
func (vem *VersionedEntityManager) ApplyMigrationFromEntities(ctx context.Context, conn *dbschema.DatabaseConnection, description string) error {
	// Generate migration SQL
	statements, noTransaction, err := vem.GenerateMigrationSQL(ctx, conn)
	if err != nil {
		return fmt.Errorf("failed to generate migration SQL: %w", err)
	}

	fmt.Println("Generated migration SQL\n", strings.Join(statements, "\n"))

	if len(statements) == 0 {
		// No changes needed - this is idempotent behavior
		fmt.Println("No schema changes detected - migration is idempotent")
		return nil
	}

	// Only increment version if there are actual changes to apply
	vem.version++
	var upSQL strings.Builder
	for _, stmt := range statements {
		upSQL.WriteString(stmt)
		upSQL.WriteString(sqlscript.Terminator(stmt))
		upSQL.WriteString("\n")
	}

	// For simplicity, we'll create a basic down migration that drops everything
	// In a real scenario, you'd want more sophisticated down migrations
	downSQL := "-- Auto-generated down migration\n-- Manual review required\n"

	migration := migrator.CreateMigrationFromSQL(int64(vem.version), description, upSQL.String(), downSQL)
	if noTransaction {
		migration.UpTxMode = migrationfile.FileTxModeNone
	}

	p := migrator.NewRegisteredMigrationProvider(migration)
	m := migrator.NewMigrator(conn, p)

	return m.MigrateUp(ctx)
}

// MigrateToVersion loads entities from a version and applies the migration
func (vem *VersionedEntityManager) MigrateToVersion(ctx context.Context, conn *dbschema.DatabaseConnection, versionDir, description string) error {
	// Load entities for this version
	if err := vem.LoadEntityVersion(versionDir); err != nil {
		return fmt.Errorf("failed to load entity version %s: %w", versionDir, err)
	}

	// Apply migration
	return vem.ApplyMigrationFromEntities(ctx, conn, description)
}

// GetReport returns the current test report
func (tr *TestRunner) GetReport() *TestReport {
	return tr.report
}

// DatabaseHelper provides utility functions for database operations in tests
type DatabaseHelper struct {
	conn *dbschema.DatabaseConnection
}

// NewDatabaseHelper creates a new database helper
func NewDatabaseHelper(conn *dbschema.DatabaseConnection) *DatabaseHelper {
	return &DatabaseHelper{conn: conn}
}

// ApplyMigrations applies migrations from the given filesystem
func (dh *DatabaseHelper) ApplyMigrations(ctx context.Context, migrationsFS fs.FS) error {
	m, err := migrator.NewFSMigrator(dh.conn, migrationsFS)
	if err != nil {
		return err
	}
	return m.MigrateUp(ctx)
}

// GetCurrentVersion returns the current migration version
func (dh *DatabaseHelper) GetCurrentVersion(ctx context.Context, migrationsFS fs.FS) (int64, error) {
	m, err := migrator.NewFSMigrator(dh.conn, migrationsFS)
	if err != nil {
		return 0, err
	}
	return m.GetCurrentVersion(ctx)
}

// RollbackToVersion rolls back migrations to a specific version
func (dh *DatabaseHelper) RollbackToVersion(ctx context.Context, migrationsFS fs.FS, targetVersion int64) error {
	m, err := migrator.NewFSMigrator(dh.conn, migrationsFS)
	if err != nil {
		return err
	}
	return m.MigrateDownTo(ctx, targetVersion)
}

// MigrateUp migrates the database up to the latest version
func (dh *DatabaseHelper) MigrateUp(ctx context.Context, migrationsFS fs.FS) error {
	m, err := migrator.NewFSMigrator(dh.conn, migrationsFS)
	if err != nil {
		return err
	}
	return m.MigrateUp(ctx)
}

// MigrateDown migrates down to the previous version
func (dh *DatabaseHelper) MigrateDown(ctx context.Context, migrationsFS fs.FS) error {
	m, err := migrator.NewFSMigrator(dh.conn, migrationsFS)
	if err != nil {
		return err
	}
	return m.MigrateDown(ctx)
}

// TableExists checks if a table exists in the database
func (dh *DatabaseHelper) TableExists(ctx context.Context, tableName string) (bool, error) {
	schema, err := dh.conn.Reader().ReadSchemaContext(ctx)
	if err != nil {
		return false, err
	}

	for _, table := range schema.Tables {
		if table.Name == tableName {
			return true, nil
		}
	}
	return false, nil
}

// ExecuteSQL executes raw SQL with proper transaction management. Pass values
// via args and reference them through `?` (or dialect-native) placeholders
// rather than interpolating them into the SQL text. The provided context is
// forwarded to the underlying driver so cancellation/timeouts propagate.
func (dh *DatabaseHelper) ExecuteSQL(ctx context.Context, sql string, args ...any) error {
	tx, err := dh.conn.SchemaWriter().BeginTransaction(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	txConn := dh.conn.WithExecutor(tx)

	if err := txConn.Writer().ExecuteSQL(ctx, sql, args...); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("failed to execute SQL: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// SetDryRun enables or disables dry run mode
func (dh *DatabaseHelper) SetDryRun(dryRun bool) {
	dh.conn.SchemaWriter().SetDryRun(dryRun)
}

// IsDryRun returns whether dry run mode is enabled
func (dh *DatabaseHelper) IsDryRun() bool {
	return dh.conn.Writer().IsDryRun()
}

// GetMigrationsFS returns the appropriate migrations filesystem for the database dialect
func GetMigrationsFS(fixtures fs.FS, conn *dbschema.DatabaseConnection, migrationType string) (fs.FS, error) {
	// Try database-specific migrations first
	migrationPath := integrationfixture.MigrationPath(conn.Info().Dialect, migrationType)
	// Check if database-specific migrations exist
	if _, err := fs.Stat(fixtures, migrationPath); err == nil {
		return fs.Sub(fixtures, migrationPath)
	}

	// Fallback to default migrations
	defaultPath := fmt.Sprintf("migrations/%s", migrationType)
	return fs.Sub(fixtures, defaultPath)
}
