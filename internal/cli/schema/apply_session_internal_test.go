package schema

// White-box testing required: the injected session runner is the boundary
// between the command's pool-backed connection and the one physical session
// that owns the apply lock. Public SQLite commands exercise the no-op lock
// path, but cannot distinguish using the outer pool from using the callback
// session. These tests redirect that callback to a second database so any
// accidental outer-connection inspection or DDL becomes observable.
//
// The schema apply log's started entry, and the table it creates, go through
// the session, so the session database holds ptah_schema_apply_log. Its
// outcome entry goes over the outer connection on purpose, once the lock
// session has returned; here that connection reaches another database, which
// has no such table, so the entry is lost and nothing is created there.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/errorkind"
)

type redirectApplySession struct {
	target    *dbschema.DatabaseConnection
	root      *dbschema.DatabaseConnection
	session   *dbschema.DatabaseConnection
	terminal  error
	callCount int
}

func (r *redirectApplySession) run(
	ctx context.Context,
	root *dbschema.DatabaseConnection,
	_ string,
	_ time.Duration,
	_ applyLockScope,
	use func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
) (runErr, releaseErr error) {
	r.root = root
	r.callCount++
	callbackErr := r.target.WithSession(ctx, func(session *dbschema.DatabaseConnection) error {
		r.session = session
		return use(ctx, session, nil)
	})
	return errors.Join(callbackErr, r.terminal), nil
}

func TestSchemaApplyNormalPathUsesLockCallbackSession(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	targetPath := filepath.Join(dir, "session.db")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE root_only (id INTEGER PRIMARY KEY);")
	seedApplySessionSQLite(c, targetPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	target := openApplySessionSQLite(c, targetPath)
	redirect := &redirectApplySession{target: target}
	cmd, output := newApplySessionCommand()

	err := runSchemaApplyWithLockSession(cmd, schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		schemaFiles:    []string{desiredPath},
		autoApprove:    true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}, redirect.run)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", output.String()))
	c.Assert(redirect.callCount, qt.Equals, 1)
	c.Assert(redirect.root, qt.Not(qt.Equals), redirect.session)
	c.Assert(output.String(), qt.Contains, "Schema apply completed successfully.")
	c.Assert(listApplySessionSQLiteTables(c, rootPath), qt.DeepEquals, []string{"root_only"})
	c.Assert(listApplySessionSQLiteTables(c, targetPath), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
}

func TestSchemaApplyPlanFilePathUsesLockCallbackSession(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	targetPath := filepath.Join(dir, "session.db")
	planPath := filepath.Join(dir, "add-orders.plan.json")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE root_only (id INTEGER PRIMARY KEY);")
	seedApplySessionSQLite(c, targetPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	planOutput, planErr := runApplySessionCommand(
		"plan",
		"--db-url", "sqlite://"+targetPath,
		"--schema-file", desiredPath,
		"--output", planPath,
	)
	c.Assert(planErr, qt.IsNil, qt.Commentf("%s", planOutput))
	target := openApplySessionSQLite(c, targetPath)
	redirect := &redirectApplySession{target: target}
	cmd, output := newApplySessionCommand()

	err := runSchemaApplyWithLockSession(cmd, schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		planPath:       planPath,
		autoApprove:    true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}, redirect.run)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", output.String()))
	c.Assert(redirect.callCount, qt.Equals, 1)
	c.Assert(redirect.root, qt.Not(qt.Equals), redirect.session)
	c.Assert(output.String(), qt.Contains, "Schema apply completed successfully.")
	c.Assert(listApplySessionSQLiteTables(c, rootPath), qt.DeepEquals, []string{"root_only"})
	c.Assert(listApplySessionSQLiteTables(c, targetPath), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
}

func TestSchemaApplyAcquisitionFailureKeepsDiagnosticAndExitCode(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	cmd, output := newApplySessionCommand()
	var callbackCount int
	failBeforeSession := func(
		ctx context.Context,
		_ *dbschema.DatabaseConnection,
		name string,
		timeout time.Duration,
		scope applyLockScope,
		use func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
	) (runErr, releaseErr error) {
		return withSchemaApplyLockSession(ctx, nil, name, timeout, scope, func(
			ctx context.Context,
			session *dbschema.DatabaseConnection,
			lock *atlasschema.ApplyLock,
		) error {
			callbackCount++
			return use(ctx, session, lock)
		})
	}

	err := runSchemaApplyWithLockSession(cmd, schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		schemaFiles:    []string{desiredPath},
		autoApprove:    true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}, failBeforeSession)

	c.Assert(err, qt.ErrorMatches,
		"acquire schema apply lock: schema apply locking requires database connection")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(callbackCount, qt.Equals, 0)
	c.Assert(output.String(), qt.Equals,
		"error: acquire schema apply lock: schema apply locking requires database connection\n")
}

func TestSchemaApplyNormalPathDoesNotReportSuccessAfterSessionLoss(t *testing.T) {
	testSchemaApplySessionLoss(t, keepApplySessionNormalPath)
}

func TestSchemaApplyPlanFilePathDoesNotReportSuccessAfterSessionLoss(t *testing.T) {
	testSchemaApplySessionLoss(t, configureApplySessionPlan)
}

type applySessionLossSetup func(
	*qt.C,
	string,
	string,
	string,
	*schemaApplyOptions,
)

func testSchemaApplySessionLoss(t *testing.T, setup applySessionLossSetup) {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	targetPath := filepath.Join(dir, "session.db")
	planPath := filepath.Join(dir, "add-orders.plan.json")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE root_only (id INTEGER PRIMARY KEY);")
	seedApplySessionSQLite(c, targetPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	opts := schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		schemaFiles:    []string{desiredPath},
		autoApprove:    true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}
	setup(c, targetPath, desiredPath, planPath, &opts)
	target := openApplySessionSQLite(c, targetPath)
	sessionFailure := errors.New("advisory lock session failed during release: lock release failed")
	redirect := &redirectApplySession{target: target, terminal: sessionFailure}
	cmd, output := newApplySessionCommand()

	err := runSchemaApplyWithLockSession(cmd, opts, redirect.run)

	c.Assert(err, qt.ErrorIs, sessionFailure)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(output.String(), qt.Not(qt.Contains), "Schema apply completed successfully.")
	c.Assert(strings.Count(output.String(), "error: "+sessionFailure.Error()+"\n"), qt.Equals, 1)
	c.Assert(listApplySessionSQLiteTables(c, rootPath), qt.DeepEquals, []string{"root_only"})
	c.Assert(listApplySessionSQLiteTables(c, targetPath), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
}

// TestSchemaApplyJSONReportsSessionLossAsUnknown is the evidence rule at the
// command boundary. Every statement committed and the lock session then failed
// on release, so the command fails. The document must not say applied, and it
// must not say refused or failed either: the statements were sent, and those
// outcomes promise they were not.
func TestSchemaApplyJSONReportsSessionLossAsUnknown(t *testing.T) {
	testSchemaApplyJSONSessionLoss(t, keepApplySessionNormalPath)
}

func TestSchemaApplyPlanFileJSONReportsSessionLossAsUnknown(t *testing.T) {
	testSchemaApplyJSONSessionLoss(t, configureApplySessionPlan)
}

func testSchemaApplyJSONSessionLoss(t *testing.T, setup applySessionLossSetup) {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	targetPath := filepath.Join(dir, "session.db")
	planPath := filepath.Join(dir, "add-orders.plan.json")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE root_only (id INTEGER PRIMARY KEY);")
	seedApplySessionSQLite(c, targetPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	opts := schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		schemaFiles:    []string{desiredPath},
		autoApprove:    true,
		jsonOutput:     true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}
	setup(c, targetPath, desiredPath, planPath, &opts)
	target := openApplySessionSQLite(c, targetPath)
	sessionFailure := errors.New("advisory lock session failed during release: lock release failed")
	redirect := &redirectApplySession{target: target, terminal: sessionFailure}
	cmd := newSchemaApplyCommand()
	cmd.SetContext(context.Background())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetIn(strings.NewReader(""))

	err := runSchemaApplyWithLockSession(cmd, opts, redirect.run)

	c.Assert(err, qt.ErrorIs, sessionFailure)
	var report atlasschema.ApplyReport
	c.Assert(json.Unmarshal(stdout.Bytes(), &report), qt.IsNil, qt.Commentf("stdout:\n%s", stdout.String()))
	c.Assert(report.Outcome, qt.Equals, atlasschema.ApplyOutcomeUnknown)
	c.Assert(report.Refusal, qt.IsNil)
	c.Assert(report.Error.Message, qt.Contains, sessionFailure.Error())
	c.Assert(report.Units, qt.HasLen, 1)
	c.Assert(stderr.String(), qt.Not(qt.Contains), "Schema apply completed successfully.")
	c.Assert(listApplySessionSQLiteTables(c, targetPath), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
}

// TestSchemaApplyJSONReportsAPanicAfterDispatchAsUnknown is the document a
// panicking apply still owes, from the point where it matters most: every
// statement committed inside the lock session, and the session then panicked.
// The document must say unknown rather than stay missing, and the panic must go
// on, so the process still reports an internal error and exits 2.
func TestSchemaApplyJSONReportsAPanicAfterDispatchAsUnknown(t *testing.T) {
	testSchemaApplyJSONPanicAfterDispatch(t, keepApplySessionNormalPath)
}

func TestSchemaApplyPlanFileJSONReportsAPanicAfterDispatchAsUnknown(t *testing.T) {
	testSchemaApplyJSONPanicAfterDispatch(t, configureApplySessionPlan)
}

func testSchemaApplyJSONPanicAfterDispatch(t *testing.T, setup applySessionLossSetup) {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	targetPath := filepath.Join(dir, "session.db")
	planPath := filepath.Join(dir, "add-orders.plan.json")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE root_only (id INTEGER PRIMARY KEY);")
	seedApplySessionSQLite(c, targetPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	opts := schemaApplyOptions{
		dbURL:          "sqlite://" + rootPath,
		schemaFiles:    []string{desiredPath},
		autoApprove:    true,
		jsonOutput:     true,
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}
	setup(c, targetPath, desiredPath, planPath, &opts)
	redirect := &redirectApplySession{target: openApplySessionSQLite(c, targetPath)}
	panicAfterRun := func(
		ctx context.Context,
		root *dbschema.DatabaseConnection,
		name string,
		timeout time.Duration,
		scope applyLockScope,
		use func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
	) (runErr, releaseErr error) {
		_, _ = redirect.run(ctx, root, name, timeout, scope, use)
		panic("lock session lost its connection")
	}
	cmd, stdout, stderr := newApplySessionJSONCommand()

	c.Assert(func() { _ = runSchemaApplyWithLockSession(cmd, opts, panicAfterRun) },
		qt.PanicMatches, "lock session lost its connection")

	var report atlasschema.ApplyReport
	c.Assert(json.Unmarshal(stdout.Bytes(), &report), qt.IsNil, qt.Commentf("stdout:\n%s", stdout.String()))
	c.Assert(report.Outcome, qt.Equals, atlasschema.ApplyOutcomeUnknown)
	c.Assert(report.Refusal, qt.IsNil)
	c.Assert(report.Error, qt.DeepEquals, &errorkind.Report{Message: "internal error: lock session lost its connection"})
	c.Assert(report.Units, qt.HasLen, 1)
	c.Assert(stderr.String(), qt.Not(qt.Contains), "Schema apply completed successfully.")
	c.Assert(listApplySessionSQLiteTables(c, targetPath), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
}

// TestSchemaApplyJSONReportsAPanicBeforeDispatchAsFailed is the control for
// the row above. The session panics before it runs anything, so nothing was
// sent and the document says failed.
func TestSchemaApplyJSONReportsAPanicBeforeDispatchAsFailed(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	rootPath := filepath.Join(dir, "outer.db")
	seedApplySessionSQLite(c, rootPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	desiredPath := writeApplySessionFile(c, dir, "schema.sql",
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	panicBeforeRun := func(
		context.Context,
		*dbschema.DatabaseConnection,
		string,
		time.Duration,
		applyLockScope,
		func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
	) (runErr, releaseErr error) {
		panic("lock session could not start")
	}
	cmd, stdout, _ := newApplySessionJSONCommand()

	c.Assert(func() {
		_ = runSchemaApplyWithLockSession(cmd, schemaApplyOptions{
			dbURL:          "sqlite://" + rootPath,
			schemaFiles:    []string{desiredPath},
			autoApprove:    true,
			jsonOutput:     true,
			connectTimeout: dbcli.DefaultConnectTimeout.String(),
		}, panicBeforeRun)
	}, qt.PanicMatches, "lock session could not start")

	var report atlasschema.ApplyReport
	c.Assert(json.Unmarshal(stdout.Bytes(), &report), qt.IsNil, qt.Commentf("stdout:\n%s", stdout.String()))
	c.Assert(report, qt.DeepEquals, atlasschema.ApplyReport{
		ContractVersion: atlasschema.ApplyReportContractVersion,
		Command:         atlasschema.ApplyReportCommand,
		Outcome:         atlasschema.ApplyOutcomeFailed,
		Error:           &errorkind.Report{Message: "internal error: lock session could not start"},
	})
	c.Assert(listApplySessionSQLiteTables(c, rootPath), qt.DeepEquals, []string{"users"})
}

func newApplySessionJSONCommand() (cmd *cobra.Command, stdout, stderr *bytes.Buffer) {
	cmd = newSchemaApplyCommand()
	cmd.SetContext(context.Background())
	stdout, stderr = &bytes.Buffer{}, &bytes.Buffer{}
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	cmd.SetIn(strings.NewReader(""))
	return cmd, stdout, stderr
}

func keepApplySessionNormalPath(
	_ *qt.C,
	_, _, _ string,
	_ *schemaApplyOptions,
) {
}

func configureApplySessionPlan(
	c *qt.C,
	targetPath,
	desiredPath,
	planPath string,
	opts *schemaApplyOptions,
) {
	c.Helper()
	output, err := runApplySessionCommand(
		"plan",
		"--db-url", "sqlite://"+targetPath,
		"--schema-file", desiredPath,
		"--output", planPath,
	)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	opts.schemaFiles = nil
	opts.planPath = planPath
}

func newApplySessionCommand() (*cobra.Command, *bytes.Buffer) {
	cmd := newSchemaApplyCommand()
	cmd.SetContext(context.Background())
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetIn(strings.NewReader(""))
	return cmd, &output
}

func runApplySessionCommand(args ...string) (string, error) {
	cmd := NewSchemaCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetIn(strings.NewReader(""))
	cmd.SetArgs(args)
	err := cmd.Execute()
	return output.String(), err
}

func openApplySessionSQLite(c *qt.C, path string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

func seedApplySessionSQLite(c *qt.C, path, schemaSQL string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+path)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), schemaSQL)
	c.Assert(err, qt.IsNil)
}

func listApplySessionSQLiteTables(c *qt.C, path string) []string {
	c.Helper()
	conn := openApplySessionSQLite(c, path)
	rows, err := conn.QueryContext(c.Context(),
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = rows.Close() })
	var tables []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		tables = append(tables, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return tables
}

func writeApplySessionFile(c *qt.C, dir, name, content string) string {
	c.Helper()
	path := filepath.Join(dir, name)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// changeOnConfirmation makes the competing edit exactly when the CLI reads
// the operator's answer, without depending on timing or a background process.
type changeOnConfirmation struct {
	c     *qt.C
	path  string
	input *strings.Reader
}

func (r *changeOnConfirmation) Read(p []byte) (int, error) {
	if r.input == nil {
		seedApplySessionSQLite(r.c, r.path, `ALTER TABLE legacy ADD COLUMN payload TEXT; INSERT INTO legacy VALUES (1,'keep')`)
		r.input = strings.NewReader("YES\n")
	}
	return r.input.Read(p)
}

func TestSchemaApplyRefusesChangesDuringConfirmation(t *testing.T) {
	for _, mode := range []string{"computed", "saved"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			target := filepath.Join(dir, "target.db")
			seedApplySessionSQLite(c, target, "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE TABLE legacy (id INTEGER PRIMARY KEY);")
			desired := writeApplySessionFile(c, dir, "desired.sql", "CREATE TABLE users (id INTEGER PRIMARY KEY);")
			plan := filepath.Join(dir, "plan.json")
			out, err := runApplySessionCommand("plan", "--db-url", "sqlite://"+target, "--schema-file", desired, "--output", plan)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			args := map[string][]string{"computed": {"--schema-file", desired}, "saved": {"--plan", plan}}
			cmd := NewSchemaCommand()
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			cmd.SetArgs(append([]string{"apply", "--db-url", "sqlite://" + target}, args[mode]...))
			cmd.SetIn(&changeOnConfirmation{c: c, path: target})
			err = cmd.Execute()
			var stale *atlasschema.StalePlanError
			c.Assert(err, qt.ErrorAs, &stale, qt.Commentf("%s", output.String()))
			c.Assert(output.String(), qt.Contains, "Type 'YES'")
			conn := openApplySessionSQLite(c, target)
			var payload string
			c.Assert(conn.QueryRowContext(t.Context(), "SELECT payload FROM legacy WHERE id = 1").Scan(&payload), qt.IsNil)
			c.Assert(payload, qt.Equals, "keep")
		})
	}
}
