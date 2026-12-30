package migrator_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/ptaherr"
	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// memoryConnection is a database in memory. The migrator gives the write of a
// revision row a deadline of its own, and a write to a file can outlast it on a
// machine whose disk is busy.
func memoryConnection(c *qt.C) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://:memory:")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

// sensitiveBody is a migration whose second statement is marked
// `-- atlas:sensitive` and has the check value n.
func sensitiveBody(n int) string {
	return fmt.Sprintf("-- +ptah no_transaction\nCREATE TABLE vault (word TEXT, n INTEGER CHECK (n > 0));\n"+
		"-- atlas:sensitive\nINSERT INTO vault VALUES ('s3cr%%et/p@ss word', %d);\n", n)
}

// sensitiveHistory holds the migration as a program builds it in code.
func sensitiveHistory(n int) *migrator.RegisteredMigrationProvider {
	return migrator.NewRegisteredMigrationProvider(migrator.CreateMigrationFromSQL(1, "vault", sensitiveBody(n), "DROP TABLE vault;"))
}

// sensitiveDirectory holds the migration as a file.
func sensitiveDirectory(n int) fstest.MapFS {
	return fstest.MapFS{"1_vault.up.sql": {Data: []byte(sensitiveBody(n))}, "1_vault.down.sql": {Data: []byte("DROP TABLE vault;\n")}}
}

const (
	sensitiveSent  = "INSERT INTO vault VALUES ('s3cr%et/p@ss word', 1)"
	sensitiveShown = "INSERT INTO vault VALUES (***)"
)

// quotingObserver fails on the marked statement and quotes it, as an audit
// that cannot store it does.
type quotingObserver struct{}

func (quotingObserver) ObserveStatement(_ context.Context, event migrator.StatementEvent) error {
	if event.Statement != sensitiveSent {
		return nil
	}
	return fmt.Errorf("audit refused %s", event.Statement)
}

// A program that calls the migrator gets the statement as it is shown, whoever
// quotes it in the error of a run.
func TestMigrateUp_AnErrorHidesASensitiveStatement(t *testing.T) {
	tests := []struct {
		name    string
		n       int
		options []migrator.FSProviderOption
		want    string
	}{
		{name: "the engine refuses it", n: 0, want: "CHECK constraint failed: n "},
		{
			name: "an observer quotes it", n: 1,
			options: []migrator.FSProviderOption{migrator.WithStatementObserver(quotingObserver{})},
			want:    "audit refused " + sensitiveShown,
		},
		{
			name: "a validator quotes it", n: 1,
			options: []migrator.FSProviderOption{migrator.WithStatementValidator(quotingValidator())},
			want:    "policy refused " + sensitiveShown,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mig, err := migrator.NewFSMigrator(memoryConnection(c), sensitiveDirectory(test.n), test.options...)
			c.Assert(err, qt.IsNil)

			err = mig.MigrateUp(c.Context())

			assertShown(c, err, test.want)
		})
	}
}

// A validator installed on the migrator reads a migration that code built too.
func TestMigrateUp_AValidatorOfTheRunHidesASensitiveStatement(t *testing.T) {
	c := qt.New(t)
	mig := migrator.NewMigrator(memoryConnection(c), sensitiveHistory(1)).WithStatementValidator(quotingValidator())

	err := mig.MigrateUp(c.Context())

	assertShown(c, err, "policy refused "+sensitiveShown)
}

func quotingValidator() *statementValidatorRecorder {
	return &statementValidatorRecorder{reject: sensitiveSent, err: errors.New("policy refused " + sensitiveSent)}
}

// assertShown asserts that err says want and shows the statement without its
// values.
func assertShown(c *qt.C, err error, want string) {
	c.Helper()
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, want)
	c.Assert(err.Error(), qt.Contains, sensitiveShown)
	c.Assert(err.Error(), qt.Not(qt.Contains), "s3cr")
}

// The writer logs the statements of a dry run, and hides the values of a marked
// one also for a program whose context records nothing to hide.
func TestMigrateUp_ADryRunLogsASensitiveStatementWithoutItsValues(t *testing.T) {
	c := qt.New(t)
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	c.Cleanup(func() { slog.SetDefault(previous) })
	conn := memoryConnection(c)

	conn.SchemaWriter().SetDryRun(true)

	err := migrator.NewMigrator(conn, sensitiveHistory(1)).MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(logged.String(), qt.Contains, sensitiveShown)
	c.Assert(logged.String(), qt.Not(qt.Contains), "s3cr")
}

// A row of unknown outcome holds the statement and what the server or the
// provider said about it. Neither shows the values.
func TestMigrateUp_AnUnknownOutcomeRecordsASensitiveStatementWithoutItsValues(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "the server answers",
			err:  &pgconn.PgError{Severity: "ERROR", Code: "40003", Message: "result is ambiguous: " + sensitiveSent},
			want: "the server's error does not say whether the statement took effect: " +
				"ERROR: result is ambiguous: " + sensitiveShown + " (SQLSTATE 40003)",
		},
		{
			name: "a provider answers",
			err:  &dbschema.UnitExecutionError{Err: ptaherr.ErrOutcomeUnknown, Reason: "lost " + sensitiveSent},
			want: "lost " + sensitiveShown,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			m, err := migrator.NewFSMigrator(memoryConnection(c), sensitiveDirectory(1),
				migrator.WithStatementInterceptor(&failingStatement{failAt: 2, err: test.err}))
			c.Assert(err, qt.IsNil)

			c.Assert(m.MigrateUp(c.Context()), qt.IsNotNil)

			revisions, err := m.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
			c.Assert(revisions[0].Error, qt.Contains, test.want)
			c.Assert(revisions[0].ErrorStatement, qt.Equals, sensitiveShown)
		})
	}
}

// A repair that resumes at the marked statement replaces the row of the failed
// run, and the new row shows the statement as the old one did.
func TestRepairMigration_AResumedFailureRecordsASensitiveStatementWithoutItsValues(t *testing.T) {
	c := qt.New(t)
	conn := memoryConnection(c)
	mig := migrator.NewMigrator(conn, sensitiveHistory(0))
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	_, err := conn.ExecContext(c.Context(), "UPDATE schema_migrations SET error = NULL, error_stmt = NULL")
	c.Assert(err, qt.IsNil)

	err = mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2})

	c.Assert(err, qt.ErrorMatches, `(?s).*CHECK constraint failed: n .*`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "s3cr")
	var failure, statement string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT error, error_stmt FROM schema_migrations WHERE version = 1").Scan(&failure, &statement), qt.IsNil)
	c.Assert(failure, qt.Contains, "CHECK constraint failed: n ")
	c.Assert(failure, qt.Not(qt.Contains), "s3cr")
	c.Assert(statement, qt.Equals, sensitiveShown)
}

// A repair that cannot restore the session of the committed statements names the
// statement in its way, and shows a marked one without its values.
func TestRepairMigration_ARefusedResumeHidesASensitiveStatement(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "reserved characters", value: `s3cr%et/p@ss word`},
		{name: "characters a quoted text escapes", value: `s3cr"et\p@ss word`},
		{name: "a line break", value: "s3cr\net/p@ss word"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			body := "-- +ptah no_transaction\nCREATE TABLE vault (n INTEGER CHECK (n > 0));\n" +
				"-- atlas:sensitive\nCREATE TEMP TABLE \"word\" AS SELECT '" + test.value + "' AS word;\n" +
				"INSERT INTO vault VALUES (0);\n"
			history := migrator.NewRegisteredMigrationProvider(migrator.CreateMigrationFromSQL(1, "vault", body, "DROP TABLE vault;"))
			mig := migrator.NewMigrator(memoryConnection(c), history)
			c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*CHECK constraint failed: n .*`)

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 3})

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, `cannot reconstruct session state after committed statement 2 because `+
				`"CREATE TEMP TABLE \"***\" AS SELECT '***' AS word" may depend on session-local state`)
			c.Assert(err.Error(), qt.Not(qt.Contains), "s3cr")
			c.Assert(err.Error(), qt.Not(qt.Contains), "p@ss")
		})
	}
}

// A later run knows a row of unknown outcome by the words Ptah writes in front of
// the answer. A value that is one of these words is hidden in the answer alone.
func TestMigrateUp_AValueLikeAWordOfTheRecordKeepsTheOutcomeUnknown(t *testing.T) {
	tests := []struct {
		name  string
		value string
		err   error
		want  string
	}{
		{
			name: "the server answers", value: "server",
			err:  &pgconn.PgError{Severity: "ERROR", Code: "40003", Message: "lost 'server'"},
			want: "the server's error does not say whether the statement took effect: ERROR: lost '***' (SQLSTATE 40003)",
		},
		{
			name: "a provider answers", value: "provider",
			err:  &dbschema.UnitExecutionError{Err: ptaherr.ErrOutcomeUnknown, Reason: "lost 'provider'"},
			want: "the provider cannot tell whether the unit took effect: lost '***'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			body := "-- +ptah no_transaction\nCREATE TABLE vault (word TEXT);\n" +
				"-- atlas:sensitive\nINSERT INTO vault VALUES ('" + test.value + "');\n"
			m, err := migrator.NewFSMigrator(memoryConnection(c), fstest.MapFS{
				"1_vault.up.sql": {Data: []byte(body)}, "1_vault.down.sql": {Data: []byte("DROP TABLE vault;\n")},
			}, migrator.WithStatementInterceptor(&failingStatement{failAt: 2, err: test.err}))
			c.Assert(err, qt.IsNil)
			c.Assert(m.MigrateUp(c.Context()), qt.IsNotNil)

			retry := m.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(retry, qt.ErrorMatches, "(?s).*the outcome of statement 2 is unknown.*")
			revisions, err := m.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].Error, qt.Equals, test.want)
		})
	}
}

// The marked statements of a file are read once for a run, in a transaction and
// outside one, where the revision row holds each statement while it runs. A run
// that read the file again for each statement would allocate for four times the
// statements about sixteen times the memory.
func TestMigrateUp_ReadsTheMarksOfAFileOnce(t *testing.T) {
	const marked = "-- atlas:sensitive\nINSERT INTO VAULT VALUES ('s3cr%et/p@ss word', 0);\n"
	tests := []struct {
		name      string
		directive string
		head      string
	}{
		{name: "no marked statement"},
		{name: "one marked statement", head: marked},
		{name: "no marked statement outside a transaction", directive: "-- +ptah no_transaction\n"},
		{name: "one marked statement outside a transaction", directive: "-- +ptah no_transaction\n", head: marked},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			small := allocatedByARun(c, test.directive, test.head, 500)
			large := allocatedByARun(c, test.directive, test.head, 2000)

			c.Assert(float64(large)/float64(small) < 6, qt.IsTrue, qt.Commentf("500 statements allocate %d bytes and 2000 allocate %d", small, large))
		})
	}
}

// allocatedByARun returns the bytes that applying a file of count statements
// allocates. The file starts with directive, and head stands before the
// statements. A short payload
// makes the cost of scanning the file once per statement visible without
// spending most of the test copying long strings through SQLite.
func allocatedByARun(c *qt.C, directive, head string, count int) uint64 {
	c.Helper()
	body := directive + "CREATE TABLE VAULT (WORD TEXT, N INTEGER);\n" + head +
		strings.Repeat("INSERT INTO VAULT VALUES ('"+strings.Repeat("A WORD OF THE FILE ", 4)+"', 1);\n", count)
	directory := fstest.MapFS{"1_vault.up.sql": {Data: []byte(body)}, "1_vault.down.sql": {Data: []byte("DROP TABLE VAULT;\n")}}
	mig, err := migrator.NewFSMigrator(memoryConnection(c), directory)
	c.Assert(err, qt.IsNil)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A program that places the position a server answered needs the statement as it
// was sent, so the cause of a failure keeps it beside the error that hides it.
func TestFailureCauseOf_KeepsASensitiveStatementAsItWasSent(t *testing.T) {
	c := qt.New(t)
	err := migrator.NewMigrator(memoryConnection(c), sensitiveHistory(0)).MigrateUp(c.Context())

	cause, found := migrator.FailureCauseOf(err)

	c.Assert(found, qt.IsTrue)
	c.Assert(cause.Statement, qt.Equals, "INSERT INTO vault VALUES ('s3cr%et/p@ss word', 0)")
	c.Assert(cause.Err.Error(), qt.Not(qt.Contains), "s3cr")
}
