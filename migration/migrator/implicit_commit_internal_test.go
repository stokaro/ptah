package migrator

// White-box testing required: this file verifies the rollback-progress
// invariants of a body whose statements the server commits on its own, which
// cannot be observed independently through the exported migration API.

import (
	"context"
	"errors"
	"io"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-sql-driver/mysql"

	"ptah.run/dbschema"
)

func TestMigrationHasSQLExecutor(t *testing.T) {
	c := qt.New(t)
	sqlMigration := CreateMigrationFromSQL(1, "sql", "SELECT 1", "SELECT 1")
	opaqueMigration := &Migration{Up: NoopMigrationFunc, Down: NoopMigrationFunc}

	c.Assert(sqlMigration.hasSQLExecutor(MigrationDirectionUp), qt.IsTrue)
	c.Assert(sqlMigration.hasSQLExecutor(MigrationDirectionDown), qt.IsTrue)
	c.Assert(opaqueMigration.hasSQLExecutor(MigrationDirectionUp), qt.IsFalse)
	c.Assert(opaqueMigration.hasSQLExecutor(MigrationDirectionDown), qt.IsFalse)
}

func TestMigrationInterceptorFor(t *testing.T) {
	c := qt.New(t)
	installed := refusingInterceptor{}
	migration := &Migration{upInterceptor: installed}

	c.Assert(migration.interceptorFor(MigrationDirectionUp), qt.Equals, StatementInterceptor(installed))
	c.Assert(migration.interceptorFor(MigrationDirectionDown), qt.IsNil)
}

// refusingInterceptor is an interceptor that cannot say what it would take
// over. The guard treats it as claiming everything, which is what the direction
// of the unknown demands.
type refusingInterceptor struct{}

func (refusingInterceptor) ValidateDirectives(map[string]string) error { return nil }

func (refusingInterceptor) ExecuteStatement(
	context.Context, *dbschema.DatabaseConnection, string, map[string]string,
) (bool, error) {
	return false, nil
}

// TestRolledBackApplied pins the error-only fallback. Transactional failures
// report zero without database evidence; the MySQL-family integration path
// replaces that value with the committed revision-row witness.
func TestRolledBackApplied(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		txMode   MigrationTxMode
		executed int
		want     int
	}{
		{
			name:     "MySQL file mode drops a rolled-back DML prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeFile,
			executed: 1,
			want:     0,
		},
		{
			name:     "MariaDB file mode drops a rolled-back DML prefix",
			dialect:  "mariadb",
			txMode:   MigrationTxModeFile,
			executed: 1,
			want:     0,
		},
		{
			name:     "MySQL file mode does not infer a DDL prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "MySQL all mode drops a rolled-back DML prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeAll,
			executed: 2,
			want:     0,
		},
		{
			name:     "MySQL no-transaction mode keeps every committed statement",
			dialect:  "mysql",
			txMode:   MigrationTxModeNone,
			executed: 2,
			want:     2,
		},
		{
			name:     "PostgreSQL file mode still drops the whole body",
			dialect:  "postgres",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "SQLite file mode still drops the whole body",
			dialect:  "sqlite",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "PostgreSQL no-transaction mode keeps every committed statement",
			dialect:  "postgres",
			txMode:   MigrationTxModeNone,
			executed: 2,
			want:     2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got := rolledBackApplied(tt.dialect, tt.txMode, tt.executed)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

func TestPreservesProgressWitnessUnknownOutcome(t *testing.T) {
	c := qt.New(t)

	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "CALL apply_changes()"},
			&MigrationRevision{Error: unknownStatementOutcomeError},
			"mysql",
		),
		qt.IsTrue,
	)
	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "INSERT INTO jobs VALUES (1)"},
			&MigrationRevision{Error: unknownStatementOutcomeError},
			"mysql",
		),
		qt.IsFalse,
	)
	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "INSERT INTO jobs VALUES (1)"},
			&MigrationRevision{Error: "statement failed"},
			"mysql",
		),
		qt.IsFalse,
	)
}

// TestSchemaFailureUsesTheServerAnswer reads the failure of a schema statement
// whose mark is committed. The server's error settles the outcome where the
// engine undoes what it refused, and nothing else does.
func TestSchemaFailureUsesTheServerAnswer(t *testing.T) {
	for _, test := range []struct {
		name      string
		dialect   string
		statement string
		failure   error
		want      bool
	}{
		{name: "MySQL duplicate unique index", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL socket alias", dialect: "mysql+unix", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL rejected ordinary index", dialect: "mysql", statement: "CREATE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1061, Message: "duplicate key name"}},
		{name: "MySQL unclassified error", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: errors.New("index outcome not classified"), want: true},
		{name: "MySQL lost its reply", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: io.ErrUnexpectedEOF, want: true},
		{name: "MariaDB unclassified error", dialect: "mariadb", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: errors.New("duplicate entry"), want: true},
		{name: "MariaDB duplicate unique index", dialect: "mariadb", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL syntax error", dialect: "mysql", statement: "ALTER TABLE jobs ADD COLUM b INT", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}},
		{name: "MySQL syntax error in an unknown statement", dialect: "mysql", statement: "OPTIMISE TABLE jobs", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}},
		{name: "MySQL syntax error inside a procedure", dialect: "mysql", statement: "CALL apply_changes()", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}, want: true},
		{name: "MySQL existing table", dialect: "mysql", statement: "CREATE TABLE jobs (id INT)", failure: &mysql.MySQLError{Number: 1050, Message: "exists"}},
		{name: "MySQL statement with no rule", dialect: "mysql", statement: "OPTIMIZE TABLE jobs", failure: &mysql.MySQLError{Number: 1146, Message: "missing"}, want: true},
		{name: "MySQL shutdown", dialect: "mysql", statement: "ALTER TABLE jobs ADD COLUMN b INT", failure: &mysql.MySQLError{Number: 1053, Message: "shutdown"}, want: true},
		{name: "MySQL drop of several tables", dialect: "mysql", statement: "DROP TABLE jobs, missing", failure: &mysql.MySQLError{Number: 1051, Message: "unknown table"}},
		{name: "MariaDB drop of several tables", dialect: "mariadb", statement: "DROP TABLE jobs, missing", failure: &mysql.MySQLError{Number: 1051, Message: "unknown table"}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			failure := &MigrationExecutionError{Statement: test.statement, Err: test.failure}
			revision := &MigrationRevision{Error: unknownStatementOutcomeError}

			c.Assert(preservesProgressWitnessUnknownOutcome(failure, revision, test.dialect), qt.Equals, test.want)
		})
	}
}

// TestMigrationExecutionProgress_RolledBackMySQLBody walks the same correction
// through the error the executor actually raises, so the wiring between the
// failure and the recorded counter is covered and not only the helper.
func TestMigrationExecutionProgress_RolledBackMySQLBody(t *testing.T) {
	c := qt.New(t)

	failure := &MigrationExecutionError{
		Statement:      "INSERT INTO ledger (id) SELECT 2 FROM blocker",
		StatementIndex: 2,
		Total:          3,
	}

	progress := migrationExecutionProgress(failure, "mysql", MigrationTxModeFile)

	c.Assert(progress.Applied, qt.Equals, 0)
	c.Assert(progress.Total, qt.Equals, 3)
	c.Assert(progress.FailedIndex, qt.Equals, 2)
}
