package mysql_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/core/platform"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
)

// routineStatement is a function the server refuses with Error 1419.
const routineStatement = "CREATE FUNCTION `f1`() RETURNS int DETERMINISTIC RETURN 1"

// refuseRoutineCreation answers every statement with Error 1419, the refusal
// MySQL and MariaDB both give a user without SUPER under binary logging.
func refuseRoutineCreation(string, []driver.NamedValue) (driver.Result, error) {
	return nil, &mysqldriver.MySQLError{Number: 1419, Message: "You do not have the SUPER privilege and binary logging is enabled"}
}

// routinePrivilegeEngines are the engines the refusal names, with the clause
// it begins with.
var routinePrivilegeEngines = []struct {
	dialect, want string
}{
	{dialect: platform.MySQL, want: "this mysql deployment does not permit Ptah to manage stored functions: "},
	{dialect: platform.MariaDB, want: "this mariadb deployment does not permit Ptah to manage stored functions: "},
}

// A writer names the engine its connection reached when the server refuses a
// stored function for want of SUPER: a fixed "MySQL" would name the wrong
// server on MariaDB.
func TestWriterExecuteSQL_RoutinePrivilegeNamesTheEngine(t *testing.T) {
	for _, engine := range routinePrivilegeEngines {
		t.Run(engine.dialect, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenWithExec(c, nil, refuseRoutineCreation)

			err := mysql.NewMySQLWriter(db.SQL, "app", engine.dialect).ExecuteSQL(c.Context(), routineStatement)

			c.Assert(err, qt.ErrorMatches, `(?s)`+engine.want+`.*`)
		})
	}
}

// The transaction a writer begins names the same engine.
func TestTransactionWriterExecuteSQL_RoutinePrivilegeNamesTheEngine(t *testing.T) {
	for _, engine := range routinePrivilegeEngines {
		t.Run(engine.dialect, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenWithExec(c, nil, refuseRoutineCreation)
			transaction, err := mysql.NewMySQLWriter(db.SQL, "app", engine.dialect).BeginTransaction(c.Context())
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { _ = transaction.Rollback() })

			err = transaction.ExecuteSQL(c.Context(), routineStatement)

			c.Assert(err, qt.ErrorMatches, `(?s)`+engine.want+`.*`)
		})
	}
}
