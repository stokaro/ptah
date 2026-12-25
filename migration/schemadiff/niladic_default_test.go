package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// compareDeclaredDefault compares a SQL schema declaring column with a database
// whose catalog reports reported as the column's default, and returns the
// number of modified tables.
func compareDeclaredDefault(c *qt.C, dialect, column, reported string) int {
	c.Helper()
	runtime := builtintest.Runtime()
	declared, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE TABLE t ("+column+");"), dialect, nil,
		sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	current, err := goschematodb.ToDBSchema(c.Context(), &declared, dialect, runtime)
	c.Assert(err, qt.IsNil)
	current.Tables[0].Columns[0].ColumnDefault = &reported
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &declared, current,
		catalog.ServerInfo{Dialect: dialect}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return len(diff.TablesModified)
}

// Some servers store a function a default calls without parentheses in another
// spelling. A declared default compares equal to the stored one, so a second
// apply plans nothing (stokaro/ptah#7652). Each reported value was read from
// the server the row names.
func TestCompareNiladicDefault_StoredSpelling(t *testing.T) {
	tests := []struct{ name, dialect, column, reported string }{
		{"PostgreSQL", platform.Postgres, "a text DEFAULT current_user", "CURRENT_USER"},
		{"SQL Server, CURRENT_USER", platform.SQLServer, "a nvarchar(100) DEFAULT current_user", "(user_name())"},
		{"SQL Server, SESSION_USER", platform.SQLServer, "a nvarchar(100) DEFAULT session_user", "(user_name())"},
		{"SQL Server, USER", platform.SQLServer, "a nvarchar(100) DEFAULT User", "(user_name())"},
		{"SQL Server, SYSTEM_USER", platform.SQLServer, "a nvarchar(100) DEFAULT SYSTEM_USER", "(suser_sname())"},
		{"SQL Server, in parentheses", platform.SQLServer, "a nvarchar(100) DEFAULT (current_user)", "(user_name())"},
		{"CockroachDB, current_user", platform.CockroachDB, "a text DEFAULT current_user", "current_user()"},
		{"CockroachDB, current_role", platform.CockroachDB, "a text DEFAULT current_role", "current_user()"},
		{"CockroachDB, user", platform.CockroachDB, "a text DEFAULT user", "current_user()"},
		{"CockroachDB, session_user", platform.CockroachDB, "a text DEFAULT session_user", "session_user()"},
		{"CockroachDB, current_schema", platform.CockroachDB, "a text DEFAULT current_schema", "current_schema()"},
		{"CockroachDB, current_catalog", platform.CockroachDB, "a text DEFAULT current_catalog", "current_database()"},
		{"MariaDB, current_user", platform.MariaDB, "a varchar(100) DEFAULT current_user", "current_user()"},
		{"MariaDB, current_role", platform.MariaDB, "a varchar(100) DEFAULT CURRENT_ROLE", "current_role()"},
		{"MariaDB, localtime", platform.MariaDB, "a varchar(100) DEFAULT localtime", "curtime()"},
		{"MariaDB, utc_timestamp", platform.MariaDB, "a varchar(100) DEFAULT utc_timestamp", "utc_timestamp()"},
		{"MySQL, localtime", platform.MySQL, "a datetime DEFAULT localtime", "CURRENT_TIMESTAMP"},
		{"MySQL, localtimestamp", platform.MySQL, "a datetime DEFAULT LOCALTIMESTAMP", "CURRENT_TIMESTAMP"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			modified := compareDeclaredDefault(c, test.dialect, test.column, test.reported)

			c.Assert(modified, qt.Equals, 0)
		})
	}
}

// The control: a string that spells the word, and another function, are still
// changes.
func TestCompareNiladicDefault_Changed(t *testing.T) {
	tests := []struct{ name, dialect, column, reported string }{
		{"PostgreSQL, the string", platform.Postgres, "a text DEFAULT current_user", "'current_user'::text"},
		{"SQL Server, the string", platform.SQLServer, "a nvarchar(100) DEFAULT current_user", "(N'current_user')"},
		{"SQL Server, a declared string", platform.SQLServer, "a nvarchar(100) DEFAULT 'current_user'", "(user_name())"},
		{"SQL Server, another function", platform.SQLServer, "a nvarchar(100) DEFAULT system_user", "(user_name())"},
		{"CockroachDB, another function", platform.CockroachDB, "a text DEFAULT current_user", "session_user()"},
		{"MariaDB, the string", platform.MariaDB, "a varchar(100) DEFAULT current_user", "'current_user'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			modified := compareDeclaredDefault(c, test.dialect, test.column, test.reported)

			c.Assert(modified, qt.Equals, 1)
		})
	}
}
