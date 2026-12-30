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

func TestCompareMySQLColumnDefault(t *testing.T) {
	for _, test := range []struct {
		column, reported string
		modified         int
	}{
		{"a decimal(12,2) unsigned DEFAULT 0", "0.00", 0},
		{"a decimal(12,2) unsigned DEFAULT 2.5", "2.50", 0},
		{"a double DEFAULT 0.0", "0", 0},
		{"a float DEFAULT 1.0", "1", 0},
		{"a int DEFAULT 1.0", "1", 0},
		{"a int DEFAULT 007", "7", 0},
		{"a int DEFAULT TRUE", "1", 0},
		{"a tinyint(1) DEFAULT '01'", "1", 0},
		{"a int(5) zerofill DEFAULT 7", "00007", 0},
		{"a bit(4) DEFAULT 5", "b'101'", 0},
		{"a bit(1) DEFAULT 0", "b'0'", 0},
		{"a bit(1) DEFAULT TRUE", "b'1'", 0},
		{"a year DEFAULT '20'", "2020", 0},
		{"a year DEFAULT '70'", "1970", 0},
		{"a enum('a','b') COLLATE utf8mb4_general_ci DEFAULT 'A'", "a", 0},
		{"a datetime DEFAULT '2020-01-01'", "2020-01-01 00:00:00", 0},
		{"a datetime(3) DEFAULT '2020-01-01 00:00:00'", "2020-01-01 00:00:00.000", 0},
		{"a timestamp(6) DEFAULT '1970-01-02 00:00:01'", "1970-01-02 00:00:01.000000", 0},
		{"a time DEFAULT '10:00'", "10:00:00", 0},
		{"a date DEFAULT '20200101'", "2020-01-01", 0},
		{"a binary(16) DEFAULT (UUID_TO_BIN(UUID()))", "uuid_to_bin(uuid())", 0},
		{"a varbinary(8) DEFAULT (RANDOM_BYTES(8))", "random_bytes(8)", 0},
		{"a datetime DEFAULT (UTC_TIMESTAMP())", "utc_timestamp()", 0},
		{"a datetime DEFAULT (UTC_TIMESTAMP)", "utc_timestamp()", 0},
		{"a date DEFAULT (UTC_DATE())", "utc_date()", 0},
		{"a decimal(12,2) unsigned DEFAULT 0", "0.01", 1},
		{"a bigint unsigned DEFAULT 9007199254740993", "9007199254740992", 1},
		{"a bit(1) DEFAULT 1", "b'0'", 1},
		{"a enum('a','A') COLLATE utf8mb4_bin DEFAULT 'A'", "a", 1},
		{"a datetime DEFAULT '2020-01-01'", "2020-01-02 00:00:00", 1},
		{"a datetime(3) DEFAULT '2020-01-01 00:00:00'", "2020-01-01 00:00:00.001", 1},
		{"a binary(16) DEFAULT 'random_bytes(8)'", "random_bytes(8)", 1},
		{"a binary(16) DEFAULT (UUID_TO_BIN(UUID()))", "random_bytes(16)", 1},
		{"a datetime DEFAULT (UTC_TIMESTAMP())", "CURRENT_TIMESTAMP", 1},
	} {
		t.Run(test.column+" reported "+test.reported, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(compareDeclaredDefault(c, platform.MySQL, test.column, test.reported), qt.Equals, test.modified)
		})
	}
}
