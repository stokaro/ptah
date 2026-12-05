package databasedefaults_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/databasedefaults"
)

// TestOf_HappyPath reads the statement a MySQL or MariaDB plan writes for a
// changed database character set or collation, in the spellings the servers
// accept, as a change of the defaults of the database it names, or of the
// session's database where it names none. A plan rehearsal leaves it out;
// rehearsed, the replay guard refuses every ALTER DATABASE, and a declared
// database character set cannot be applied with a --dev-url.
func TestOf_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		dialect   string
		database  string
	}{
		{
			name:      "the planned character set",
			statement: "ALTER DATABASE `cs2` CHARACTER SET latin1",
			dialect:   "mysql",
			database:  "cs2",
		},
		{
			name:      "a character set and a collation",
			statement: "ALTER DATABASE `app` CHARACTER SET latin1 COLLATE latin1_swedish_ci;",
			dialect:   "mariadb",
			database:  "app",
		},
		{
			name:      "SCHEMA, DEFAULT, CHARSET and an equals sign",
			statement: "alter schema app default charset = 'utf8mb4' default collate = utf8mb4_bin",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "no database named",
			statement: "ALTER DATABASE COLLATE utf8mb4_bin",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "a quoted name with a backtick in it",
			statement: "ALTER DATABASE `a``b` CHARACTER SET latin1",
			dialect:   "mysql",
			database:  "a`b",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(databasedefaults.Of(test.statement, test.dialect, test.database), qt.IsTrue)
		})
	}
}

// TestOf_FailurePath answers false for a statement that does anything beyond
// the defaults of the database, which the rehearsal keeps for the replay guard
// to judge, and for every statement of a dialect whose plan changes no
// database's defaults.
func TestOf_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		dialect   string
		database  string
	}{
		{
			name:      "another database",
			statement: "ALTER DATABASE `other` CHARACTER SET latin1",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "another database in another case",
			statement: "ALTER DATABASE App CHARACTER SET latin1",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "encryption",
			statement: "ALTER DATABASE app CHARACTER SET latin1 ENCRYPTION = 'Y'",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "read only",
			statement: "ALTER DATABASE app READ ONLY = 1",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "a comment",
			statement: "ALTER DATABASE app COMMENT = 'x'",
			dialect:   "mariadb",
			database:  "app",
		},
		{
			name:      "a second statement",
			statement: "ALTER DATABASE app CHARACTER SET latin1; DROP TABLE t",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "a name and no clause",
			statement: "ALTER DATABASE app",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "a clause with no value",
			statement: "ALTER DATABASE app CHARACTER SET",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "an upgrade of the directory name",
			statement: "ALTER DATABASE `#mysql50#a-b` UPGRADE DATA DIRECTORY NAME",
			dialect:   "mariadb",
			database:  "#mysql50#a-b",
		},
		{
			name:      "a table",
			statement: "ALTER TABLE t CHARACTER SET latin1",
			dialect:   "mysql",
			database:  "app",
		},
		{
			name:      "a dialect whose plan changes no database's defaults",
			statement: "ALTER DATABASE app CHARACTER SET latin1",
			dialect:   "postgres",
			database:  "app",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(databasedefaults.Of(test.statement, test.dialect, test.database), qt.IsFalse)
		})
	}
}
