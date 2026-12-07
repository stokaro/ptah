package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// A CAST to CHAR that names no character set takes the session's, and the
// server stores the view with that set named. Each held body is what MySQL
// 26.10 or MariaDB 12.3 stores for the declaration on a session in the
// character set and collation of the row, so the plan of that session
// changes nothing. MariaDB writes BINARY after the set under a binary
// collation, utf8mb4_nopad_bin included; MySQL never does.
func TestMySQLViewCastSessionCharacterSet_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, dialect, charset, collation, declared, held string }{
		{
			name: "a latin1 session", dialect: "mysql", charset: "latin1", collation: "latin1_swedish_ci",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset latin1) AS `c` from `t`",
		},
		{
			name: "a latin1 session", dialect: "mariadb", charset: "latin1", collation: "latin1_swedish_ci",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset latin1) AS `c` from `t`",
		},
		{
			name: "a binary collation MySQL does not write", dialect: "mysql", charset: "utf8mb4", collation: "utf8mb4_0900_bin",
			declared: "SELECT CONVERT(s, CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4) AS `c` from `t`",
		},
		{
			name: "a binary collation", dialect: "mariadb", charset: "latin1", collation: "latin1_bin",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset latin1 binary) AS `c` from `t`",
		},
		{
			name: "a binary collation without pad", dialect: "mariadb", charset: "utf8mb4", collation: "utf8mb4_nopad_bin",
			declared: "SELECT CAST(s AS CHAR(10)) AS c FROM t",
			held:     "select cast(`t`.`s` as char(10) charset utf8mb4 binary) AS `c` from `t`",
		},
	} {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions(test.dialect, test.charset, test.collation),
				must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 0)
			c.Assert(diff.HasChanges(), qt.IsFalse)
		})
	}
}

// A stored character set the session that applies the plan would not write
// is a change: the view returns values in a set the declaration no longer
// produces there (stokaro/ptah#7105). Without a session read, no stored set is
// read as the declaration's. A CAST that names utf8mb4 itself is stored
// without BINARY under utf8mb4_bin, which MariaDB 12.3 measured.
func TestMySQLViewCastSessionCharacterSet_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, charset, collation, declared, held string }{
		{
			name: "a view a utf8mb4 session stored, planned on a latin1 one", dialect: "mysql", charset: "latin1", collation: "latin1_swedish_ci",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4) AS `c` from `t`",
		},
		{
			name: "a view a utf8mb4 session stored, planned on a latin1 one", dialect: "mariadb", charset: "latin1", collation: "latin1_swedish_ci",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4) AS `c` from `t`",
		},
		{
			name: "no session read", dialect: "mysql",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4) AS `c` from `t`",
		},
		{
			name: "a view without BINARY, planned on a binary collation", dialect: "mariadb", charset: "utf8mb4", collation: "utf8mb4_bin",
			declared: "SELECT CAST(s AS CHAR) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4) AS `c` from `t`",
		},
		{
			name: "a named set against BINARY", dialect: "mariadb", charset: "utf8mb4", collation: "utf8mb4_bin",
			declared: "SELECT CAST(s AS CHAR CHARACTER SET utf8mb4) AS c FROM t",
			held:     "select cast(`t`.`s` as char charset utf8mb4 binary) AS `c` from `t`",
		},
	} {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, held := mysqlLocalViewBodies(test.declared, test.held)

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, mysqlSessionOptions(test.dialect, test.charset, test.collation),
				must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, 1)
		})
	}
}
