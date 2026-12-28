package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// TestReadAccountGrantee_HappyPath reads a MySQL-family grantee written as an
// account on host %, the form SHOW GRANTS and mysqldump write, as the
// principal its user names. Measured on MySQL 26.10 and MariaDB 12.3, each
// spelling grants to the account u@%, as TO u does (stokaro/ptah#7130).
func TestReadAccountGrantee_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, role string
	}{
		{name: "single quotes", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u'@'%';", role: "u"},
		{name: "backticks", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO `u`@`%`;", role: "u"},
		{name: "double quotes", dialect: platform.MySQL, sql: `GRANT SELECT ON t TO "u"@"%";`, role: "u"},
		{name: "a bare user", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO u@'%';", role: "u"},
		{name: "space before the @", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u' @'%';", role: "u"},
		{name: "no host", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u';", role: "u"},
		{name: "MariaDB", dialect: platform.MariaDB, sql: "GRANT SELECT ON t TO 'u'@'%';", role: "u"},
		{name: "an escaped quote in the user", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u''s'@'%';", role: "u's"},
		{name: "a backtick in the user", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u`s'@'%';", role: "u`s"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE t (a INT);\n"+test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Grants, qt.HasLen, 1)
			c.Assert(database.Grants[0].Role, qt.Equals, test.role)
			c.Assert(database.Grants[0].Privileges, qt.DeepEquals, []string{"SELECT"})
		})
	}
}

// TestReadAccountGranteeInRevoke_HappyPath reads the account form after
// REVOKE ... FROM and in a list of grantees.
func TestReadAccountGranteeInRevoke_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE TABLE t (a INT);\n"+
		"GRANT SELECT, INSERT ON t TO 'u'@'%', `v`@'%';\n"+
		"REVOKE INSERT ON t FROM 'u'@'%';\n"), platform.MySQL)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Grants, qt.HasLen, 2)
	c.Assert(database.Grants[0].Role, qt.Equals, "u")
	c.Assert(database.Grants[0].Privileges, qt.DeepEquals, []string{"SELECT"})
	c.Assert(database.Grants[1].Role, qt.Equals, "v")
	c.Assert(database.Grants[1].Privileges, qt.DeepEquals, []string{"SELECT", "INSERT"})
}

// TestReadAccountGrantee_FailurePath refuses an account a declaration cannot
// name: one on another host, whose name u@localhost would be the account
// 'u@localhost'@'%', the anonymous user, and a host the server refuses after
// a space (Error 1064 on MySQL 26.10 and MariaDB 12.3). A target whose
// grantees are not accounts refuses the form at the string.
func TestReadAccountGrantee_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "another host", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u'@'localhost';",
			wantErr: `(?s).*grantee ` + "`u`" + `@localhost names an account on host "localhost", which a declaration cannot name.*`,
		},
		{
			name: "another host, bare", dialect: platform.MariaDB, sql: "GRANT SELECT ON t TO u@localhost;",
			wantErr: `(?s).*grantee u@localhost names an account on host "localhost".*`,
		},
		{
			name: "the anonymous user", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO ''@'%';",
			wantErr: `(?s).*expected the user name of an account, got ''.*`,
		},
		{
			name: "a space after the @", dialect: platform.MySQL, sql: "GRANT SELECT ON t TO 'u'@ '%';",
			wantErr: `(?s).*expected the host of the account right after @, got Whitespace.*`,
		},
		{
			name: "PostgreSQL", dialect: platform.Postgres, sql: "GRANT SELECT ON t TO 'u'@'%';",
			wantErr: `(?s).*expected grantee role: expected identifier, got String.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE t (a INT);\n"+test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Grants, qt.HasLen, 0)
		})
	}
}

func TestReadDatabaseGrantLiteral(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.Read([]byte("GRANT SELECT ON `sales\\_us\\%`.* TO r;\nREVOKE INSERT ON `sales\\_us\\%`.* FROM r;"), dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(database.Grants, qt.HasLen, 1)
			c.Assert(database.Grants[0].OnSchema, qt.Equals, "sales_us%")
			c.Assert(database.RevokedGrants, qt.HasLen, 1)
			c.Assert(database.RevokedGrants[0].OnSchema, qt.Equals, "sales_us%")
		})
	}
}
