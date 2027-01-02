package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratorext/mysql"
)

const tidbVersion = "8.0.11-TiDB-v8.5.8"

func TestChecksValidate_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, assertion, version string }{
		{"a user function on MySQL", "SELECT nextval('s') > 0", "8.4.13"},
		{"the value of the session", "SELECT LASTVAL(s) > 0", tidbVersion},
		{"a column of that name", "SELECT COUNT(nextval) = 0 FROM t", tidbVersion},
		{"a column before a parenthesis", "SELECT COUNT(*) = 0 FROM t WHERE nextval IN (1, 2)", tidbVersion},
		{"a literal", "SELECT COUNT(*) = 0 FROM t WHERE a = 'NEXTVAL(s)'", tidbVersion},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysql.MySQL().Checks.Validate(test.assertion, test.version), qt.IsNil)
		})
	}
}

// TiDB keeps the move of a sequence after the rollback of the check.
func TestChecksValidate_FailurePath(t *testing.T) {
	for _, assertion := range []string{
		"SELECT NEXTVAL(s) > 0", "SELECT nextval /* c */ (s) > 0", "SELECT SETVAL(s, 9) IS NULL", "SELECT NEXT VALUE FOR s > 0",
		"SELECT `nextval`(s) > 0",
	} {
		t.Run(assertion, func(t *testing.T) {
			c := qt.New(t)
			err := mysql.MySQL().Checks.Validate(assertion, tidbVersion)
			c.Assert(err, qt.ErrorMatches, "check assertion must not move a TiDB sequence with NEXTVAL, SETVAL or NEXT VALUE FOR")
		})
	}
}
