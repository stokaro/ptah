package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/safety"
)

// TestAssessSQL_ReadsAStringAsBothSessionsDo rates a statement with a backslash
// in a string. The text does not say whether the session that runs it has
// NO_BACKSLASH_ESCAPES in its sql_mode, so the rating is the more severe of the
// two readings. A reading that leaves a quote open is of no session that runs
// the statement, and an engine without that mode has one reading.
func TestAssessSQL_ReadsAStringAsBothSessionsDo(t *testing.T) {
	for _, test := range []struct {
		name, dialect, statement string
		want                     safety.Severity
	}{
		{"a drop behind a string that ends with a backslash", "mysql", `ALTER TABLE users COMMENT = 'x\', DROP COLUMN email`, safety.Destructive},
		{"the same on MariaDB", "mariadb", `ALTER TABLE users COMMENT = 'x\', DROP COLUMN email`, safety.Destructive},
		{"a drop in front of the string", "mysql", `ALTER TABLE users DROP COLUMN email, COMMENT = 'x\', ADD INDEX i (id)`, safety.Destructive},
		{"a string that only an escape closes", "mysql", `ALTER TABLE users COMMENT = 'x\', DROP COLUMN email'`, safety.Safe},
		{"a string with a backslash inside", "mysql", `ALTER TABLE users COMMENT = 'x\n, DROP COLUMN email'`, safety.Safe},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), test.dialect, []string{test.statement})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0].Severity, qt.Equals, test.want, qt.Commentf("%s", got[0].Reason))
		})
	}
}
