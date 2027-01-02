package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

func TestSplitStatementsWithCommentsForDialect_TemporaryTrigger(t *testing.T) {
	for _, modifier := range []string{"TEMP", "TEMPORARY"} {
		t.Run(modifier, func(t *testing.T) {
			c := qt.New(t)
			trigger := "CREATE " + modifier + " TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO l VALUES (NEW.a); END"
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(trigger+"; INSERT INTO t VALUES (1);", "sqlite"), qt.DeepEquals, []string{trigger, "INSERT INTO t VALUES (1)"})
		})
	}
}
