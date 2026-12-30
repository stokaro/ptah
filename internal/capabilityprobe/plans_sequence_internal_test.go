package capabilityprobe

// White-box testing required: the public matrix omits the reasons the
// per-engine probe plan records for a capability it cannot exercise.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

func TestSequenceControlExplainsTheDialect(t *testing.T) {
	c := qt.New(t)
	mysql := mysqlFamilyPlan(platform.MySQL)
	maria := mysqlFamilyPlan(platform.MariaDB)
	c.Assert(mysql.undecided[capability.SequenceStartCounterOnly], qt.Contains, "MySQL has no CREATE SEQUENCE")
	c.Assert(maria.undecided[capability.SequenceStartCounterOnly], qt.Contains, "MariaDB supports CREATE SEQUENCE")
	_, skipped := maria.undecided[capability.Sequences]
	c.Assert(skipped, qt.IsFalse)
}
