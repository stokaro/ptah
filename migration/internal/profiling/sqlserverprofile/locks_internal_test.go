package sqlserverprofile

// White-box testing required: the lock classification is private to the DMV scanner.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestTableLockConflictsWithWriter(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		blocks bool
	}{
		{"S", true}, {"U", true}, {"X", true}, {"SIX", true}, {"SIU", true}, {"UIX", true}, {"BU", true}, {"Sch-M", true}, {"IS", false}, {"IX", false}, {"Sch-S", false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(blocksTableWrites("OBJECT", tc.mode), qt.Equals, tc.blocks)
			c.Assert(blocksTableWrites("PAGE", tc.mode), qt.IsFalse)
		})
	}
}
