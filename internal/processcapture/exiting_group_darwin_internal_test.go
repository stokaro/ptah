//go:build darwin

package processcapture

// White-box testing required: the retry window is a per-platform constant, and
// the race it covers is reached through the public API only under load.

import (
	"slices"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestKillGroup_OutlastsAnExitingGroupOnDarwin answers with as many EPERMs as
// the longest exit measured, 36, before the group is gone.
func TestKillGroup_OutlastsAnExitingGroupOnDarwin(t *testing.T) {
	c := qt.New(t)
	k := &scriptedKill{answers: append(slices.Repeat([]error{syscall.EPERM}, 36), syscall.ESRCH)}

	err := killGroup(k.kill, 42, exitingGroupRetry, k.now, k.pause)

	c.Assert(err, qt.IsNil)
	c.Assert(k.pids, qt.HasLen, 37)
}
