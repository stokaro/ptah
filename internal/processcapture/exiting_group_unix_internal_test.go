//go:build aix || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package processcapture

// White-box testing required: the retry window is a per-platform constant, and
// EPERM from a group kill is reached through the public API only with a member
// owned by another user.

import (
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestKillGroup_ReportsEPERMAtOnceOutsideDarwin pins that EPERM, which names a
// live member here, is not waited out.
func TestKillGroup_ReportsEPERMAtOnceOutsideDarwin(t *testing.T) {
	c := qt.New(t)
	k := &scriptedKill{answers: []error{syscall.EPERM}}

	err := killGroup(k.kill, 42, exitingGroupRetry, k.now, k.pause)

	c.Assert(err, qt.ErrorIs, syscall.EPERM)
	c.Assert(k.pauses, qt.HasLen, 0)
}
