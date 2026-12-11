//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package processcapture

// White-box testing required: killGroup decides from the kernel's answer to a
// group kill, and the answer that matters, EPERM for a group still exiting, is
// a race a black-box test reaches only under load and only on macOS.

import (
	"slices"
	"syscall"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// scriptedKill answers each group kill with the next error of answers and
// records what it was asked. Its clock starts at a fixed instant and moves
// only when it pauses: by the pause asked for, or by pauseTakes when that is
// longer, as a pause does on a loaded machine.
type scriptedKill struct {
	answers    []error
	pauseTakes time.Duration
	clock      time.Time
	pids       []int
	signals    []syscall.Signal
	pauses     []time.Duration
}

func (k *scriptedKill) kill(pid int, sig syscall.Signal) error {
	k.pids = append(k.pids, pid)
	k.signals = append(k.signals, sig)
	return k.answers[len(k.pids)-1]
}

func (k *scriptedKill) now() time.Time { return k.clock }

func (k *scriptedKill) pause(d time.Duration) {
	k.pauses = append(k.pauses, d)
	k.clock = k.clock.Add(max(d, k.pauseTakes))
}

func TestKillGroup_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		answers    []error
		retryFor   time.Duration
		wantCalls  int
		wantPauses int
	}{
		{
			name:      "a group with members",
			answers:   []error{nil},
			wantCalls: 1,
		},
		{
			name:      "an empty group",
			answers:   []error{syscall.ESRCH},
			wantCalls: 1,
		},
		{
			name:       "a group still exiting",
			answers:    []error{syscall.EPERM, syscall.EPERM, syscall.ESRCH},
			retryFor:   time.Second,
			wantCalls:  3,
			wantPauses: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			k := &scriptedKill{answers: tt.answers}

			err := killGroup(k.kill, 42, tt.retryFor, k.now, k.pause)

			c.Assert(err, qt.IsNil)
			c.Assert(k.pids, qt.DeepEquals, slices.Repeat([]int{-42}, tt.wantCalls))
			c.Assert(k.signals, qt.DeepEquals, slices.Repeat([]syscall.Signal{syscall.SIGKILL}, tt.wantCalls))
			c.Assert(k.pauses, qt.HasLen, tt.wantPauses)
			c.Assert(k.pauses, qt.All(qt.Equals), exitingGroupPause)
		})
	}
}

func TestKillGroup_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		answers    []error
		retryFor   time.Duration
		pauseTakes time.Duration
		wantErr    error
		wantCalls  int
		wantPauses int
	}{
		{
			name:      "a member it may not signal, with no retry",
			answers:   []error{syscall.EPERM},
			wantErr:   syscall.EPERM,
			wantCalls: 1,
		},
		{
			name:       "a member it may not signal, past the retry",
			answers:    []error{syscall.EPERM, syscall.EPERM, syscall.EPERM, syscall.EPERM},
			retryFor:   3 * time.Millisecond,
			wantErr:    syscall.EPERM,
			wantCalls:  4,
			wantPauses: 3,
		},
		{
			name:       "a member it may not signal, on a machine whose pauses overrun",
			answers:    slices.Repeat([]error{syscall.EPERM}, 40),
			retryFor:   30 * time.Millisecond,
			pauseTakes: 10 * time.Millisecond,
			wantErr:    syscall.EPERM,
			wantCalls:  4,
			wantPauses: 3,
		},
		{
			name:      "another error",
			answers:   []error{syscall.EINVAL},
			retryFor:  time.Second,
			wantErr:   syscall.EINVAL,
			wantCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			k := &scriptedKill{answers: tt.answers, pauseTakes: tt.pauseTakes}

			err := killGroup(k.kill, 42, tt.retryFor, k.now, k.pause)

			c.Assert(err, qt.ErrorIs, tt.wantErr)
			c.Assert(k.pids, qt.HasLen, tt.wantCalls)
			c.Assert(k.pauses, qt.HasLen, tt.wantPauses)
		})
	}
}
