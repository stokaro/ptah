//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package processcapture

import (
	"errors"
	"os/exec"
	"syscall"
	"time"
)

func prepareProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

type unixProcessTree struct {
	processGroupID int
}

func attachProcessTree(cmd *exec.Cmd) (processTree, error) {
	return unixProcessTree{processGroupID: cmd.Process.Pid}, nil
}

func (tree unixProcessTree) terminate() error {
	return killGroup(syscall.Kill, tree.processGroupID, exitingGroupRetry, time.Now, time.Sleep)
}

// exitingGroupPause is the wait between two kills of a group the kernel
// reports as exiting.
const exitingGroupPause = time.Millisecond

// killGroup sends SIGKILL to every member of the process group pgid through
// kill. ESRCH means no member is left, which is success.
//
// EPERM is retried, pausing between attempts, until retryFor has passed on
// the clock now reads. On macOS the kernel answers EPERM for a group whose last
// member is still being torn down, then ESRCH once it is gone, so a program
// that exited normally would otherwise be reported as failed. An EPERM that
// outlasts retryFor is returned: then a member exists that this process may
// not signal. Where retryFor is zero, EPERM is returned at once.
//
// The bound is a deadline rather than a count of pauses: a pause on a loaded
// machine lasts longer than it asks for, and summing what the pauses asked for
// would stretch the window well past retryFor.
func killGroup(
	kill func(int, syscall.Signal) error,
	pgid int,
	retryFor time.Duration,
	now func() time.Time,
	pause func(time.Duration),
) error {
	deadline := now().Add(retryFor)
	for {
		err := kill(-pgid, syscall.SIGKILL)
		switch {
		case errors.Is(err, syscall.ESRCH):
			return nil
		case errors.Is(err, syscall.EPERM) && now().Before(deadline):
			pause(exitingGroupPause)
		default:
			return err
		}
	}
}

func (unixProcessTree) close() error { return nil }
