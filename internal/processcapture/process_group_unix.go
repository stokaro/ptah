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
	return killGroup(syscall.Kill, tree.processGroupID, exitingGroupRetry, time.Sleep)
}

// exitingGroupPause is the wait between two kills of a group the kernel
// reports as exiting.
const exitingGroupPause = time.Millisecond

// killGroup sends SIGKILL to every member of the process group pgid through
// kill. ESRCH means no member is left, which is success.
//
// EPERM is retried, pausing between attempts, until the pauses add up to
// retryFor. On macOS the kernel answers EPERM for a group whose last member is
// still being torn down, then ESRCH once it is gone, so a program that exited
// normally would otherwise be reported as failed. An EPERM that outlasts
// retryFor is returned: then a member exists that this process may not signal.
// Where retryFor is zero, EPERM is returned at once.
func killGroup(kill func(int, syscall.Signal) error, pgid int, retryFor time.Duration, pause func(time.Duration)) error {
	var waited time.Duration
	for {
		err := kill(-pgid, syscall.SIGKILL)
		switch {
		case errors.Is(err, syscall.ESRCH):
			return nil
		case errors.Is(err, syscall.EPERM) && waited < retryFor:
			pause(exitingGroupPause)
			waited += exitingGroupPause
		default:
			return err
		}
	}
}

func (unixProcessTree) close() error { return nil }
