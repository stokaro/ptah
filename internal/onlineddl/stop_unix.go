//go:build unix

package onlineddl

import (
	"errors"
	"os/exec"
	"syscall"
)

// Give the tool a chance to remove its triggers. WaitDelay bounds the wait.
func gracefulStop(cmd *exec.Cmd) {
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
}

func stoppedBySignal(err error) bool {
	exit, ok := errors.AsType[*exec.ExitError](err)
	return ok && exit.ExitCode() == -1
}
