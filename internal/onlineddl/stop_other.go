//go:build !unix

package onlineddl

import "os/exec"

// CommandContext keeps its default cancellation on systems without SIGTERM.
func gracefulStop(_ *exec.Cmd)     {}
func stoppedBySignal(_ error) bool { return false }
