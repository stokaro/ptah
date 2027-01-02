//go:build !unix && !windows

package dbcontainer

// failWritesToAClosedPipe does nothing on a platform without SIGPIPE, where a
// write to a closed pipe returns an error already.
func failWritesToAClosedPipe() (restore func()) { return func() {} }
