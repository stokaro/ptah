package testutils_test

import (
	"context"
	"net"
	"syscall"
)

// Go enables SO_REUSEADDR on listeners. Darwin lets a listener with that
// option explicitly reuse a connected client port. Test the reservation
// without asking for reuse, as with automatic port allocation.
func exclusiveListen(ctx context.Context, address string) (net.Listener, error) {
	cfg := net.ListenConfig{Control: func(_, _ string, raw syscall.RawConn) error {
		var optionErr error
		if err := raw.Control(func(fd uintptr) {
			optionErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 0)
		}); err != nil {
			return err
		}
		return optionErr
	}}
	return cfg.Listen(ctx, "tcp", address)
}
