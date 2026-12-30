//go:build !darwin

package testutils_test

import (
	"context"
	"net"
)

func exclusiveListen(_ context.Context, address string) (net.Listener, error) {
	return net.Listen("tcp", address)
}
