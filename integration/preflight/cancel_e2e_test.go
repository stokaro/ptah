//go:build integration && unix

package preflight_test

import (
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/preflight"
)

// A connection proves the shell started the helper, and EOF proves the
// helper stopped even when it did not inherit either output pipe.
func TestMain(m *testing.M) {
	if value := os.Getenv("HOOK_CHILD_PORT"); value != "" {
		port, err := strconv.Atoi(value)
		if err != nil {
			os.Exit(1)
		}
		conn, err := net.DialTCP("tcp", nil, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
		if err != nil {
			os.Exit(1)
		}
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = io.Copy(io.Discard, conn)
		_ = conn.Close()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestCommandHook_InterruptStopsChild(t *testing.T) {
	for _, test := range []struct{ name, redirect string }{{"inherited", ""}, {"redirected", " >/dev/null 2>&1"}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			exe, err := os.Executable()
			c.Assert(err, qt.IsNil)
			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			c.Assert(err, qt.IsNil)
			defer listener.Close()
			c.Assert(listener.SetDeadline(time.Now().Add(10*time.Second)), qt.IsNil)
			t.Setenv("HOOK_CHILD_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
			t.Setenv("HOOK_CHILD_EXECUTABLE", exe)
			ctx, cancel := context.WithCancel(c.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := (preflight.Runner{}).Execute(ctx, preflight.Options{
					Direction: preflight.DirectionUp,
					Command:   "\"$HOOK_CHILD_EXECUTABLE\"" + test.redirect + "; true",
				})
				done <- err
			}()
			child, err := listener.Accept()
			c.Assert(err, qt.IsNil)
			defer child.Close()
			cancel()
			c.Assert(child.SetReadDeadline(time.Now().Add(4*time.Second)), qt.IsNil)
			_, err = child.Read(make([]byte, 1))
			c.Assert(err, qt.ErrorIs, io.EOF)
			c.Assert(<-done, qt.ErrorIs, context.Canceled)
		})
	}
}
