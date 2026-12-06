//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package schemasource_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemasource"
)

// lifelineBound is how long a test waits for a descendant to dial its
// lifeline and then to die. A descendant Run kills dies at once, however
// slow the machine; the bound only keeps a failing test from waiting for the
// test binary's timeout.
const lifelineBound = 30 * time.Second

// lifeline is a loopback connection between the test and a descendant of the
// schema command. The descendant dials it before anything else and never
// closes it, so the test's end reads EOF, or a reset, when the descendant dies,
// whatever kills it. The tests wait for that event rather than for a fixed
// time, so a kill delayed by a loaded machine still passes, and a descendant
// Run leaves running fails.
type lifeline struct {
	address string
	started string
	held    chan net.Conn
}

// newLifeline listens for the descendant's connection. Once the test holds
// it, the lifeline writes the started file the helper waits for and calls
// onHeld, in that order: nothing can end the command before the test holds
// the descendant's end.
func newLifeline(c *qt.C, onHeld func()) *lifeline {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	l := &lifeline{
		address: listener.Addr().String(),
		started: filepath.Join(c.TempDir(), "started"),
		held:    make(chan net.Conn, 1),
	}
	go l.hold(listener, onHeld)
	c.Cleanup(func() {
		_ = listener.Close()
		select {
		case conn := <-l.held:
			_ = conn.Close()
		default:
		}
	})
	return l
}

func (l *lifeline) hold(listener net.Listener, onHeld func()) {
	conn, err := listener.Accept()
	if err != nil {
		return
	}
	l.held <- conn
	_ = os.WriteFile(l.started, nil, 0o600)
	onHeld()
}

// env names the lifeline and the started file to the helper and to the
// descendant it starts.
func (l *lifeline) env() []string {
	return []string{
		"SCHEMASOURCE_LIFELINE=" + l.address,
		"SCHEMASOURCE_STARTED_FILE=" + l.started,
	}
}

// end waits for the descendant to die and returns nil once it has. It returns
// an error when the descendant never dialed, or is still running when
// lifelineBound passes.
func (l *lifeline) end() error {
	var conn net.Conn
	select {
	case conn = <-l.held:
	case <-time.After(lifelineBound):
		return errors.New("the descendant never dialed its lifeline")
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(lifelineBound)); err != nil {
		return err
	}
	n, err := conn.Read(make([]byte, 1))
	switch {
	case n > 0:
		return errors.New("the descendant wrote to its lifeline")
	case errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("the descendant was still running %s after Run returned", lifelineBound)
	default:
		return nil
	}
}

// TestRun_CanceledCommandKillsDescendantHoldingItsOutput cancels the command
// once its descendant runs. The descendant holds the command's output, so
// Run returns only after it has ended the whole process tree. Cancellation
// and the Timeout deadline end the tree the same way; cancellation is the
// trigger here because the test decides when it happens, and a deadline can
// pass before the descendant exists.
func TestRun_CanceledCommandKillsDescendantHoldingItsOutput(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	c.Cleanup(cancel)
	lifeline := newLifeline(c, cancel)

	_, err := schemasource.Run(ctx, noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  append(helperEnv("orphan"), lifeline.env()...),
	})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(lifeline.end(), qt.IsNil)
}

// TestRun_SuccessfulCommandKillsDetachedDescendant lets the command print its
// schema and exit while a descendant that shares none of its output still
// runs: Run ends the descendant too.
func TestRun_SuccessfulCommandKillsDetachedDescendant(t *testing.T) {
	c := qt.New(t)
	lifeline := newLifeline(c, func() {})

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  append(helperEnv("orphan-detached-sql"), lifeline.env()...),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(lifeline.end(), qt.IsNil)
}
