package root_test

import (
	"net"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// The listener completes the TCP handshake but never replies to PostgreSQL.
// Closing it bounds the test even if a command loses its timeout.
func TestDatabaseReportsBoundEachConnection(t *testing.T) {
	c := qt.New(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	defer listener.Close()
	stop := time.AfterFunc(15*time.Second, func() { _ = listener.Close() })
	defer stop.Stop()
	url := "postgres://test@" + listener.Addr().String() + "/report?sslmode=disable"
	t.Setenv("PTAH_CONNECT_TIMEOUT", "150ms")
	for _, verb := range []string{"stats", "security", "lineage"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			_, stderr, code := runRoot(c, "schema", verb, "--db-url", url)
			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(stderr, qt.Matches, `(?is).*(timeout|deadline exceeded).*`)
		})
	}
	out, stderr, code := runRoot(c, "db", "vulnerabilities", "--db-url", url,
		"--db-url", "sqlite:///:memory:", "--advisory-source", "bundled", "--connect-timeout", "500ms", "--fail-on", "none", "--format", "json")
	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stderr, qt.Matches, `(?is).*(timeout|deadline exceeded).*`)
	c.Assert(out, qt.Contains, "database connection failed")
	c.Assert(out, qt.Matches, `(?s).*"product":\s*"sqlite".*`)
}
