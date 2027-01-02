package root_test

import (
	"encoding/json"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/errorkind"
)

func TestNativeJSONFailure(t *testing.T) {
	c := qt.New(t)
	missing := filepath.Join(c.TempDir(), "missing.sql")
	const marker = "private-value"
	endpoint := url.URL{Scheme: "postgres", User: url.UserPassword("test", marker), Host: "127.0.0.1:1", Path: "/db", RawQuery: "sslmode=disable"}
	bad := endpoint.String()
	for _, args := range [][]string{
		{"sql", "lint", "--format", "json", "--dialect", "postgres", missing},
		{"migrations", "lint", "--format", "json", "--migrations-dir", missing},
		{"migrations", "log", "--format=json", "--db-url", bad},
		{"db", "capabilities", "--format", "json", "--db-url", bad},
		{"db", "verify", "--format", "json", "--db-url", bad},
		{"schema", "inspect", "--format", "json", "--db-url", bad},
		{"schema", "security", "--format", "json", "--db-url", bad},
		{"schema", "diff", "--format", "json", "--from", bad, "--to", bad},
	} {
		command := strings.Join(args[:2], " ")
		t.Run(command, func(t *testing.T) {
			c := qt.New(t)
			stdout, stderr, code := runRoot(c, args...)
			c.Assert(code, qt.Equals, 2)
			c.Assert(stdout+stderr, qt.Not(qt.Contains), marker)
			c.Assert(stderr, qt.Contains, "error: ")
			var report errorkind.Failure
			c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(report.Command, qt.Equals, command)
			c.Assert(report.ContractVersion, qt.Equals, 1)
			c.Assert(report.Error.Message, qt.Not(qt.Equals), "")
			c.Assert(stderr, qt.Contains, report.Error.Message)
		})
	}
}
