package main

// White-box testing required: the command tree of this program is unexported, and
// the property under test is that a refused run leaves the page as it is.

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestStatusCommand_LeavesThePageWhenItCannotReportARun(t *testing.T) {
	provenance := []string{
		"--measured", "2026-12-01T00:00:00Z", "--commit", "abc", "--run-id", "1", "--run-url", "https://ci.example/1",
	}
	for _, tt := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"no results", provenance, `no cell result under ".*": the published page stays as it is`},
		{"no provenance", nil, `a status page has to say which run it reports; missing: the time of the run, the commit, the run id, the run URL`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			page := filepath.Join(t.TempDir(), "status.md")
			c.Assert(os.WriteFile(page, []byte("the last answer\n"), 0o600), qt.IsNil)
			cmd := newStatusCommand()
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			cmd.SetArgs(append([]string{"--tier", "2", "--results", t.TempDir(), "--out", page}, tt.args...))

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			kept, readErr := os.ReadFile(page)
			c.Assert(readErr, qt.IsNil)
			c.Assert(string(kept), qt.Equals, "the last answer\n")
		})
	}
}
