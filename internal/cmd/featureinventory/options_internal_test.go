package main

// White-box testing required: the options are read in package main, and a run that
// ignores one of them differs from a correct run only in what it reports.

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestRun_RefusesAnOptionWithoutEffect(t *testing.T) {
	for _, tt := range []struct {
		name    string
		opts    options
		wantErr string
	}{
		{"an unknown format", options{root: ".", format: "yaml"}, `unknown --format "yaml": expected json or md`},
		{"a table that is written", options{root: ".", format: "md", write: true}, `--write writes the JSON inventory.*`},
		{"a listing that is written", options{root: ".", format: "json", write: true, listLedger: true}, `--write cannot be combined.*`},
		{"a listing as a table", options{root: ".", format: "md", listBoundary: true}, `--format md prints the inventory.*`},
		{"a self-test of another tree", options{root: "other", format: "json", selftest: true}, `--selftest reads its own fixtures.*`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(run(tt.opts), qt.ErrorMatches, tt.wantErr)
		})
	}
}

// The directory exists and holds no repository, so a run that read this tree instead
// would succeed.
func TestRun_ReadsTheRepositoryRootNames(t *testing.T) {
	c := qt.New(t)
	other := t.TempDir()
	t.Chdir(filepath.Join("..", "..", ".."))

	err := run(options{root: other, format: "json"})

	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(err, qt.ErrorMatches, `open go.mod: .*`)
}

func TestRun_RefusesARootThatDoesNotExist(t *testing.T) {
	c := qt.New(t)
	missing := filepath.Join(t.TempDir(), "missing")

	err := run(options{root: missing, format: "json", write: true})

	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(err, qt.ErrorMatches, `--root: .*`)
}
