// Package testpaths keeps the native directory flag and the Atlas paths
// positional separate while using one case loader on both surfaces.
package testpaths

import (
	"strings"

	"github.com/spf13/pflag"

	"ptah.run/migration/dbtest"
)

// Input names the documents selected for one run.
type Input struct {
	dir   string
	paths []string
}

// Mode determines which arguments a test command accepts.
type Mode uint8

const (
	// Directory selects a single test directory.
	Directory Mode = iota
	// Paths accepts files and directories in argument order.
	Paths
)

// Register accepts repeated paths only on the adapter's forwarding target.
func (in *Input) Register(flags *pflag.FlagSet, name string, mode Mode) {
	if mode == Paths {
		flags.StringArrayVar(&in.paths, name, []string{"./tests"}, "Test files or directories")
		return
	}
	flags.StringVar(&in.dir, name, "./tests", "Directory containing declarative test-case YAML files")
}

// Load reads the selection and checks case names across all documents.
func (in Input) Load(kind dbtest.AtlasTestKind, options ...dbtest.AtlasTestOption) ([]dbtest.Case, error) {
	if in.paths != nil {
		return dbtest.LoadCasePaths(in.paths, kind, options...)
	}
	return dbtest.LoadCasesOfKind(in.dir, kind, options...)
}

// String names the selection for a diagnostic.
func (in Input) String() string {
	if in.paths != nil {
		return strings.Join(in.paths, ", ")
	}
	return in.dir
}
