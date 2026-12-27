package dbcli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/readscope"
)

// TestWithExcludeAdvice says how to leave an object out where the command has the
// flag, and says nothing where it does not. A refusal that names a flag the
// command lacks sends the user in a circle.
func TestWithExcludeAdvice(t *testing.T) {
	refused := readscope.Partial{Subject: `table "dbo.price"`, States: "is system-versioned", Selectors: []string{"dbo.price", "dbo.price_history"}}
	with, without := &cobra.Command{}, &cobra.Command{}
	var exclude []string
	dbcli.RegisterReadExcludeFlag(with, &exclude)
	for _, row := range []struct {
		name string
		cmd  *cobra.Command
		want string
	}{
		{name: "with the flag", cmd: with, want: `.*table "dbo.price" is system-versioned; leave it out of the run with --exclude 'dbo.price' --exclude 'dbo.price_history'`},
		{name: "without it", cmd: without, want: `.*table "dbo.price" is system-versioned`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(refused.Unwritable(dbcli.WithExcludeAdvice(row.cmd, t.Context())), qt.ErrorMatches, row.want)
		})
	}
}
