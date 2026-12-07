// Package movedtables declares --recreate-moved-tables, the flag a native
// command that plans schema changes takes to drop a table and create one of
// the same name in another schema.
//
// The comparison reads a table whose schema changed as two tables, so the
// planner refuses a plan that drops one and creates the other, because the
// rows of the dropped table would be lost, and the refusal names the
// statement that moves the table. The flag asks for the drop and the create on
// this one invocation. It reads no environment variable, so the request cannot
// be left on in a shell profile or a CI job and reach every later plan.
package movedtables

import (
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdflags"
)

// FlagName is the flag's name, without the dashes. The planner's refusal
// names it as [ptah.run/core/planext.DefaultMovedTablesRequest].
const FlagName = "recreate-moved-tables"

const usage = "Plan a table declared in another schema than the one the database holds it in, under the same name, " +
	"or a table or column declared in another case, as a drop of the held object and a creation of the declared one. " +
	"The rows or values of the dropped object are lost; without the flag the plan is refused and names the statement " +
	"that moves or renames the object"

// Register adds the flag to cmd, with no environment binding.
func Register(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.Bool(FlagName, false, usage)
	if err := cmdflags.DisableEnvBinding(flags, FlagName); err != nil {
		panic(err)
	}
}

// Requested reports whether the operator asked cmd to recreate moved tables.
func Requested(cmd *cobra.Command) (bool, error) {
	return cmd.Flags().GetBool(FlagName)
}
