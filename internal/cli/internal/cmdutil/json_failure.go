package cmdutil

import (
	"encoding/json"

	"github.com/spf13/cobra"

	"ptah.run/internal/errorkind"
)

// WriteJSONFailure sends a normalized error to a script after the command
// prints its diagnostic. Preserve the command error if stdout is unavailable.
func WriteJSONFailure(cmd *cobra.Command, command string, err error) {
	_ = json.NewEncoder(cmd.OutOrStdout()).Encode(errorkind.NewFailure(1, command, err))
}
