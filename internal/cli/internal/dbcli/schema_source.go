package dbcli

import (
	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemasource"
	"ptah.run/internal/schemaload"
)

// SchemaInputs carries the sources selected by a native command. The command
// can resolve paths and program permissions before opening a database.
type SchemaInputs struct {
	RootDirs    []string
	SchemaFiles []string
	Commands    []schemasource.Command
	Owners      schemaload.Owners
	PlainHTTP   bool
}

// SchemaSourceOptions resolves the project and variable flags together so
// previewing a change and writing it evaluate the same desired schema.
// Callers supply connection details once they know the target.
func SchemaSourceOptions(cmd *cobra.Command, cfg projectconfig.Config, in SchemaInputs) (schemaload.Options, error) {
	env, err := SchemaSourceProjectEnv(cmd, cfg)
	if err != nil {
		return schemaload.Options{}, err
	}
	vars, err := DeclaredVars(cmd)
	if err != nil {
		return schemaload.Options{}, err
	}
	return schemaload.Options{
		RootDirs: in.RootDirs, SchemaFiles: in.SchemaFiles, Commands: in.Commands,
		Owners: in.Owners, PlainHTTP: in.PlainHTTP,
		ProjectEnv: env, EnvSelectorFlag: SchemaSourceEnvSelectorFlag(cmd), Vars: vars,
	}, nil
}
