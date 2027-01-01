package atlas

import (
	"errors"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	dbcontainercli "ptah.run/internal/cli/dbcontainer"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/dbcontainer"
)

// newAtlasToolCommand builds `ptah-compat tool`, which the strict CE profile
// does not have: the community binary answers it as an unknown command.
func newAtlasToolCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tool",
		Short: "Tools for working with databases",
		RunE:  runAtlasGroupHelp,
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	cmd.AddCommand(newAtlasToolDockerCommand())
	return cmd
}

// newAtlasToolDockerCommand builds `ptah-compat tool docker`, the Atlas spelling
// of `ptah db start`. Atlas documents that its command empties a database that
// holds objects. Ptah refuses it, because a wrong name would cost the data.
func newAtlasToolDockerCommand() *cobra.Command {
	var rawURL, name string
	cmd := &cobra.Command{
		Use:   "docker",
		Short: "Start a named database container and print its URL",
		Long: `Start a named database container from a docker:// URL and print its URL:

    ptah-compat tool docker --url docker://postgres/17/app --name my-db
    ptah-compat tool docker --env local --name my-db
    ptah-compat tool docker kill --name my-db

With --env the dev URL of the env is used, with the image and the baseline of its
docker block. A name that is taken and a database that is not empty are refused.
Ptah does not clean either.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := runAtlasToolDocker(cmd, rawURL, name); err != nil {
				return failAtlasCommand(cmd, err)
			}
			return nil
		},
	}
	registerAtlasProjectFlags(cmd.Flags(), &atlasProjectFlagValues{})
	cmd.Flags().StringVar(&rawURL, "url", "", "docker:// URL, such as docker://postgres/17/app")
	cmd.Flags().StringVar(&name, "name", "", "Container name (required)")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	cmd.AddCommand(newAtlasToolDockerKillCommand())
	return cmd
}

func runAtlasToolDocker(cmd *cobra.Command, rawURL, name string) (runErr error) {
	project, _, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return err
	}
	defer closeAtlasProject(&project, &runErr)
	rawURL = dbcli.EffectiveString(cmd, "url", rawURL, project.StringValue(projectconfig.StringDevURL))
	if rawURL == "" {
		return errors.New(`required flag(s) "url" not set`)
	}
	return dbcontainercli.StartAndPrint(cmd, rawURL, name)
}

func newAtlasToolDockerKillCommand() *cobra.Command {
	var name string
	cmd := &cobra.Command{
		Use:   "kill",
		Short: "Remove a database container that tool docker started, with its data",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := dbcontainer.Stop(cmd.Context(), name); err != nil {
				return failAtlasCommand(cmd, err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&name, "name", "", "Container name (required)")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}
