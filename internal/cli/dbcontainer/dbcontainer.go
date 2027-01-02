// Package dbcontainer implements `ptah db start` and `ptah db stop`, which run
// and remove a named database container through internal/dbcontainer.
package dbcontainer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/dbcontainer"
)

const (
	dockerURLFlag = "docker-url"
	nameFlag      = "name"
)

// NewStartCommand returns the verb that starts a named database container.
func NewStartCommand() *cobra.Command {
	var dockerURL, name, configPath, envName string
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start a named local database container and print its URL",
		Long: `Start a named database container from a docker:// URL and print its URL.

The URL has the form that --dev-url takes on the other commands, such as
docker://postgres/17/app. With --env the dev URL of the env is used, and a
docker block there also gives the image, the container settings and the baseline.

Standard output holds the URL alone, so a script can keep it:

    DATABASE_URL=$(ptah db start --docker-url docker://postgres/17/app --name my-db)

The container runs until ptah db stop removes it. Its password is drawn at each
start and is part of the URL.

An existing database is never changed. A name that is taken is refused, and so
is a database that holds objects before the baseline runs, which the image or a
mounted init script can create.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			project, err := dbcli.LoadProjectConfig(cmd, configPath)
			if err != nil {
				return err
			}
			rawURL := dbcli.EffectiveString(cmd, dockerURLFlag, dockerURL, project.StringValue(projectconfig.StringDevURL))
			if rawURL == "" {
				return fmt.Errorf("--%s, or an --%s with a dev URL, is required", dockerURLFlag, dbcli.EnvFlagName)
			}
			return StartAndPrint(cmd, rawURL, name)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&dockerURL, dockerURLFlag, "", "docker:// `URL` of the database to start, such as docker://postgres/17/app")
	flags.StringVar(&name, nameFlag, "", "Name of the container (required)")
	dbcli.RegisterConfigFlag(flags, &configPath)
	dbcli.RegisterEnvFlag(flags, &envName)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

// StartAndPrint starts the container and writes its URL to the standard output of cmd.
// A container whose URL could not be written is removed, because the caller did
// not get its password.
func StartAndPrint(cmd *cobra.Command, rawURL, name string) error {
	// A write to a closed pipe ends the process with SIGPIPE, and the container
	// would stay. With a receiver for the signal the write fails instead.
	closedPipe := make(chan os.Signal, 1)
	signal.Notify(closedPipe, syscall.SIGPIPE)
	defer signal.Stop(closedPipe)
	started, err := dbcontainer.Start(cmd.Context(), rawURL, name)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(cmd.OutOrStdout(), started); err != nil {
		return errors.Join(fmt.Errorf("write the URL: %w", err), dbcontainer.Stop(context.WithoutCancel(cmd.Context()), name))
	}
	return nil
}

// NewStopCommand returns the verb that removes a container NewStartCommand
// started.
func NewStopCommand() *cobra.Command {
	var name string
	cmd := &cobra.Command{
		Use:   "stop",
		Short: "Remove a container that ptah db start started, with its data",
		Long: `Remove a container that ptah db start started, with its data.

A container that Ptah did not start by name is refused.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return dbcontainer.Stop(cmd.Context(), name)
		},
	}
	cmd.Flags().StringVar(&name, nameFlag, "", "Name of the container (required)")
	cmdutil.ConfigureCommand(cmd)
	return cmd
}
