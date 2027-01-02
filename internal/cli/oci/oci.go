// Package oci contains commands for inspecting Ptah OCI artifacts.
package oci

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/ocireferrers"
)

const (
	typeFlag      = "type"
	formatFlag    = "format"
	plainHTTPFlag = "plain-http"
)

type referrerOptions struct {
	filter    string
	format    string
	plainHTTP bool
}

// NewCommand returns the OCI artifact-inspection namespace.
func NewCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "oci",
		Short: "Inspect Ptah artifacts in OCI registries",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	cmd.AddCommand(newCapabilitiesCommand())
	cmd.AddCommand(newCopyCommand())
	cmd.AddCommand(newFetchCommand())
	cmd.AddCommand(newInspectCommand())
	cmd.AddCommand(newLoginCommand())
	cmd.AddCommand(newLogoutCommand())
	cmd.AddCommand(newReferrersCommand())
	cmd.AddCommand(newReindexCommand())
	cmd.AddCommand(newResolveCommand())
	cmd.AddCommand(newTagCommand())
	cmd.AddCommand(newTagsCommand())
	cmd.AddCommand(newVerifyCommand())
	return cmd
}

func newReferrersCommand() *cobra.Command {
	opts := referrerOptions{}
	cmd := &cobra.Command{
		Use:   "referrers <oci-reference>",
		Short: "List metadata attached to an OCI artifact",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runReferrers(cmd, args[0], opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.filter, typeFlag, ocireferrers.FilterAll, "Referrer type: all, lint, plan, or deployment")
	outputformat.Register(flags, &opts.format, ocireferrers.FormatText, "Output format: text or json")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))
	return cmd
}

func runReferrers(cmd *cobra.Command, reference string, opts referrerOptions) error {
	if _, err := ocireferrers.ArtifactType(opts.filter); err != nil {
		return err
	}
	format, err := ocireferrers.ParseFormat(opts.format)
	if err != nil {
		return err
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: opts.plainHTTP})
	if err != nil {
		return err
	}
	records, err := ocireferrers.List(cmd.Context(), client, reference, opts.filter)
	if err != nil {
		return fmt.Errorf("list OCI referrers: %w", err)
	}
	return ocireferrers.Write(cmd.OutOrStdout(), strings.ToLower(strings.TrimSpace(format)), records)
}
