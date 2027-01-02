package oci

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/ocireferrers"
)

type resolveOptions struct {
	format    string
	plainHTTP bool
}

// resolveRecord is the machine-readable answer of `oci resolve`.
type resolveRecord struct {
	Reference string `json:"reference"`
	// PinnedReference is absent for an image layout, which selects by tag only.
	PinnedReference string `json:"pinned_reference,omitempty"`
	Digest          string `json:"digest"`
	MediaType       string `json:"media_type"`
	Size            int64  `json:"size"`
}

func newResolveCommand() *cobra.Command {
	opts := resolveOptions{}
	cmd := &cobra.Command{
		Use:   "resolve <oci-reference>",
		Short: "Resolve a mutable tag to the immutable digest it names",
		Long: `Resolve a mutable tag to the immutable digest it names.

The text output is the pinned reference alone, so a CI step can capture it and
pass it to the verbs that consume an artifact:

    DIGEST=$(ptah oci resolve oci://ghcr.io/acme/db:latest)
    ptah migrations up --db-url "$DATABASE_URL" --migrations-dir "$DIGEST"

Pinning is what makes the two steps describe the same artifact. A tag moved
between them would otherwise change what runs without changing the pipeline.

The reference can name an oci-layout:// directory. A layout selects by tag only,
so no reference pins one of its manifests: the text output is then the digest
alone, and the JSON document has no pinned_reference.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runResolve(cmd, args[0], opts)
		},
	}
	flags := cmd.Flags()
	outputformat.Register(flags, &opts.format, ocireferrers.FormatText, "Output format: text or json")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))
	return cmd
}

func runResolve(cmd *cobra.Command, reference string, opts resolveOptions) error {
	format, err := ocireferrers.ParseFormat(opts.format)
	if err != nil {
		return err
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: opts.plainHTTP})
	if err != nil {
		return err
	}
	ref, descriptor, err := client.Resolve(cmd.Context(), reference)
	if err != nil {
		return err
	}
	record := resolveRecord{
		Reference:       ref.String(),
		PinnedReference: ref.PinnedString(descriptor.Digest.String()),
		Digest:          descriptor.Digest.String(),
		MediaType:       descriptor.MediaType,
		Size:            descriptor.Size,
	}
	return writeResolve(cmd.OutOrStdout(), format, record)
}

func writeResolve(w io.Writer, format string, record resolveRecord) error {
	if format == ocireferrers.FormatJSON {
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(record)
	}
	_, err := fmt.Fprintln(w, cmp.Or(record.PinnedReference, record.Digest))
	return err
}
