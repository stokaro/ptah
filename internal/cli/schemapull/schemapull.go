// Package schemapull implements desired-schema retrieval from OCI registries,
// Git repositories and HTTPS URLs.
package schemapull

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/sourcepull"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/schemaartifact"
)

// skipParseFlag writes an OCI artifact without reading its schema.
const skipParseFlag = "skip-parse"

// ociOnlyFlags mean nothing for a Git or an HTTPS reference: its file is
// fetched over its own transport, and its bytes are written unchanged, so there
// is no parse to skip.
var ociOnlyFlags = []string{dbcli.PlainHTTPFlagName, dbcli.BackupFlagName, skipParseFlag}

type options struct {
	output    string
	plainHTTP bool
	backups   []string
	json      bool
	skipParse bool
	source    sourcepull.Flags
}

// NewSchemaPullCommand returns the schema pull command.
func NewSchemaPullCommand() *cobra.Command {
	opts := &options{}
	cmd := &cobra.Command{
		Use:   "pull <oci-reference | object-storage-reference | git-reference | https-url>",
		Short: "Pull a desired schema from an OCI registry, object storage, a Git repository or an HTTPS URL",
		Long: `Pull a desired schema and write it to a new local file.

An oci:// reference names a Ptah desired-schema artifact, which is validated
and written as canonical HCL. Authentication comes from the Docker credential
store.

An s3://, gs:// or azureblob:// reference names the same artifact kept in
object storage, for example s3://bucket/teams/schema:v1?region=us-east-1, with
credentials from the provider's standard credential chain. --backup names a
repository the pull falls back to when the reference's store is unavailable;
a store that answers "not found" ends the pull, and the receipt names the store
that served it. Every layer is checked against its digest whichever store
served it.

--skip-parse writes an oci:// artifact without reading its schema, for a step
that holds registry credentials and must not report what an artifact says. The
manifest, artifact type, format, layer media types, sizes, digests and file names
are still checked. The next command that reads the file reports what it cannot
read. The schema goes to --output, which has to end in .hcl, and managed-data.json is
always written beside it, empty when the artifact carries no rows.

A git+https:// or git+ssh:// reference names a repository. --branch, --tag or
--commit says which commit, and --path the schema file in its tree; the file's
bytes are written unchanged, so --output should keep its extension. One commit is
fetched shallowly and only that path is read: no working tree, hook, filter,
submodule or LFS step. The commit and the content digest are reported; with
--commit and --expect-digest, other content is refused. HTTPS authenticates
with PTAH_GIT_USERNAME and PTAH_GIT_PASSWORD (a token goes in the password),
SSH with the unencrypted key PTAH_GIT_SSH_KEY_FILE names, and SSH requires
--known-hosts-file.

An https:// reference names one download, which --expect-download-digest pins
by the SHA-256 of its exact bytes; nothing is read from it before that digest
matches. --format says whether the download is the schema file itself (file,
with --path the name it is given) or an archive (tar.gz or zip, with --path the
member to read). The file's bytes are written unchanged, and the download and
content digests are reported; with --expect-digest, other content is refused.
Basic authentication comes from PTAH_HTTPS_USERNAME and PTAH_HTTPS_PASSWORD, a
Bearer token from PTAH_HTTPS_TOKEN.

An artifact can also carry the release checks that schema push --checks
published. A pull writes the schema and the reference rows and leaves the checks
in the artifact: the receipt says so, and --format json names checks.sql under
unwritten. ptah db verify --checks runs them from the pinned oci:// reference.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return run(cmd, args[0], opts)
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))

	flags := cmd.Flags()
	flags.StringVar(&opts.output, "output", "", "Output file to create (required)")
	outputformat.RegisterDocument(flags, &opts.json, "what was pulled")
	flags.BoolVar(&opts.skipParse, skipParseFlag, false,
		"OCI: write the artifact without reading its schema; the next command that reads the file reports what it cannot read")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterBackupFlag(flags, &opts.backups,
		"OCI: repository to read from when the reference's store is unavailable, without a tag or digest (repeatable, tried in order)")
	sourcepull.Register(flags, &opts.source, sourcepull.File)
	return cmd
}

func run(cmd *cobra.Command, reference string, opts *options) error {
	source := sourcepull.SourceOf(reference)
	if err := sourcepull.RefuseFlags(cmd.Flags(), source); err != nil {
		return err
	}
	if source != sourcepull.OCI {
		for _, name := range ociOnlyFlags {
			if cmd.Flags().Changed(name) {
				return fmt.Errorf("--%s is for an oci:// reference", name)
			}
		}
	}
	switch source {
	case sourcepull.Git:
		return pullGit(cmd, reference, opts)
	case sourcepull.HTTPS:
		return pullHTTPS(cmd, reference, opts)
	}
	// An unparsed pull resolves no runtime: the runtime is what a parse reads the
	// schema with.
	clientOptions := ociartifact.ClientOptions{PlainHTTP: opts.plainHTTP, Backups: opts.backups}
	if opts.skipParse {
		artifact, written, err := schemaartifact.PullUnparsedToFile(cmd.Context(), reference, opts.output, clientOptions)
		if err != nil {
			return err
		}
		return printOCIReport(cmd, opts, pulledArtifact{artifact.Reference, artifact.Descriptor, artifact.FileSystem, artifact.Backup}, written)
	}
	owners, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return err
	}
	artifact, written, err := schemaartifact.PullToFile(
		cmd.Context(),
		reference,
		opts.output,
		clientOptions,
		owners.CoverageVocabulary(),
		owners.HCL(),
	)
	if err != nil {
		return err
	}
	return printOCIReport(cmd, opts, pulledArtifact{artifact.Reference, artifact.Descriptor, artifact.FileSystem, artifact.Backup}, written)
}

// pulledArtifact is what a receipt says about an artifact, parsed or not.
type pulledArtifact struct {
	reference  ociartifact.Reference
	descriptor ocispec.Descriptor
	files      fs.FS
	backup     string
}

func pullGit(cmd *cobra.Command, reference string, opts *options) error {
	result, err := sourcepull.FetchGit(cmd.Context(), reference, opts.source, sourcepull.File)
	if err != nil {
		return err
	}
	written, err := sourcepull.WriteFile(result.Files, opts.output)
	if err != nil {
		return err
	}
	if opts.json {
		return sourcepull.PrintGitJSON(cmd.OutOrStdout(), reference, opts.source.Path, result, written)
	}
	return sourcepull.PrintGitText(cmd.OutOrStdout(), reference, result, written)
}

func pullHTTPS(cmd *cobra.Command, reference string, opts *options) error {
	result, err := sourcepull.FetchHTTPS(cmd.Context(), reference, opts.source, sourcepull.File)
	if err != nil {
		return err
	}
	written, err := sourcepull.WriteFile(result.Files, opts.output)
	if err != nil {
		return err
	}
	if opts.json {
		return sourcepull.PrintHTTPSJSON(cmd.OutOrStdout(), reference, opts.source, result, written)
	}
	return sourcepull.PrintHTTPSText(cmd.OutOrStdout(), reference, result, written)
}

func printOCIReport(cmd *cobra.Command, opts *options, pulled pulledArtifact, written []string) error {
	unwritten, err := schemaartifact.UnwrittenLayers(pulled.files)
	if err != nil {
		return err
	}
	if opts.json {
		encoder := json.NewEncoder(cmd.OutOrStdout())
		encoder.SetIndent("", "  ")
		return encoder.Encode(ociReport{
			Source: pulled.reference.StoreKind(), Reference: pulled.reference.String(), Digest: pulled.descriptor.Digest.String(), Written: written,
			Unwritten: unwritten,
			Unparsed:  opts.skipParse, ServedBy: dbcli.ServedBy(opts.backups, pulled.backup), Backup: pulled.backup,
		})
	}
	// Every path is printed, not only the one --output named. An artifact that
	// declares rows is materialized as two files, and a person who is told
	// about one of them has no reason to keep the other.
	fmt.Fprintf(
		cmd.OutOrStdout(),
		"Pulled %s to %s\nDigest: %s\n",
		pulled.reference,
		strings.Join(written, ", "),
		pulled.descriptor.Digest,
	)
	fmt.Fprint(cmd.OutOrStdout(), dbcli.ServedByLine(opts.backups, pulled.backup))
	if len(unwritten) > 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "Not written: %s, the release checks the artifact carries. %s\n",
			strings.Join(unwritten, ", "), runChecksHint(pulled))
	}
	if opts.skipParse {
		fmt.Fprintln(cmd.OutOrStdout(), "Not parsed: the next command that reads the file reports what it cannot read.")
	}
	return nil
}

// runChecksHint says how to run the release checks a pull left in the artifact.
//
// ptah db verify reads checks from a registry. An artifact kept in an image
// layout or in object storage has to be copied into one first.
func runChecksHint(pulled pulledArtifact) string {
	if pulled.reference.IsLayout() || pulled.reference.IsObjectStorage() {
		return "Copy the artifact into a registry with ptah oci copy, and run them with ptah db verify --checks and its oci:// reference."
	}
	return "Run them with ptah db verify --checks " +
		pulled.reference.PinnedString(pulled.descriptor.Digest.String())
}

// ociReport is the --format json document of an OCI pull. Unparsed is present only on
// a pull that did not read the schema.
type ociReport struct {
	Source    string   `json:"source"`
	Reference string   `json:"reference"`
	Digest    string   `json:"digest"`
	Written   []string `json:"written"`
	// Unwritten names the layers the artifact carries and the pull left out.
	// It is absent when the pull wrote every layer.
	Unwritten []string `json:"unwritten,omitempty"`
	Unparsed  bool     `json:"unparsed,omitempty"`
	// ServedBy is "primary" or "backup" when the pull named a backup, and
	// Backup the backup repository that served it.
	ServedBy string `json:"served_by,omitempty"`
	Backup   string `json:"backup,omitempty"`
}
