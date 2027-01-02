// Package migrationspull implements migration directory retrieval from OCI
// registries, Git repositories and HTTPS URLs.
package migrationspull

import (
	"encoding/json"
	"fmt"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/sourcepull"
	"ptah.run/internal/migrationartifact"
)

// skipValidationFlag writes an OCI artifact without reading it as migrations.
const skipValidationFlag = "skip-validation"

// ociOnlyFlags mean nothing for a Git or an HTTPS reference: its files are
// fetched over their own transport and written without being read as
// migrations, so there is no validation to skip.
var ociOnlyFlags = []string{dbcli.PlainHTTPFlagName, skipValidationFlag, dbcli.BackupFlagName}

type options struct {
	output         string
	plainHTTP      bool
	json           bool
	skipValidation bool
	backups        []string
	source         sourcepull.Flags
}

// NewMigrationsPullCommand returns the migrations pull command.
func NewMigrationsPullCommand() *cobra.Command {
	opts := &options{}
	cmd := &cobra.Command{
		Use:   "pull <oci-reference | object-storage-reference | git-reference | https-url>",
		Short: "Pull a migration directory from an OCI registry, object storage, a Git repository or an HTTPS URL",
		Long: `Pull a migration directory and write it to a new local directory.

An oci:// reference names a Ptah migration artifact, which is validated and
reconstructed byte-for-byte. Authentication comes from "ptah oci login", the
PTAH_OCI_USERNAME and PTAH_OCI_PASSWORD environment variables, or Docker's
credential configuration, whichever holds a credential for the registry;
--plain-http is intended only for explicitly trusted local registries. An ecr://
reference names a private Amazon ECR repository and signs in with the AWS
credential chain.

An s3://, gs:// or azureblob:// reference names the same artifact kept in
object storage, for example s3://bucket/teams/app:v1?region=us-east-1, with
credentials from the provider's standard credential chain. --backup names a
repository the pull falls back to when the reference's store is unavailable;
a store that answers "not found" ends the pull. Every layer is checked against
its digest whichever store served it.

--skip-validation writes an oci:// artifact without reading it as migrations,
for a step that holds registry credentials and must not report what an
artifact says. The manifest, artifact type, migration format, layer media
types, sizes, digests, file names and paths are still checked, every file has
to be a regular file, and an artifact with no migration file, in SQL or in an
engine's own format, is refused. A file the format does not read is reported
by the next command that reads the directory.

A git+https:// or git+ssh:// reference names a repository. --branch, --tag or
--commit says which commit, and --path the migration directory in its tree
("." for the root); every file under it is written at its path relative to it.
One commit is fetched shallowly and only that path is read: no working tree,
hook, filter, submodule or LFS step. The commit and the content digest are
reported; with --commit and --expect-digest, other content is refused. HTTPS
authenticates with PTAH_GIT_USERNAME and PTAH_GIT_PASSWORD (a token goes in
the password), SSH with the unencrypted key PTAH_GIT_SSH_KEY_FILE names, and
SSH requires --known-hosts-file.

An https:// reference names one archive, which --expect-download-digest pins
by the SHA-256 of its exact bytes; nothing is read from it before that digest
matches. --archive-format is tar.gz or zip, and --path the directory in it ("." for the
root); every file under it is written at its path relative to it. Every entry
name is checked, and inside the directory only regular files and directories
are read. The download and content digests are reported; with --expect-digest,
other content is refused. Basic authentication comes from PTAH_HTTPS_USERNAME
and PTAH_HTTPS_PASSWORD, a Bearer token from PTAH_HTTPS_TOKEN.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return run(cmd, args[0], opts)
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))

	flags := cmd.Flags()
	flags.StringVar(&opts.output, "output", "", "Output directory to create (required)")
	outputformat.RegisterDocument(flags, &opts.json, "what was pulled")
	flags.BoolVar(&opts.skipValidation, skipValidationFlag, false,
		"OCI: write the artifact without reading it as migrations; the next command that reads the directory reports what it cannot read")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterBackupFlag(flags, &opts.backups,
		"OCI: repository to read from when the reference's store is unavailable, without a tag or digest (repeatable, tried in order)")
	sourcepull.Register(flags, &opts.source, sourcepull.Directory)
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
	result, err := migrationartifact.PullDirectory(cmd.Context(), migrationartifact.DirectoryPullOptions{
		Reference:      reference,
		Output:         opts.output,
		PlainHTTP:      opts.plainHTTP,
		Backups:        opts.backups,
		SkipValidation: opts.skipValidation,
	})
	if err != nil {
		return err
	}
	if opts.json {
		encoder := json.NewEncoder(cmd.OutOrStdout())
		encoder.SetIndent("", "  ")
		return encoder.Encode(ociReport{
			Source:    result.Artifact.Reference.StoreKind(),
			Reference: result.Artifact.Reference.String(), Digest: result.Artifact.Descriptor.Digest.String(),
			Format: string(result.Artifact.DirFormat), Written: []string{result.Output}, Unvalidated: opts.skipValidation,
			ServedBy: dbcli.ServedBy(opts.backups, result.Artifact.Backup), Backup: result.Artifact.Backup,
		})
	}
	fmt.Fprintf(
		cmd.OutOrStdout(),
		"Pulled %s to %s\nDigest: %s\nFormat: %s\n",
		result.Artifact.Reference,
		result.Output,
		result.Artifact.Descriptor.Digest,
		result.Artifact.DirFormat,
	)
	fmt.Fprint(cmd.OutOrStdout(), dbcli.ServedByLine(opts.backups, result.Artifact.Backup))
	if opts.skipValidation {
		fmt.Fprintln(cmd.OutOrStdout(), "Not validated: the next command that reads the directory reports what it cannot read.")
	}
	return nil
}

func pullGit(cmd *cobra.Command, reference string, opts *options) error {
	result, err := sourcepull.FetchGit(cmd.Context(), reference, opts.source, sourcepull.Directory)
	if err != nil {
		return err
	}
	written, err := sourcepull.WriteDirectory(result.Files, opts.output)
	if err != nil {
		return err
	}
	if opts.json {
		return sourcepull.PrintGitJSON(cmd.OutOrStdout(), reference, opts.source.Path, result, written)
	}
	return sourcepull.PrintGitText(cmd.OutOrStdout(), reference, result, written)
}

func pullHTTPS(cmd *cobra.Command, reference string, opts *options) error {
	result, err := sourcepull.FetchHTTPS(cmd.Context(), reference, opts.source, sourcepull.Directory)
	if err != nil {
		return err
	}
	written, err := sourcepull.WriteDirectory(result.Files, opts.output)
	if err != nil {
		return err
	}
	if opts.json {
		return sourcepull.PrintHTTPSJSON(cmd.OutOrStdout(), reference, opts.source, result, written)
	}
	return sourcepull.PrintHTTPSText(cmd.OutOrStdout(), reference, result, written)
}

// ociReport is the --format json document of an OCI pull. Unvalidated is present only
// on a pull that did not read the directory as migrations.
type ociReport struct {
	// Source is the kind of store the artifact was pulled from: oci for a
	// registry or an image layout, or s3, gs or azureblob.
	Source      string   `json:"source"`
	Reference   string   `json:"reference"`
	Digest      string   `json:"digest"`
	Format      string   `json:"format"`
	Written     []string `json:"written"`
	Unvalidated bool     `json:"unvalidated,omitempty"`
	// ServedBy is "primary" or "backup" when the pull named a backup, and
	// Backup the backup repository that served it.
	ServedBy string `json:"served_by,omitempty"`
	Backup   string `json:"backup,omitempty"`
}
