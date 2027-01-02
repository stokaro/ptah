package atlas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"text/template"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasscript"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/scriptartifact"
)

// isPublishedScript reports whether source, a --file value or an entry of
// script.src, names published scripts rather than files on disk.
func isPublishedScript(source string) bool {
	return atlasregistry.IsReference(source) || ociartifact.IsArtifactRef(source)
}

// scriptSources returns the script sources of one run: the --file values, or
// without the flag the script.src of the selected env, whose local paths are
// relative to the project file.
func scriptSources(
	cmd *cobra.Command, flags atlasProjectFlagValues, config projectconfig.Config, files []string,
) ([]string, error) {
	if cmd.Flags().Changed("file") {
		return files, nil
	}
	sources := make([]string, 0, len(config.ScriptSources))
	for _, source := range config.ScriptSources {
		if isPublishedScript(source) {
			sources = append(sources, source)
			continue
		}
		paths, err := projectPaths(flags, []string{source})
		if err != nil {
			return nil, err
		}
		sources = append(sources, paths...)
	}
	return sources, nil
}

// readScriptSources reads each source in order. An atlas:// reference is
// resolved against the repository block of the env, or against
// PTAH_ATLAS_REGISTRY; an oci://, ecr:// or object-storage reference says where
// it is.
func readScriptSources(
	ctx context.Context, sources []string, repo *projectconfig.ScriptRepo, plainHTTP bool,
) ([]atlasscript.File, error) {
	var files []atlasscript.File
	for _, source := range sources {
		read, err := readScriptSource(ctx, source, repo, plainHTTP)
		if err != nil {
			return nil, err
		}
		files = append(files, read...)
	}
	return files, nil
}

func readScriptSource(
	ctx context.Context, source string, repo *projectconfig.ScriptRepo, plainHTTP bool,
) ([]atlasscript.File, error) {
	if !isPublishedScript(source) {
		return atlasscript.ReadFiles([]string{source})
	}
	location := source
	var backups []string
	if atlasregistry.IsReference(source) {
		resolved, err := atlasregistry.ResolveIn(source, scriptStorage(repo))
		if err != nil {
			return nil, err
		}
		location, backups = resolved.Location, resolved.Backups
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: plainHTTP, Backups: backups})
	if err != nil {
		return nil, err
	}
	files, err := scriptartifact.Pull(ctx, client, location)
	if err != nil {
		return nil, fmt.Errorf("read --file: %w", err)
	}
	return files, nil
}

func scriptStorage(repo *projectconfig.ScriptRepo) atlasregistry.Storage {
	if repo == nil {
		return atlasregistry.Storage{}
	}
	return repoStorage(repo.Storage)
}

// scriptPushReceipt is what --format renders. Name, Files, Link and Backups are
// the fields Atlas documents for the command; the rest identify what was
// written. Link is empty, because a registry has no page for an artifact.
type scriptPushReceipt struct {
	Name    string             `json:"Name,omitempty"`
	Files   int                `json:"Files,omitempty"`
	Link    string             `json:"Link,omitempty"`
	Backups []scriptPushBackup `json:"Backups,omitempty"`
	URL     string             `json:"URL,omitempty"`
	Tag     string             `json:"Tag,omitempty"`
	Digest  string             `json:"Digest,omitempty"`
}

// scriptPushBackup is one backup the scripts were written to.
type scriptPushBackup struct {
	URL string `json:"URL,omitempty"`
}

// newAtlasScriptPushCommand builds `script push`, which publishes script files to
// the repository the env's script.repo block names, or beneath the
// PTAH_ATLAS_REGISTRY namespace.
func newAtlasScriptPushCommand() *cobra.Command {
	var options repoPushOptions
	var files []string
	cmd := &cobra.Command{
		Use:   "push [flags] [repository[:tag]]",
		Short: "Publish script files to their configured repository",
		Long: `Publish script files, so that a job can run them by name:

    ptah-compat script push --file file://scripts db-monitors
    ptah-compat script query --url "$URL" --file atlas://db-monitors --run '^pending_orders$'

--file names the files as it does on the verbs that run them, and without it the
script.src of the selected env does. The repository is the argument, or the name
of the env's script.repo block. Its url says where the repository is kept: an
oci:// or ecr:// registry, or an s3://, gs:// or azureblob:// bucket. Without a
url it is beneath the PTAH_ATLAS_REGISTRY namespace. A published file keeps its
base name.

The files are published as they are written, with every literal and every default
of a variable in them, so everybody who reads the repository reads those. Give a
secret as an input of the run, with --var.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := runAtlasScriptPush(cmd, args, options, files); err != nil {
				return failAtlasCommand(cmd, err)
			}
			return nil
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cobra.MaximumNArgs(1))
	registerAtlasProjectFlags(cmd.Flags(), &atlasProjectFlagValues{})
	cmd.Flags().StringArrayVar(&files, "file", nil, "Script file or directory of .script.hcl files (repeatable)")
	cmd.Flags().StringVar(&options.format, "format", "", "Go template to use to format the output")
	return cmd
}

func runAtlasScriptPush(cmd *cobra.Command, args []string, options repoPushOptions, files []string) (runErr error) {
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return err
	}
	project, _, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return err
	}
	defer closeAtlasProject(&project, &runErr)
	name, err := scriptRepositoryName(args, project.ScriptRepo)
	if err != nil {
		return err
	}
	destination, err := options.resolve(cmd, name, scriptRepoStorage(project.ScriptRepo))
	if err != nil {
		return err
	}
	sources, err := scriptSources(cmd, flags, project.Config, files)
	if err != nil {
		return err
	}
	if len(sources) == 0 {
		return errors.New(`required flag(s) "file" not set`)
	}
	for _, source := range sources {
		if isPublishedScript(source) {
			return fmt.Errorf("script push reads files on disk, and %s is already published; copy it with `ptah oci copy`", source)
		}
	}
	scripts, err := atlasscript.ReadFiles(sources)
	if err != nil {
		return err
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: destination.plainHTTP, Backups: destination.reference.Backups})
	if err != nil {
		return err
	}
	pushed, err := scriptartifact.Push(cmd.Context(), client, destination.reference.Location, scripts)
	if err != nil {
		return err
	}
	return writeScriptPushReceipt(cmd, destination.report, destination.reference, pushed, len(scripts))
}

// scriptRepositoryName is the repository the command writes: its argument, or
// the name of the env's script.repo block.
func scriptRepositoryName(args []string, repo *projectconfig.ScriptRepo) (string, error) {
	switch {
	case len(args) == 1:
		return args[0], nil
	case repo != nil && repo.Name != "":
		return repo.Name, nil
	}
	return "", errors.New("name the repository as an argument, or with the name of the env's script.repo block")
}

func scriptRepoStorage(repo *projectconfig.ScriptRepo) *projectconfig.RepoStorage {
	if repo == nil {
		return nil
	}
	return repo.Storage
}

func writeScriptPushReceipt(
	cmd *cobra.Command, report *template.Template, ref atlasregistry.Reference, pushed ociartifact.PushResult, files int,
) error {
	digest := pushed.Descriptor.Digest.String()
	receipt := scriptPushReceipt{
		Name: ref.Repository, Files: files, URL: pushed.Reference.PinnedString(digest), Tag: ref.Tag, Digest: digest,
	}
	for _, backup := range ref.Backups {
		receipt.Backups = append(receipt.Backups, scriptPushBackup{URL: backup})
	}
	var output bytes.Buffer
	if err := report.Execute(&output, receipt); err != nil {
		return fmt.Errorf("render receipt for published artifact %s: %w", digest, err)
	}
	_, err := output.WriteTo(cmd.OutOrStdout())
	return err
}
