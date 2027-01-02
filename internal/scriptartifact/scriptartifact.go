// Package scriptartifact stores Atlas data scripts as OCI artifacts.
//
// A script artifact holds the files a `script push` was given, under their base
// names, and nothing about how they are run: the verb that runs one reads the
// same HCL it reads from disk. It is an artifact of a type of its own, so a
// reference to a migration directory or a desired schema is refused rather than
// read as an empty set of scripts.
package scriptartifact

import (
	"context"
	"fmt"
	"io/fs"
	"path/filepath"

	"ptah.run/internal/atlasscript"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/ociartifact"
)

// LayerMediaType identifies one script file of the artifact.
const LayerMediaType = "application/vnd.stokaro.ptah.script.file.v1"

// Push publishes files to ref. Files with the same base name are refused, since
// the artifact keeps no directory, and so are files [atlasscript.CheckSyntax]
// refuses.
func Push(
	ctx context.Context, client *ociartifact.Client, ref string, files []atlasscript.File,
) (ociartifact.PushResult, error) {
	if err := atlasscript.CheckSyntax(files); err != nil {
		return ociartifact.PushResult{}, err
	}
	contents := make(map[string][]byte, len(files))
	origins := make(map[string]string, len(files))
	for _, file := range files {
		name := filepath.Base(file.Name)
		if first, taken := origins[name]; taken {
			return ociartifact.PushResult{}, fmt.Errorf(
				"%s and %s have one base name, which is the name a published script keeps; rename one of them", first, file.Name)
		}
		origins[name], contents[name] = file.Name, file.Data
	}
	snapshot, err := fsnapshot.FromFiles(contents)
	if err != nil {
		return ociartifact.PushResult{}, fmt.Errorf("prepare the script artifact: %w", err)
	}
	return client.Push(ctx, ref, snapshot, ociartifact.PushOptions{
		ArtifactType: ociartifact.ScriptArtifactType, LayerMediaType: LayerMediaType,
	})
}

// Pull reads the scripts ref names, in name order. Each file is named by ref and
// its own name, so an error about a script says which artifact it came from. An
// artifact of another type is refused with [ociartifact.ErrUnexpectedArtifactType].
func Pull(ctx context.Context, client *ociartifact.Client, ref string) ([]atlasscript.File, error) {
	artifact, err := client.Pull(ctx, ref, ociartifact.PullOptions{
		ExpectedArtifactTypes: []string{ociartifact.ScriptArtifactType}, LayerMediaType: LayerMediaType,
	})
	if err != nil {
		return nil, err
	}
	entries, err := fs.ReadDir(artifact.FileSystem, ".")
	if err != nil {
		return nil, fmt.Errorf("read the scripts of %s: %w", artifact.Reference, err)
	}
	files := make([]atlasscript.File, 0, len(entries))
	for _, entry := range entries {
		data, err := fs.ReadFile(artifact.FileSystem, entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read the scripts of %s: %w", artifact.Reference, err)
		}
		files = append(files, atlasscript.File{Name: artifact.Reference.String() + "/" + entry.Name(), Data: data})
	}
	return files, nil
}
