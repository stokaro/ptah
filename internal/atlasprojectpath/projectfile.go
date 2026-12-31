package atlasprojectpath

import (
	"fmt"
	"io/fs"

	"ptah.run/internal/pathguard"
)

// ReadProjectFile reads the atlas.hcl called name through fsys, which is rooted
// at the directory that holds it.
//
// The file is confined to that directory as the files it names are. A project
// file usually comes from a repository, and an error or a warning about it can
// quote it, so a link to a file outside could show parts of that file to
// whoever reads the output. The refusal names the link.
func ReadProjectFile(fsys fs.FS, name string) ([]byte, error) {
	raw, err := fs.ReadFile(fsys, name)
	if err == nil {
		return raw, nil
	}
	if link, escapes := pathguard.EscapingLink(fsys, name); escapes && link != "" {
		return nil, fmt.Errorf(
			"%s is a symbolic link pointing outside the directory that holds the project file, and Ptah reads "+
				"a project file only from its own directory; give the path of the file itself with --config", link)
	}
	return nil, err
}
