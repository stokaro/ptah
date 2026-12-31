package atlasprojectpath

import (
	"errors"
	"fmt"
	"io/fs"

	"ptah.run/internal/pathguard"
)

// ErrLinkNotFollowed is matched by the refusal of a project file that is, or
// leads through, a symbolic link Ptah does not follow.
var ErrLinkNotFollowed = errors.New("Ptah follows a link to a project file only when it is relative and stays " +
	"inside the directory that holds the project file; give the path of the file itself with --config")

// ReadProjectFile reads the atlas.hcl called name through fsys, which is rooted
// at the directory that holds it.
//
// The file is confined to that directory as the files it names are. A project
// file usually comes from a repository, and an error or a warning about it can
// quote it, so a link to a file outside could show parts of that file to
// whoever reads the output. An absolute link is refused wherever it points,
// since a rooted filesystem follows none. The refusal names the link and
// matches [ErrLinkNotFollowed].
func ReadProjectFile(fsys fs.FS, name string) ([]byte, error) {
	raw, err := fs.ReadFile(fsys, name)
	if err == nil {
		return raw, nil
	}
	if link, escapes := pathguard.EscapingLink(fsys, name); escapes && link != "" {
		return nil, fmt.Errorf("%s is a symbolic link, and %w", link, ErrLinkNotFollowed)
	}
	return nil, err
}
