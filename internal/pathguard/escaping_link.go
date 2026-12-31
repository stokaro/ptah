package pathguard

import (
	"io/fs"
	"path"
	"path/filepath"
	"strings"
)

// linkHopLimit is where [EscapingLink] stops resolving and leaves the rest to
// the filesystem. A path that needs more than a few chained links to resolve
// is not something an author writes, and following further buys nothing: a
// rooted filesystem still refuses whatever leaves it, and a caller that
// supplied a filesystem without that protection has already chosen who
// enforces the boundary.
const linkHopLimit = 4

// EscapingLink reports whether name leaves fsys, and the symbolic link on the
// way that points out of it. The link is empty where name itself leaves.
//
// It explains a refusal and does not enforce one: a rooted filesystem
// ([os.Root.FS]) resolves each component in the kernel, so nothing can be
// swapped for a link between this check and a read. Whatever the walk cannot
// resolve is reported as not escaping, and the read that follows gives the
// real error. A filesystem that does not read links has none to report.
func EscapingLink(fsys fs.FS, name string) (link string, escapes bool) {
	links, ok := fsys.(fs.ReadLinkFS)
	if !ok {
		return "", false
	}
	pending := pathComponents(name)
	resolved := "."
	via := ""
	for hops := 0; len(pending) > 0; {
		next := path.Join(resolved, pending[0])
		if next == ".." || strings.HasPrefix(next, "../") {
			return via, true
		}
		info, err := links.Lstat(next)
		if err != nil {
			return "", false
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			resolved, pending = next, pending[1:]
			continue
		}
		hops++
		if hops > linkHopLimit {
			return "", false
		}
		target, err := links.ReadLink(next)
		if err != nil {
			return "", false
		}
		if targetIsAbsolute(target) {
			return next, true
		}
		resolved, via = path.Dir(next), next
		pending = append(pathComponents(target), pending[1:]...)
	}
	return "", false
}

// pathComponents splits a slash path into the components a resolution walk
// consumes one at a time. Targets read back from a link may be spelled with
// either separator on Windows, so both are honored.
func pathComponents(name string) []string {
	parts := strings.FieldsFunc(filepath.ToSlash(name), func(r rune) bool { return r == '/' })
	components := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "." {
			continue
		}
		components = append(components, part)
	}
	return components
}

// targetIsAbsolute reports whether a link target names a location from the
// filesystem root rather than from the link's own directory. A rooted
// filesystem refuses an absolute target outright -- even one that points back
// inside the root -- so this agrees with it rather than second-guessing it.
func targetIsAbsolute(target string) bool {
	return filepath.IsAbs(target) || strings.HasPrefix(filepath.ToSlash(target), "/")
}
