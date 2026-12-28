package agentapi

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"ptah.run/internal/agentdiag"
)

// ErrNoSourceScope reports that no directory was configured for schema sources
// to be read from.
var ErrNoSourceScope = agentdiag.Sentinel(agentdiag.CodeNoSourceScope,
	"no schema source directory is configured")

// ErrSourceOutsideScope reports a schema source outside every configured root.
var ErrSourceOutsideScope = agentdiag.Sentinel(agentdiag.CodeUnsafePath,
	"schema source is outside the configured directories")

// ErrSourceNotLocal reports a schema source that would be fetched rather than
// read.
var ErrSourceNotLocal = agentdiag.Sentinel(agentdiag.CodeUnsafePath,
	"schema source is not a local path")

// sourceScope is where a session may read declared schemas from.
//
// It exists because a schema source is a path the model chooses. Without a
// scope, `schema_files` and `root_dirs` are an arbitrary local read wearing the
// name of a schema operation -- a route around filesystem.arbitrary_read, which
// no layer may grant. The operator names the directories; the model names files
// inside them.
//
// An empty scope permits nothing. That is deliberate: a process configured with
// no directory has not been told what an agent may read, and the answer to an
// unasked question is not "everything this process can open".
type sourceScope struct {
	roots     []string
	workspace string
}

// newSourceScope resolves the configured roots to absolute, symlink-free paths.
func newSourceScope(roots []string) (sourceScope, error) {
	resolved := make([]string, 0, len(roots))
	for _, root := range roots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		absolute, err := filepath.Abs(root)
		if err != nil {
			return sourceScope{}, fmt.Errorf("resolve schema source root %q: %w", root, err)
		}
		resolvedRoot, err := filepath.EvalSymlinks(absolute)
		if err != nil {
			return sourceScope{}, fmt.Errorf("resolve schema source root %q: %w", root, err)
		}
		resolved = append(resolved, resolvedRoot)
	}
	sort.Strings(resolved)
	return sourceScope{roots: resolved}, nil
}

// empty reports whether the scope permits nothing at all.
func (s sourceScope) empty() bool { return len(s.roots) == 0 }

// resolve returns the checked path itself so the loader never resolves a
// relative name against the server's working directory. Search the workspace
// first, then the configured roots in their published order.
func (s sourceScope) resolve(path string) (string, error) {
	if err := refuseNonLocal(path); err != nil {
		return "", err
	}
	if s.empty() {
		return "", fmt.Errorf("%w: %s", ErrNoSourceScope, path)
	}
	if filepath.IsAbs(path) {
		return s.checked(path)
	}
	roots := s.roots
	if s.workspace != "" {
		roots = append([]string{s.workspace}, roots...)
	}
	var first string
	for _, root := range roots {
		candidate := filepath.Join(root, path)
		checked, err := s.checked(candidate)
		if err != nil {
			return "", err
		}
		if first == "" {
			first = checked
		}
		if _, err := os.Stat(checked); !os.IsNotExist(err) {
			return checked, nil
		}
	}
	// Preserve the loader's diagnostic for a missing file.
	return first, nil
}

func (s sourceScope) checked(path string) (string, error) {
	resolved := resolveExisting(path)
	for _, root := range s.roots {
		relative, err := filepath.Rel(root, resolved)
		if err == nil && filepath.IsLocal(relative) {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("%w: %s", ErrSourceOutsideScope, resolved)
}

// Resolve into fresh slices so caller-owned inputs stay unchanged.
func (s sourceScope) resolveAll(source *SchemaSource) error {
	dirs := make([]string, 0, len(source.RootDirs))
	files := make([]string, 0, len(source.SchemaFiles))
	for _, path := range source.RootDirs {
		dir, err := s.resolve(path)
		if err != nil {
			return err
		}
		dirs = append(dirs, dir)
	}
	for _, path := range source.SchemaFiles {
		file, err := s.resolve(path)
		if err != nil {
			return err
		}
		if err := refuseLinkedEntries(file); err != nil {
			return err
		}
		files = append(files, file)
	}
	source.RootDirs = dirs
	source.SchemaFiles = files
	return nil
}

// A schema directory is a flat list. Check the entries the loader can read,
// including dangling links, before it opens any member of that list.
func refuseLinkedEntries(path string) error {
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil // The loader reports a missing source as a diagnostic.
	}
	if err != nil {
		return fmt.Errorf("inspect schema source %q: %w", path, err)
	}
	if !info.IsDir() {
		return nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("list schema source %q: %w", path, err)
	}
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 {
			switch strings.ToLower(filepath.Ext(entry.Name())) {
			case ".sql", ".hcl":
				return fmt.Errorf("%w: symbolic link %q in schema directory", ErrSourceOutsideScope, entry.Name())
			}
		}
	}
	return nil
}

// refuseNonLocal rejects a source that would be fetched rather than opened.
//
// `oci://` reaches a registry over the network, and network.arbitrary is hard
// denied: no layer may grant it, so a schema operation must not be the way to
// perform it. The refusal is by shape rather than by scheme list, because the
// question is whether the loader would go somewhere, and a scheme this code has
// not heard of is not evidence that it would not.
func refuseNonLocal(path string) error {
	scheme, _, found := strings.Cut(path, "://")
	if !found {
		return nil
	}
	return fmt.Errorf(
		"%w: %s. %s:// is fetched rather than read, and the agent surface grants no "+
			"capability for that. Name a file inside a configured schema source directory",
		ErrSourceNotLocal, path, scheme)
}

// list is the configured roots, for a discovery response.
func (s sourceScope) list() []string {
	roots := make([]string, 0, len(s.roots))
	return append(roots, s.roots...)
}

// resolveExisting resolves symlinks as far as the path exists, and keeps the
// rest as it was written.
//
// A schema source that does not exist is a normal answer -- "this source will
// not load" is what the caller asked about -- so a missing directory inside a
// configured root must stay inside it rather than become unreadable. Only the
// part that exists can be a symlink, so only that part needs resolving, and
// resolving it is what stops a link inside the scope from naming a file
// outside it.
func resolveExisting(absolute string) string {
	existing := absolute
	remainder := ""
	for {
		resolved, err := filepath.EvalSymlinks(existing)
		if err == nil {
			return filepath.Join(resolved, remainder)
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			// Nothing on the path exists. It is already absolute and cleaned,
			// so it is compared as written.
			return absolute
		}
		remainder = filepath.Join(filepath.Base(existing), remainder)
		existing = parent
	}
}
