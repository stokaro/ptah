// Package projectedvolume presents the stable entries of a Kubernetes
// ConfigMap or Secret volume to filesystem readers.
package projectedvolume

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const dataLink = "..data"

// Visible returns a view that omits Kubernetes' generation directories and
// exposes the mounted keys under their published names. Ordinary filesystems,
// including directories without a Kubernetes ..data link, are returned as-is.
func Visible(fsys fs.FS) (fs.FS, error) {
	links, ok := fsys.(fs.ReadLinkFS)
	if !ok {
		return fsys, nil
	}
	info, err := links.Lstat(dataLink)
	if errors.Is(err, fs.ErrNotExist) {
		return fsys, nil
	}
	if err != nil {
		return nil, fmt.Errorf("inspect projected volume marker: %w", err)
	}
	if info.Mode()&fs.ModeSymlink == 0 {
		return fsys, nil
	}
	target, err := links.ReadLink(dataLink)
	if err != nil {
		return nil, fmt.Errorf("read projected volume marker: %w", err)
	}
	if !isGeneration(target) {
		return fsys, nil
	}
	info, err = links.Lstat(target)
	if err != nil {
		return nil, fmt.Errorf("inspect projected volume generation %q: %w", target, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("projected volume generation %q is not a directory", target)
	}
	return readGeneration(links, target)
}

// isGeneration recognizes the directory names Kubernetes' atomic writer
// creates, with a timestamp and the numeric suffix from os.MkdirTemp.
func isGeneration(name string) bool {
	body, ok := strings.CutPrefix(name, "..")
	if !ok {
		return false
	}
	timestamp, suffix, ok := strings.Cut(body, ".")
	if !ok || suffix == "" || strings.Trim(suffix, "0123456789") != "" {
		return false
	}
	_, err := time.Parse("2006_01_02_15_04_05", timestamp)
	return err == nil
}

// SourcePath returns the filesystem-relative path behind a visible name.
// Callers that need a host path can join it to the directory whose FS they
// passed to Visible without resolving the live ..data link again.
func SourcePath(fsys fs.FS, name string) string {
	if volume, ok := fsys.(visibleFS); ok {
		return volume.sourcePath(name)
	}
	return name
}

type visibleFS struct {
	fs.FS
	entries   []fs.DirEntry
	projected map[string]string
}

func (v visibleFS) Open(name string) (fs.File, error) {
	return v.FS.Open(v.sourcePath(name))
}

func (v visibleFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if name == "." {
		return slices.Clone(v.entries), nil
	}
	return fs.ReadDir(v.FS, v.sourcePath(name))
}

func (v visibleFS) sourcePath(name string) string {
	key, rest, _ := strings.Cut(name, "/")
	if backing, ok := v.projected[key]; ok && fs.ValidPath(name) {
		return path.Join(backing, rest)
	}
	return name
}

// A projected key can be a directory when keys are mounted with nested paths.
// Report it as a directory so walkers can reach the same names as a plain tree.
// All filesystem reads use the same generation, even if Kubernetes switches
// ..data between discovery and the read that hashes or executes a file.
func readGeneration(fsys fs.ReadLinkFS, generation string) (fs.FS, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	view := visibleFS{FS: fsys, projected: make(map[string]string)}
	for _, entry := range entries {
		if entry.Name() == dataLink || entry.IsDir() && isGeneration(entry.Name()) {
			continue
		}
		backing, err := projectedPath(fsys, generation, entry)
		if err != nil {
			return nil, err
		}
		if backing != "" {
			info, err := fsys.Lstat(backing)
			if err != nil {
				return nil, fmt.Errorf("inspect projected volume entry %q: %w", entry.Name(), err)
			}
			view.projected[entry.Name()] = backing
			entry = fs.FileInfoToDirEntry(info)
		}
		view.entries = append(view.entries, entry)
	}
	keys, err := fs.ReadDir(fsys, generation)
	if err != nil {
		return nil, err
	}
	for _, entry := range keys {
		if _, ok := view.projected[entry.Name()]; !ok {
			return nil, fmt.Errorf("projected volume entry %q is not published", entry.Name())
		}
	}
	return view, nil
}

func projectedPath(fsys fs.ReadLinkFS, generation string, entry fs.DirEntry) (string, error) {
	if entry.Type()&fs.ModeSymlink == 0 {
		return "", nil
	}
	name := entry.Name()
	target, err := fsys.ReadLink(name)
	if err != nil {
		return "", fmt.Errorf("read projected volume entry %q: %w", name, err)
	}
	if filepath.ToSlash(target) == path.Join(dataLink, name) {
		return path.Join(generation, name), nil
	}
	return "", nil
}
