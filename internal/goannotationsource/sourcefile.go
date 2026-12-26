package goannotationsource

import (
	"fmt"
	"io/fs"
)

// SelectedFile returns information about a regular Go annotation source, or
// nil for an entry outside the selection. The parser and snapshot share this
// check because skipping a linked directory can leave the desired schema
// without the tables that directory declares. action names the operation in
// a refusal.
func SelectedFile(fsys fs.FS, name string, entry fs.DirEntry, action string) (fs.FileInfo, error) {
	if entry.Type()&fs.ModeSymlink != 0 {
		return nil, refuseSourceLink(fsys, name, entry, action)
	}
	if !IsSource(name) {
		return nil, nil
	}
	info, err := entry.Info()
	if err != nil {
		return nil, fmt.Errorf("stat Go source %s: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("refuse to %s non-regular Go source %s", action, name)
	}
	return info, nil
}

func refuseSourceLink(fsys fs.FS, name string, entry fs.DirEntry, action string) error {
	source := IsSource(name)
	skipDir := SkipDirectory(entry.Name())
	if !source && skipDir {
		return nil
	}
	if source && !skipDir {
		return fmt.Errorf("refuse to %s symlinked Go source %s", action, name)
	}
	info, err := fs.Stat(fsys, name)
	if err == nil && info.IsDir() {
		if skipDir {
			return nil
		}
		return fmt.Errorf("refuse to %s symlinked Go source directory %s", action, name)
	}
	if source {
		return fmt.Errorf("refuse to %s symlinked Go source %s", action, name)
	}
	if err != nil {
		return fmt.Errorf("refuse to %s unresolved Go source link %s: %w", action, name, err)
	}
	return nil
}
