//go:build !windows

package fsdurable

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// MoveFileNoReplace publishes oldPath at newPath without replacing an
// existing entry. Callers must sync the containing directory afterwards.
//
// The rename that refuses an existing destination, or a hard link where the
// filesystem does not have that rename, decides and publishes in one step. A
// FAT32 volume on macOS has neither. There the destination is created
// exclusively and the contents are copied into it, so an existing entry is still
// refused without a window, but a reader can see a file that is not complete
// yet. A copy that fails is removed, and oldPath stays where it is.
func MoveFileNoReplace(oldPath, newPath string) error {
	return moveFileNoReplace(oldPath, newPath, renamePathNoReplace, os.Link)
}

// moveFileNoReplace is [MoveFileNoReplace] with the two operations a filesystem
// can lack.
func moveFileNoReplace(oldPath, newPath string, rename, link func(oldPath, newPath string) error) error {
	err := rename(oldPath, newPath)
	if !errors.Is(err, ErrConditionalPublicationUnsupported) {
		return err
	}
	err = link(oldPath, newPath)
	if err != nil && !errors.Is(err, os.ErrExist) {
		err = copyNoReplace(oldPath, newPath)
	}
	if err != nil {
		return err
	}
	if err := os.Remove(oldPath); err != nil {
		return errors.Join(err, os.Remove(newPath))
	}
	return nil
}

// copyNoReplace writes the contents and the permissions of oldPath into a new
// file at newPath, and refuses an entry that exists there.
func copyNoReplace(oldPath, newPath string) (err error) {
	source, err := os.Open(oldPath) // #nosec G304 -- the caller's own staged file
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	info, err := source.Stat()
	if err != nil {
		return err
	}
	// #nosec G304 -- the caller's own destination
	destination, err := os.OpenFile(newPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(destination, source)
	err = errors.Join(copyErr, destination.Chmod(info.Mode().Perm()), destination.Sync(), destination.Close())
	if err != nil {
		return errors.Join(err, os.Remove(newPath))
	}
	return nil
}

// renamePathNoReplace is the conditional rename of two paths. The system call
// reads a relative name from the directory it is given, so both are made
// absolute first.
func renamePathNoReplace(oldPath, newPath string) error {
	oldAbsolute, err := filepath.Abs(oldPath)
	if err != nil {
		return err
	}
	newAbsolute, err := filepath.Abs(newPath)
	if err != nil {
		return err
	}
	return classifyConditionalRename(
		"renameat-noreplace",
		oldPath,
		newPath,
		withDirFD(filepath.Dir(newAbsolute), func(dirfd int) error {
			return renameNoReplaceAt(dirfd, oldAbsolute, newAbsolute)
		}),
	)
}
