package fsdurable

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Edit holds the prepared contents of one existing file until Commit.
type Edit struct {
	root             *os.Root
	target, stage    string
	original, staged fs.FileInfo
}

// StageEdit prepares a replacement beside the file that path names. It
// follows symbolic links to keep the links intact. Call Discard even after
// a successful Commit to release the directory handle.
func StageEdit(path string, original fs.FileInfo, data []byte) (*Edit, error) {
	if !original.Mode().IsRegular() {
		return nil, fmt.Errorf("cannot edit %s: expected a regular file", path)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(filepath.Dir(resolved))
	if err != nil {
		return nil, err
	}
	e := &Edit{root: root, target: filepath.Base(resolved), original: original, stage: ".ptah-edit-" + rand.Text()}
	if err := e.prepare(data); err != nil {
		e.Discard()
		return nil, err
	}
	return e, nil
}

func (e *Edit) prepare(data []byte) error {
	// A writable parent alone must not grant permission to edit the file.
	target, err := e.root.OpenFile(e.target, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	info, err := target.Stat()
	if err := errors.Join(err, target.Close()); err != nil {
		return err
	}
	if !ExpectFile(e.original).matches(info) {
		return destinationChangedError(e.target, nil)
	}
	tmp, err := e.root.OpenFile(e.stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	// Keep the handle identity for cleanup. The last write time on
	// Windows can change when the writable handle closes.
	e.staged, err = tmp.Stat()
	if err != nil {
		return errors.Join(err, tmp.Close())
	}
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	ready, err := e.root.Lstat(e.stage)
	if err != nil {
		return err
	}
	if !os.SameFile(ready, e.staged) {
		return destinationChangedError(e.stage, nil)
	}
	e.staged = ready
	return nil
}

// Commit publishes the prepared bytes if the target still matches the
// original. Publication sets the mode and syncs the file before the rename.
func (e *Edit) Commit() error {
	return PublishFileAt(e.root, e.stage, e.target, e.staged, e.original.Mode().Perm(), ExpectFile(e.original))
}

// Discard removes only the staging file owned by this edit.
func (e *Edit) Discard() {
	if info, err := e.root.Lstat(e.stage); err == nil && e.staged != nil && os.SameFile(info, e.staged) {
		_ = e.root.Remove(e.stage)
	}
	_ = e.root.Close()
}
