// Package privatelock keeps local database lock files in a private directory
// under the user's cache. These locks serialize processes of one account.
package privatelock

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Path creates or verifies the private directory for a lock namespace.
func Path(namespace, identity string) (string, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(cache, namespace)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || !private(info) {
		return "", fmt.Errorf("lock directory %q must be private and owned by the current user", dir)
	}
	return filepath.Join(dir, fmt.Sprintf("%x.lock", sha256.Sum256([]byte(identity)))), nil
}

// Open refuses a link or another user's file even inside a private directory.
func Open(path string) (*os.File, error) {
	dir, name := filepath.Split(path)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err == nil && (!info.Mode().IsRegular() || !private(info)) {
		return nil, fmt.Errorf("lock %q must be a private regular file owned by the current user", path)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o600)
}
