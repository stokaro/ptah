package providerhost

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
)

// launchExecutable keeps the pinned path private from verification through
// process exit. The SDK also checks the digest on this copy. The original
// path can change between those checks without changing the bytes we start.
func launchExecutable(spec Spec) (string, func(), error) {
	if spec.SHA256 == "" {
		return spec.Executable, func() {}, nil
	}
	if !filepath.IsAbs(spec.Executable) {
		return "", nil, errors.New("expected an absolute provider executable path")
	}
	if _, err := exec.LookPath(spec.Executable); err != nil {
		return "", nil, fmt.Errorf("check provider executable permissions: %w", err)
	}
	dir, err := os.MkdirTemp("", "ptah-provider-")
	if err != nil {
		return "", nil, fmt.Errorf("create private provider directory: %w", err)
	}
	remove := sync.OnceFunc(func() { _ = os.RemoveAll(dir) })
	dst := filepath.Join(dir, filepath.Base(spec.Executable))
	if err := copyPinnedExecutable(spec, dst); err != nil {
		remove()
		return "", nil, err
	}
	return dst, remove, nil
}

func copyPinnedExecutable(spec Spec, dst string) error {
	file, err := os.Open(spec.Executable)
	if err != nil {
		return fmt.Errorf("open provider executable: %w", err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("the provider executable must be a regular file")
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create private provider copy: %w", err)
	}
	digest := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(out, digest), file)
	if err := errors.Join(copyErr, out.Close()); err != nil {
		return fmt.Errorf("copy provider executable: %w", err)
	}
	if !strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), spec.SHA256) {
		return errors.New("provider executable does not match the pinned SHA-256 digest")
	}
	// The file is in the host's private directory. Only its owner may run it.
	if err := os.Chmod(dst, 0o700); err != nil { // #nosec G302 -- the verified private copy must be executable by the host.
		return fmt.Errorf("make the private provider copy executable: %w", err)
	}
	return nil
}
