package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// trackedOnly is the build flag that hides from the loader every Go file under
// root that git does not track, and a function that removes what the flag
// reads. Both are empty where git tracks every Go file.
//
// The rules count what tracked files declare. packages.Load lists the files of
// a package from its directory, so an untracked file there, a scratch file or
// one a branch has not added yet, would add its imports and its declarations
// to the package, and a forbidden import in it would fail the gate on a tree
// that holds none (stokaro/ptah#7406). The go command reads an overlay whose
// replacement for a file is empty as the file deleted, so both contours load
// the tracked files alone, from one load each, with no copy of the tree.
func trackedOnly(root string) (string, func(), error) {
	untracked, err := untrackedGoFiles(root)
	if err != nil || len(untracked) == 0 {
		return "", func() {}, err
	}
	replace := make(map[string]string, len(untracked))
	for _, name := range untracked {
		replace[filepath.Join(root, filepath.FromSlash(name))] = ""
	}
	overlay, err := json.Marshal(struct {
		Replace map[string]string
	}{Replace: replace})
	if err != nil {
		return "", func() {}, fmt.Errorf("encode the overlay of untracked files: %w", err)
	}
	file, err := os.CreateTemp("", "ptah-boundaries-overlay-*.json")
	if err != nil {
		return "", func() {}, fmt.Errorf("create the overlay of untracked files: %w", err)
	}
	remove := func() { _ = os.Remove(file.Name()) }
	_, writeErr := file.Write(overlay)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		remove()
		return "", func() {}, fmt.Errorf("write the overlay of untracked files: %w", errors.Join(writeErr, closeErr))
	}
	return "-overlay=" + file.Name(), remove, nil
}

// untrackedGoFiles lists the Go files under root that git does not track,
// ignored ones included, relative to root with forward slashes. git does not
// descend into a nested repository, such as a linked worktree parked under the
// root, which is another module that the loader does not read either.
func untrackedGoFiles(root string) ([]string, error) {
	command := exec.Command("git", "ls-files", "-z", "--others", "--", "*.go")
	command.Dir = root
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("git ls-files --others: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var names []string
	for name := range strings.SplitSeq(string(out), "\x00") {
		if name != "" {
			names = append(names, name)
		}
	}
	return names, nil
}
