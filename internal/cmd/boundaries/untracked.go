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

// overlay is the build flag that hides from the loader the Go files git does
// not track, the function that removes what the flag reads, and the files it
// hides. The flag is empty and remove does nothing where git tracks every Go
// file.
type overlay struct {
	flag      string
	remove    func()
	untracked []string
}

// trackedOnly is the [overlay] that hides every Go file under root that git
// does not track.
//
// The rules count what tracked files declare. packages.Load lists the files of
// a package from its directory, so an untracked file there, a scratch file or
// one a branch has not added yet, would add its imports and its declarations
// to the package, and a forbidden import in it would fail the gate on a tree
// that holds none (stokaro/ptah#7406). The go command reads an overlay whose
// replacement for a file is empty as the file deleted, so both contours load
// the tracked files alone, from one load each, with no copy of the tree.
func trackedOnly(root string) (overlay, error) {
	none := overlay{remove: func() {}}
	untracked, err := untrackedGoFiles(root)
	if err != nil || len(untracked) == 0 {
		return none, err
	}
	replace := make(map[string]string, len(untracked))
	for _, name := range untracked {
		replace[filepath.Join(root, filepath.FromSlash(name))] = ""
	}
	encoded, err := json.Marshal(struct {
		Replace map[string]string
	}{Replace: replace})
	if err != nil {
		return none, fmt.Errorf("encode the overlay of untracked files: %w", err)
	}
	file, err := os.CreateTemp("", "ptah-boundaries-overlay-*.json")
	if err != nil {
		return none, fmt.Errorf("create the overlay of untracked files: %w", err)
	}
	remove := func() { _ = os.Remove(file.Name()) }
	_, writeErr := file.Write(encoded)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		remove()
		return none, fmt.Errorf("write the overlay of untracked files: %w", errors.Join(writeErr, closeErr))
	}
	return overlay{flag: "-overlay=" + file.Name(), remove: remove, untracked: untracked}, nil
}

// untrackedHint ends the error of a load that hid untracked, the Go files git
// does not track. The load fails for one of them only where a tracked file
// needs what it declares, and the error does not say which, so the hint is
// conditional and names a few of the files.
func untrackedHint(untracked []string) string {
	const shown = 3
	names := strings.Join(untracked[:min(shown, len(untracked))], ", ")
	if len(untracked) > shown {
		names += fmt.Sprintf(" and %d more", len(untracked)-shown)
	}
	return "; the load reads tracked Go files only, so if the failure names a package or a symbol of an " +
		"untracked Go file (" + names + "), git add that file"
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
