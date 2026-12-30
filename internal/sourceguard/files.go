// Package sourceguard selects source files for repository checks.
package sourceguard

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

// Root returns the root of the current Git worktree.
func Root() (string, error) {
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("find repository root: %w", err)
	}
	return strings.TrimSuffix(string(out), "\n"), nil
}

// GoFiles returns the full Go corpus, including tests. Small fixture
// repositories and guards with a narrower scope use Files directly.
func GoFiles(root string) ([]string, error) {
	files, err := Files(root, "*.go")
	if err != nil {
		return nil, err
	}
	if len(files) <= 1000 {
		return nil, fmt.Errorf("Go file count unexpectedly low: %d", len(files))
	}
	return files, nil
}

// Files lists existing files in Git path notation. Git skips nested
// worktrees. Before a move is staged the index still names the old path,
// while the new path appears only in the untracked set.
func Files(root string, patterns ...string) ([]string, error) {
	cmd := exec.Command("git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--")
	cmd.Args = append(cmd.Args, patterns...)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("list %v: %w", patterns, err)
	}
	var files []string
	for path := range strings.SplitSeq(string(out), "\x00") {
		if path == "" {
			continue
		}
		info, statErr := os.Stat(filepath.Join(root, filepath.FromSlash(path)))
		if errors.Is(statErr, fs.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return nil, fmt.Errorf("stat %s: %w", path, statErr)
		}
		if info.Mode().IsRegular() {
			files = append(files, path)
		}
	}
	slices.Sort(files)
	return slices.Compact(files), nil
}
