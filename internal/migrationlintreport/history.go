package migrationlintreport

import (
	"context"
	"fmt"
	"path"
	"strings"

	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// Count a rename as a deletion and an addition. Otherwise Git's similarity
// threshold decides whether an already deployed migration disappeared.
func gitHistorySelection(ctx context.Context, root, base, dir string, format migrationfile.DirFormat, repeatables map[string]struct{}) (lintVersionSelection, error) {
	patch, err := gitOutput(ctx, root, "diff", "--name-status", "-z", "--no-renames", "--diff-filter=ACMRDT", "--end-of-options", base+"...HEAD", "--", dir)
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("detect git changeset against %q: %w", base, err)
	}
	// The diff starts at the merge base to isolate this branch's changes.
	// Compare their versions with the base tip. Newer files may have
	// shipped on that branch since this work branched off.
	tip, err := gitOutput(ctx, root, "rev-parse", "--verify", "--end-of-options", base+"^{commit}")
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("resolve Git base %q: %w", base, err)
	}
	listing, err := gitOutput(ctx, root, "ls-tree", "-r", "--name-only", "-z", strings.TrimSpace(tip), "--", dir)
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("list migrations at the merge base: %w", err)
	}
	var latest string
	for name := range strings.SplitSeq(listing, "\x00") {
		if _, file, ok := historyVersion(name, dir, format, repeatables); ok && (latest == "" || compareRevisionVersionKeys(file.RevisionVersion(), latest) > 0) {
			latest = file.RevisionVersion()
		}
	}
	history := make(map[string]lint.HistoryChange)
	var changed strings.Builder
	for patch != "" {
		status, rest, found := strings.Cut(patch, "\x00")
		name, tail, complete := strings.Cut(rest, "\x00")
		if !found || !complete {
			return lintVersionSelection{}, fmt.Errorf("incomplete git diff record for %q", base)
		}
		patch = tail
		if status != "D" {
			changed.WriteString(name)
			changed.WriteByte(0)
		}
		relative, file, ok := historyVersion(name, dir, format, repeatables)
		if !ok {
			continue
		}
		change := lint.HistoryChange{Version: file.Version}
		switch status {
		case "D":
			change.Deleted = true
		case "M", "T":
			change.Edited = true
		case "A":
			if latest == "" || compareRevisionVersionKeys(file.RevisionVersion(), latest) >= 0 {
				continue
			}
			change.BaseLatest = latest
		default:
			continue
		}
		history[relative] = change
	}
	selection, err := migrationSelectionFromChangedPaths(changed.String(), dir, format, repeatables)
	selection.history = history
	return selection, err
}

func historyVersion(name, dir string, format migrationfile.DirFormat, repeatables map[string]struct{}) (string, *migrationfile.File, bool) {
	relative, inDir := pathInDir(name, dir)
	if !inDir || !strings.EqualFold(path.Ext(name), ".sql") {
		return "", nil, false
	}
	if _, ok := repeatables[relative]; ok {
		return "", nil, false
	}
	file, err := parseChangedMigrationName(path.Base(name), format)
	if err != nil || file.Repeatable || file.Version < 0 {
		return "", nil, false
	}
	return relative, file, true
}
