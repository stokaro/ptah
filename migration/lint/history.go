package lint

import (
	"fmt"
	"maps"
	"path"
	"slices"
)

// HistoryChange describes one versioned migration in a Git changeset.
// BaseLatest is set only for a new file below the base version.
// An existing path is edited or deleted.
type HistoryChange struct {
	Version         int64
	BaseLatest      string
	Edited, Deleted bool
}

func historyRules() []Rule {
	return []Rule{
		historyRule("file-form/out-of-order", "migration added out of order", func(c HistoryChange) string {
			if c.BaseLatest == "" {
				return ""
			}
			return fmt.Sprintf("migration version %d sorts before version %s in the Git base. Assign a later version before merging", c.Version, c.BaseLatest)
		}),
		historyRule("file-form/edited-migration", "versioned migration changed", func(c HistoryChange) string {
			switch {
			case c.Deleted:
				return "versioned migration deleted since the Git base. Restore it and put the change in a new migration"
			case c.Edited:
				return "versioned migration edited since the Git base. Restore it and put the change in a new migration"
			default:
				return ""
			}
		}),
	}
}

func historyRule(name, title string, message func(HistoryChange) string) Rule {
	return Rule{Name: name, Title: title, Severity: SeverityWarning, CheckFile: func(file *File) []Finding {
		text := message(file.history)
		if text == "" || file.Repeatable {
			return nil
		}
		return []Finding{{File: file.Path, Rule: name, Title: title, Message: text}}
	}}
}

func deletedMigrations(opts Options) []File {
	var missing []File
	for _, name := range slices.Sorted(maps.Keys(opts.Selection.History)) {
		change := opts.Selection.History[name]
		if change.Deleted {
			missing = append(missing, File{Name: name, Path: path.Join(opts.PathPrefix, name), Version: change.Version, Selected: true, Direction: "up", IsUp: true, history: change})
		}
	}
	return missing
}
