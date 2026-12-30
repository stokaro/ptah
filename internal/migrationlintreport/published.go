package migrationlintreport

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"

	"ptah.run/migration/migrationfile"
)

// ValidateBase keeps explicit empty selectors and ambiguous requests out of
// both adapters before they fetch a directory or connect to a dev database.
func ValidateBase(base string, changed ChangedOptions) error {
	if !changed.Base {
		return nil
	}
	if strings.TrimSpace(base) == "" {
		return errors.New("--base requires a published migration directory")
	}
	if changed.Latest || changed.GitBase || changed.GitDir {
		return errors.New("--base, --latest and --git-base are mutually exclusive")
	}
	return nil
}

// PublishedFiles compares original SQL bytes, including down migrations.
// A published edit or removal invalidates the requested baseline.
func PublishedFiles(base, current fs.FS) (map[string]bool, error) {
	names := make(map[string]bool)
	err := fs.WalkDir(base, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.EqualFold(path.Ext(name), ".sql") {
			return nil
		}
		before, err := fs.ReadFile(base, name)
		if err != nil {
			return err
		}
		after, err := fs.ReadFile(current, name)
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("published migration %q is missing locally", name)
		}
		if err != nil {
			return err
		}
		if !bytes.Equal(before, after) {
			return fmt.Errorf("published migration %q differs from the local file", name)
		}
		names[name] = true
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("compare --base: %w", err)
	}
	return names, nil
}

func (opts Options) unpublishedSelection(fsys fs.FS) (lintVersionSelection, error) {
	format, err := migrationfile.ParseDirFormat(opts.DirFormat)
	if err != nil {
		return lintVersionSelection{}, err
	}
	repeatables, err := selectorRepeatables(fsys, format, opts.Compatibility)
	if err != nil {
		return lintVersionSelection{}, err
	}
	unknown, err := unversionedSQLFiles(fsys, format, repeatables)
	if err != nil {
		return lintVersionSelection{}, err
	}
	if len(unknown) != 0 {
		return lintVersionSelection{}, fmt.Errorf("--base requires versioned migrations, found %s", strings.Join(unknown, ", "))
	}
	files, err := migrationfile.Discover(fsys, format)
	if err != nil {
		return lintVersionSelection{}, err
	}
	selected := newLintVersionSelection()
	selected.restricted = true
	for _, file := range files {
		if !opts.Published[file.Path] {
			selected.add(file)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(repeatables)) {
		if !opts.Published[name] {
			selected.repeatables = append(selected.repeatables, name)
		}
	}
	selected.sort()
	return selected, nil
}
