// Package configpath checks the conventional names of optional configuration files.
package configpath

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
)

// CheckYML checks the alternate extension only when the conventional .yaml
// file is missing. A typo must not silently disable the project policy.
func CheckYML(fsys fs.FS, name, flag string) error {
	alternate := strings.TrimSuffix(name, ".yaml") + ".yml"
	_, err := fs.Stat(fsys, alternate)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("check for %s: %w", alternate, err)
	default:
		return fmt.Errorf("found %s: rename it to %s or select it explicitly with %s", alternate, name, flag)
	}
}
