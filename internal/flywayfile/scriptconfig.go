package flywayfile

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
)

// ScriptConfigExtension follows the whole name of a migration in the name of its
// script configuration: V2__a.sql.conf configures V2__a.sql.
const ScriptConfigExtension = ".conf"

// ScriptConfig is what the script configuration of one migration changes. The zero
// value is a migration without one.
type ScriptConfig struct {
	// KeepPlaceholders says that Flyway sent the text of the file as it is, a
	// `${name}` in it included.
	KeepPlaceholders bool
	// NoTransaction says that Flyway ran the file outside a transaction.
	NoTransaction bool
}

// ReadScriptConfig reads the script configuration of the migration name in fsys. ok
// is false when the migration has none.
//
// A key whose effect Ptah cannot keep is an error, and so is one that Flyway 13.15.0
// refuses. The effect of shouldExecute is that the migration can be left out, by an
// expression over values the file does not hold.
func ReadScriptConfig(fsys fs.FS, name string) (config ScriptConfig, ok bool, err error) {
	path := name + ScriptConfigExtension
	content, err := fs.ReadFile(fsys, path)
	if errors.Is(err, fs.ErrNotExist) {
		return ScriptConfig{}, false, nil
	}
	if err != nil {
		return ScriptConfig{}, false, fmt.Errorf("read %q: %w", path, err)
	}
	for _, line := range logicalLines(string(content)) {
		key, value := cutProperty(line)
		if err := config.set(key, value); err != nil {
			return ScriptConfig{}, false, fmt.Errorf("Flyway script configuration %q: %w", path, err)
		}
	}
	return config, true, nil
}

func (c *ScriptConfig) set(key, value string) error {
	var err error
	switch key {
	case "placeholderReplacement":
		c.KeepPlaceholders, err = isFalse(key, value)
		return err
	case "executeInTransaction":
		c.NoTransaction, err = isFalse(key, value)
		return err
	case "shouldExecute":
		if !strings.EqualFold(value, "true") {
			return fmt.Errorf("%s is %q, so Flyway can leave the migration out; delete the migration if it never ran, "+
				"or the key if it did", key, value)
		}
		return nil
	case "encoding":
		if !strings.EqualFold(value, "UTF-8") {
			return fmt.Errorf("%s is %q, and Ptah reads UTF-8; save the migration as UTF-8 and delete the key", key, value)
		}
		return nil
	default:
		return fmt.Errorf("%q is not a key of a script configuration", key)
	}
}

func isFalse(key, value string) (bool, error) {
	switch strings.ToLower(value) {
	case "false":
		return true, nil
	case "true":
		return false, nil
	default:
		return false, fmt.Errorf("%s is %q, and it is either true or false", key, value)
	}
}

// logicalLines returns the lines of a Java properties file that hold a property. A
// line that ends in a backslash goes on in the next one.
func logicalLines(content string) []string {
	var lines []string
	pending := ""
	for line := range strings.Lines(content) {
		line = strings.TrimLeft(strings.TrimRight(line, "\r\n"), " \t\f")
		if pending == "" && (line == "" || line[0] == '#' || line[0] == '!') {
			continue
		}
		pending += line
		if before, continues := strings.CutSuffix(pending, `\`); continues {
			pending = before
			continue
		}
		lines = append(lines, pending)
		pending = ""
	}
	if pending != "" {
		lines = append(lines, pending)
	}
	return lines
}

// cutProperty splits a property at the first equals sign, colon or blank.
func cutProperty(line string) (key, value string) {
	end := strings.IndexAny(line, "=: \t\f")
	if end < 0 {
		return line, ""
	}
	value = strings.TrimLeft(line[end:], " \t\f")
	if value != "" && (value[0] == '=' || value[0] == ':') {
		value = value[1:]
	}
	return line[:end], strings.TrimSpace(value)
}
