package atlasscript

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/fileurl"
)

// Load validates every requested document before selecting exactly one operation.
// A file, unlike a directory entry, may carry a custom extension.
func Load(paths []string, kind Kind, run string, vars map[string]cty.Value) (Script, error) {
	var scripts []Script
	for _, path := range paths {
		files, err := scriptFiles(path)
		if err != nil {
			return Script{}, err
		}
		for _, file := range files {
			data, err := os.ReadFile(file)
			if err != nil {
				return Script{}, fmt.Errorf("read --file: %w", err)
			}
			batch, err := ParseWithVariables(data, file, vars)
			if err != nil {
				return Script{}, err
			}
			scripts = append(scripts, batch...)
		}
	}
	return selectScript(scripts, kind, run)
}

func scriptFiles(path string) ([]string, error) {
	if strings.Contains(path, "://") && !fileurl.Is(path) {
		return nil, fmt.Errorf("script source must be a local path or file:// URL")
	}
	path = fileurl.Trim(path)
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read --file: %w", err)
	}
	if info.Mode().IsRegular() {
		return []string{path}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("read --file: %w", err)
	}
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".script.hcl") {
			files = append(files, filepath.Join(path, entry.Name()))
		}
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("%s holds no .script.hcl files", path)
	}
	return files, nil
}

func selectScript(scripts []Script, kind Kind, name string) (Script, error) {
	pattern, err := regexp.Compile(name)
	if err != nil {
		return Script{}, fmt.Errorf("invalid --run pattern: %w", err)
	}
	matching := make([]Script, 0, len(scripts))
	for _, script := range scripts {
		if script.Kind != kind {
			continue
		}
		if !pattern.MatchString(script.Name) {
			continue
		}
		matching = append(matching, script)
	}

	switch len(matching) {
	case 1:
		return matching[0], nil
	case 0:
		if name != "" {
			return Script{}, fmt.Errorf(
				"the file declares no %s script named %q (it declares: %s)",
				kind, name, describeScripts(scripts))
		}
		return Script{}, fmt.Errorf(
			"the file declares no %s script (it declares: %s)", kind, describeScripts(scripts))
	default:
		return Script{}, fmt.Errorf(
			"the file declares %d %s scripts; name one with --run (it declares: %s)",
			len(matching), kind, describeScripts(scripts))
	}
}

func describeScripts(scripts []Script) string {
	if len(scripts) == 0 {
		return "nothing"
	}
	described := make([]string, 0, len(scripts))
	for _, script := range scripts {
		described = append(described, fmt.Sprintf("%s %q", script.Kind, script.Name))
	}
	return strings.Join(described, ", ")
}
