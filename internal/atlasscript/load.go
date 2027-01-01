package atlasscript

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/fileurl"
	"ptah.run/internal/hcldiag"
)

// File is the text of one script file under the name its errors give.
type File struct {
	Name string
	Data []byte
}

// Load reads the files paths name, as [ReadFiles] does, and selects one script
// of them, as [LoadFiles] does.
func Load(paths []string, kind Kind, run string, vars map[string]cty.Value) (Script, error) {
	files, err := ReadFiles(paths)
	if err != nil {
		return Script{}, err
	}
	return LoadFiles(files, kind, run, vars)
}

// ReadFiles reads script files from disk: each of paths is a file, or a
// directory whose `.script.hcl` files are read in name order. A file, unlike a
// directory entry, may have another extension. A path may be a file:// URL.
func ReadFiles(paths []string) ([]File, error) {
	var read []File
	for _, path := range paths {
		names, err := scriptFiles(path)
		if err != nil {
			return nil, err
		}
		for _, name := range names {
			data, err := os.ReadFile(name)
			if err != nil {
				return nil, fmt.Errorf("read --file: %w", err)
			}
			read = append(read, File{Name: name, Data: data})
		}
	}
	return read, nil
}

// LoadFiles parses files with vars and selects the one script of kind whose
// name run matches.
func LoadFiles(files []File, kind Kind, run string, vars map[string]cty.Value) (Script, error) {
	var scripts []Script
	for _, file := range files {
		batch, err := ParseWithVariables(file.Data, file.Name, vars)
		if err != nil {
			return Script{}, err
		}
		scripts = append(scripts, batch...)
	}
	return selectScript(scripts, kind, run)
}

// CheckSyntax reports the first of files that is not HCL, and refuses files that
// declare no script at all. It evaluates nothing, so a script whose variables
// have no value yet passes: it is the check for publishing a script, which
// happens before anybody runs it.
func CheckSyntax(files []File) error {
	declared := false
	for _, file := range files {
		if err := hcldiag.CheckNesting(file.Data, file.Name); err != nil {
			return err
		}
		parsed, diags := hclsyntax.ParseConfig(file.Data, file.Name, hcl.Pos{Line: 1, Column: 1})
		if diags.HasErrors() {
			return &ParseError{Message: diags.Error()}
		}
		body, ok := parsed.Body.(*hclsyntax.Body)
		if !ok {
			return &ParseError{Message: "the document is not HCL native syntax"}
		}
		declared = declared || slices.ContainsFunc(body.Blocks, func(block *hclsyntax.Block) bool { return block.Type == "script" })
	}
	if !declared {
		return errors.New("the files declare no script")
	}
	return nil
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
