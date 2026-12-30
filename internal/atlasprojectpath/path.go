// Package atlasprojectpath resolves local paths declared in atlas.hcl.
package atlasprojectpath

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"ptah.run/internal/fileurl"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/pathguard"
)

// LocalDir resolves a local Atlas migration directory URL inside baseDir.
func LocalDir(rawURL, baseDir string) (string, error) {
	path, query, err := LocalDirWithQuery(rawURL, baseDir)
	if err != nil {
		return "", err
	}
	if len(query) > 0 {
		return "", fmt.Errorf("migration directory URL query parameters are not supported yet")
	}
	return path, nil
}

// LocalDirWithQuery resolves a local Atlas migration directory URL inside
// baseDir and preserves query parameters for command-specific validation.
// Absolute paths must also stay inside baseDir. Query semantics apply only to
// file:// URLs, not plain filesystem paths.
func LocalDirWithQuery(rawURL, baseDir string) (string, url.Values, error) {
	path, query, err := localPath(rawURL, "migration directories")
	if err != nil {
		return "", nil, err
	}
	resolved, err := resolveProjectPath(path, baseDir)
	if err != nil {
		return "", nil, err
	}
	return resolved, query, nil
}

// SchemaFileURLs resolves local Atlas schema file URLs relative to baseDir.
func SchemaFileURLs(rawURLs []string, baseDir string) ([]string, error) {
	resolved := make([]string, 0, len(rawURLs))
	for _, rawURL := range rawURLs {
		value, err := SchemaFileURL(rawURL, baseDir)
		if err != nil {
			return nil, err
		}
		resolved = append(resolved, value)
	}
	return resolved, nil
}

// SchemaFileURL resolves one local Atlas schema file URL relative to baseDir.
func SchemaFileURL(rawURL, baseDir string) (string, error) {
	path, query, err := localPath(rawURL, "schema files")
	if err != nil {
		return "", err
	}
	resolved, err := resolveUnrootedPath(path, baseDir)
	if err != nil {
		return "", err
	}
	// Escape the path alone so a Windows drive stays after file://.
	result := "file://" + (&url.URL{Path: filepath.ToSlash(resolved)}).EscapedPath()
	if len(query) > 0 {
		if !IsMigrationDirectory(resolved) {
			return "", fmt.Errorf("schema file URL query parameters are not supported yet")
		}
		if err := ValidateMigrationQuery(query); err != nil {
			return "", err
		}
		result += "?" + query.Encode()
	}
	return result, nil
}

func localPath(rawURL, resource string) (path string, query url.Values, err error) {
	value := strings.TrimSpace(rawURL)
	if value == "" {
		return "", nil, fmt.Errorf("%s URL is required", resource)
	}
	if !fileurl.Is(value) {
		if strings.Contains(value, "://") {
			return "", nil, fmt.Errorf("only local file:// %s are supported", resource)
		}
		return filepath.Clean(filepath.FromSlash(value)), nil, nil
	}
	base, rawQuery, _ := strings.Cut(value, "?")
	if rawQuery != "" {
		query, err = url.ParseQuery(rawQuery)
		if err != nil {
			return "", nil, fmt.Errorf("parse %s URL query: %w", resource, err)
		}
	}
	path = fileurl.Trim(base)
	if path == "" {
		path = "."
	}
	path, err = url.PathUnescape(path)
	if err != nil {
		return "", nil, fmt.Errorf("decode %s URL path: %w", resource, err)
	}
	return filepath.Clean(filepath.FromSlash(path)), query, nil
}

func resolveProjectPath(path, baseDir string) (string, error) {
	if strings.TrimSpace(baseDir) == "" {
		return "", fmt.Errorf("atlas.hcl base directory is required")
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(baseDir, path)
	}
	return pathguard.ResolveWithinRoot(path, baseDir)
}

func resolveUnrootedPath(path, baseDir string) (string, error) {
	if filepath.IsAbs(path) {
		return pathguard.ResolveWithinRoot(path, "")
	}
	if strings.TrimSpace(baseDir) == "" {
		return "", fmt.Errorf("atlas.hcl base directory is required")
	}
	return pathguard.ResolveWithinRoot(filepath.Join(baseDir, path), "")
}

// IsMigrationDirectory recognizes the same directory during atlas.hcl path
// resolution and schema source classification. A query alone never turns
// a SQL schema directory into executable migrations.
func IsMigrationDirectory(directory string) bool {
	info, err := os.Stat(filepath.Join(directory, migratesum.AtlasFileName))
	return err == nil && info.Mode().IsRegular()
}

// ValidateMigrationQuery accepts one replay layout and one inclusive cutoff.
func ValidateMigrationQuery(query url.Values) error {
	for key, values := range query {
		if key != "format" && key != "version" {
			return fmt.Errorf("migration directory URL query parameter %q is not supported yet", key)
		}
		if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			return fmt.Errorf("migration directory URL needs one nonempty %q value", key)
		}
	}
	return nil
}
