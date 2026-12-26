// Package manageddata reads and resolves declarative row data. Parsing stays
// outside the desired-schema model so contextual provider contracts can carry
// row declarations without importing a YAML parser or reading source files.
package manageddata

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/pathguard"
)

const (
	// nullTag and stringTag are the resolved YAML tags this loader tests
	// against. yaml.Node reports a resolved tag for every scalar, so a plain
	// `null` and a quoted "null" differ here and nowhere else.
	nullTag   = "!!null"
	stringTag = "!!str"
)

// ErrOutsideRoot reports a row file [LoadRows] or [LoadRowValues] refused to
// read because the path a declaration names leaves the root the caller gave.
var ErrOutsideRoot = pathguard.ErrOutsideRoot

// LoadRows reads the YAML row-data file referenced by md and returns its
// rows as an ordered slice of column maps.
//
// The Go parser's ParseDir and ParseDirRaw record an absolute md.SourceDir,
// preserving the originating root when several Go roots are merged. Its
// ParseFS and ParseSource
// cannot provide a host-filesystem root, so their relative SourceDir is resolved
// against rootDir. md.File is always resolved relative to that source directory,
// and a backslash in it separates components as a forward slash does, on every
// platform.
//
// rootDir also bounds the read. A declaration's path is data, and a schema is not
// always one the reader wrote, so a file outside rootDir is refused with an error
// matching [ErrOutsideRoot] and none of it is read. That covers a path that climbs
// out, a symbolic link that leaves, and a path starting at a root (a leading slash,
// a leading backslash or a drive letter, on every platform). An empty rootDir has
// nothing to bound the read with and is refused the same way.
//
// The file must be a top-level YAML list of mappings, one mapping per row:
//
//   - code: US
//     name: United States
//   - code: CZ
//     name: Czechia
//
// Each mapping becomes one map[string]any whose keys are the column names. This
// makes the declarative data model testable; the later data-diff phase consumes
// the returned rows to compute row-level changes.
//
// An empty, null, or whitespace-only file yields no rows and no error. A
// file must contain at most one YAML document. Unsafe numeric conversions
// return an error naming the table, row, and column.
func LoadRows(rootDir string, md schemamodel.ManagedData) ([]map[string]any, error) {
	rows, err := LoadRowValues(rootDir, md)
	if err != nil {
		return nil, err
	}
	md.Rows = rows
	return ResolveRows(md)
}

// LoadRowValues reads the YAML row-data file referenced by md and
// returns its rows with every value preserved as the scalar that declared it.
//
// Paths resolve and are bounded exactly as [LoadRows] resolves and bounds them. The
// two loaders read the same file and differ in what they keep: this one preserves the
// declaration, so it is what publication and planning read, while
// LoadRows resolves to Go values for callers that compare against a
// live row set.
//
// An empty, null, or whitespace-only file yields no rows and no error. A
// second document is refused. A nested structure, an anchor alias, a
// non-scalar column name, and a repeated column are also refused.
func LoadRowValues(rootDir string, md schemamodel.ManagedData) ([]schemamodel.ManagedRow, error) {
	path, content, err := readRowFile(rootDir, md)
	if err != nil {
		return nil, err
	}
	document, err := decodeRowDocument(content)
	if err != nil {
		return nil, fmt.Errorf("parse managed data file %q for table %q: %w", path, md.Table, err)
	}
	if document.Kind == 0 || len(document.Content) == 0 {
		return nil, nil
	}
	root := document.Content[0]
	if root.Kind == yaml.ScalarNode && root.Tag == nullTag {
		return nil, nil
	}
	if root.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf(
			"managed data file %q for table %q must be a YAML list of mappings",
			path, md.Table,
		)
	}
	rows := make([]schemamodel.ManagedRow, 0, len(root.Content))
	for index, item := range root.Content {
		row, err := managedRowFromNode(item)
		if err != nil {
			return nil, fmt.Errorf(
				"managed data file %q for table %q, row %d: %w",
				path, md.Table, index+1, err,
			)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func decodeRowDocument(content []byte) (yaml.Node, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		if errors.Is(err, io.EOF) {
			return yaml.Node{}, nil
		}
		return yaml.Node{}, err
	}
	var extra yaml.Node
	switch err := decoder.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return document, nil
	case err != nil:
		return yaml.Node{}, err
	default:
		return yaml.Node{}, errors.New("multiple YAML documents are not supported")
	}
}

// readRowFile is the one read of a row file both loaders share, so no caller of
// either can reach the file without the boundary. It returns the resolved path for
// the loaders' own errors.
func readRowFile(rootDir string, md schemamodel.ManagedData) (string, []byte, error) {
	table := schemamodel.QualifyTableName(md.Schema, md.Table)
	if strings.TrimSpace(rootDir) == "" {
		return "", nil, fmt.Errorf("managed data file %q for table %s: %w: no root was given", md.File, table, ErrOutsideRoot)
	}
	if pathguard.StartsAtRoot(md.File) {
		return "", nil, fmt.Errorf(
			"managed data file %q for table %s: a path starting at a root is %w %q",
			md.File, table, ErrOutsideRoot, rootDir,
		)
	}
	sourceDir := md.SourceDir
	if !filepath.IsAbs(sourceDir) {
		sourceDir = filepath.Join(rootDir, sourceDir)
	}
	path := filepath.Join(sourceDir, filepath.FromSlash(strings.ReplaceAll(md.File, `\`, "/")))

	content, err := pathguard.ReadFileWithinRoot(path, rootDir)
	if errors.Is(err, ErrOutsideRoot) {
		return "", nil, fmt.Errorf("managed data file %q for table %s: %w", md.File, table, err)
	}
	if err != nil {
		return "", nil, fmt.Errorf("read managed data file %q for table %q: %w", path, md.Table, err)
	}
	return path, content, nil
}

// ResolveRows returns the rows md carries as the column maps a row
// comparison consumes, the shape [LoadRows] returns for the same
// declaration read from its file.
//
// A declaration that carries its rows is the only form a published artifact
// has: the artifact travels without the working copy the annotation pointed
// into, so md.File and md.SourceDir there name no file this process can read.
// Callers that accept both forms resolve the carried rows through this function
// and read the file through LoadRows, so the two answer alike about the
// same declaration.
//
// Each value resolves by its YAML scalar tag. Numbers whose SQL spelling
// would differ from their declaration must be quoted. A timestamp resolves
// to time.Time. A nil md.Rows returns no rows and no error because the
// declaration has not been read. An invalid value is reported with its
// table, row, and column.
func ResolveRows(md schemamodel.ManagedData) ([]map[string]any, error) {
	if md.Rows == nil {
		return nil, nil
	}
	rows := make([]map[string]any, 0, len(md.Rows))
	for index, declared := range md.Rows {
		row := make(map[string]any, len(declared))
		for column, value := range declared {
			resolved, err := resolveManagedValue(value)
			if err != nil {
				return nil, fmt.Errorf(
					"managed data for table %q, row %d, column %q: %w",
					schemamodel.QualifyTableName(md.Schema, md.Table), index+1, column, err,
				)
			}
			row[column] = resolved
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// resolveManagedValue keeps string text and delegates typed scalars to YAML.
// Numeric values must keep their spelling through SQL literal rendering.
func resolveManagedValue(value schemamodel.ManagedValue) (any, error) {
	if value.Null {
		return nil, nil
	}
	switch value.Tag {
	case "", "str":
		return value.Text, nil
	case "int", "float", "bool", "timestamp":
		var resolved any
		if err := yaml.Unmarshal([]byte(value.Text), &resolved); err != nil {
			return nil, fmt.Errorf("%q is tagged %q and does not parse as one: %w", value.Text, value.Tag, err)
		}
		got := managedValueTag(resolved)
		if got == "int" || got == "float" {
			// SQL renders an integer in base 10 and a float using Go's
			// shortest round-trip decimal spelling, as fmt.Sprint does.
			if printed := fmt.Sprint(resolved); value.Text != printed {
				return nil, fmt.Errorf("number %q would be rendered as %q in SQL; quote the value to preserve its digits", value.Text, printed)
			}
		}
		if got != value.Tag {
			return nil, fmt.Errorf("%q is tagged %q and resolves as %q", value.Text, value.Tag, got)
		}
		return resolved, nil
	default:
		return nil, fmt.Errorf("carries the unsupported YAML tag %q", value.Tag)
	}
}

// managedValueTag names the tag a resolved value carries, so a declared tag can
// be held to what its own text resolves to. An unrecognized Go type answers the
// empty string, which matches no declared tag and is reported as a mismatch.
func managedValueTag(value any) string {
	switch value.(type) {
	case int, int64, uint64:
		return "int"
	case float64:
		return "float"
	case bool:
		return "bool"
	case time.Time:
		return "timestamp"
	case string:
		return "str"
	default:
		return ""
	}
}

func managedRowFromNode(item *yaml.Node) (schemamodel.ManagedRow, error) {
	if item.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("is not a mapping")
	}
	row := make(schemamodel.ManagedRow, len(item.Content)/2)
	for index := 0; index+1 < len(item.Content); index += 2 {
		name, value := item.Content[index], item.Content[index+1]
		if name.Kind != yaml.ScalarNode || name.Tag != stringTag {
			return nil, fmt.Errorf("has a column name that is not a plain string")
		}
		if _, exists := row[name.Value]; exists {
			return nil, fmt.Errorf("names column %q twice", name.Value)
		}
		if value.Kind == yaml.AliasNode {
			return nil, fmt.Errorf("column %q is a YAML alias", name.Value)
		}
		if value.Kind != yaml.ScalarNode {
			return nil, fmt.Errorf("column %q is not a scalar", name.Value)
		}
		if value.Tag == nullTag {
			row[name.Value] = schemamodel.ManagedValue{Tag: "null", Null: true}
			continue
		}
		row[name.Value] = schemamodel.ManagedValue{Tag: strings.TrimPrefix(value.Tag, "!!"), Text: value.Value}
	}
	return row, nil
}
