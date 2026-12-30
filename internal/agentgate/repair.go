package agentgate

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"ptah.run/core/goschema"
	"ptah.run/internal/agentworkspace"
)

// repairFiles keeps the parser's normal directory selection and restores
// every updated Go file from the baseline in memory.
type repairFiles struct {
	fs.FS
	original map[string][]byte
}

type repairSource struct {
	fs.File
	reader *bytes.Reader
}

func (f repairSource) Read(p []byte) (int, error) { return f.reader.Read(p) }

func (files repairFiles) Open(name string) (fs.File, error) {
	file, err := files.FS.Open(name)
	if err != nil {
		return nil, err
	}
	if source, ok := files.original[name]; ok {
		return repairSource{file, bytes.NewReader(source)}, nil
	}
	return file, nil
}

// RepairedGo runs skipped gates on the original declarations with just
// the rejected attribute removed. Omitting a file could create the very
// missing-table error a patch introduced by renaming a table.
func (r *Runner) RepairedGo(ctx context.Context, scope *agentworkspace.Scope, original map[string][]byte, baseline Report) (Report, error) {
	for _, d := range baseline.Errors() {
		if d.Gate != GateSchemaLoad || d.Rule == "" {
			continue
		}
		if source, ok := original[d.Path]; ok {
			original[d.Path] = withoutUnknownAttribute(source, d)
		}
	}
	root, err := os.OpenRoot(scope.Path())
	if err != nil {
		return Report{}, err
	}
	defer root.Close()
	db, err := goschema.ParseFS(r.opts.Owners.Annotations(), repairFiles{FS: root.FS(), original: original}, ".")
	if err != nil {
		return Report{}, ctx.Err()
	}
	return r.checkSchema(ctx, db)
}

// Keep the evidence conservative. If the rejected key cannot be located
// unambiguously, the baseline still fails to load and proves nothing.
func withoutUnknownAttribute(source []byte, d Diagnostic) []byte {
	lines := strings.Split(string(source), "\n")
	if d.Line < 1 || d.Line > len(lines) {
		return source
	}
	line := lines[d.Line-1]
	key := d.Rule + "="
	before, value, found := strings.Cut(line, key)
	if !found || strings.Contains(value, key) || !strings.HasSuffix(before, " ") && !strings.HasSuffix(before, "\t") {
		return source
	}
	quoted, err := strconv.QuotedPrefix(value)
	if err != nil {
		return source
	}
	lines[d.Line-1] = before + value[len(quoted):]
	return []byte(strings.Join(lines, "\n"))
}
