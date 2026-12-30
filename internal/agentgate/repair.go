package agentgate

import (
	"context"
	"io/fs"
	"os"
	"path"
	"slices"

	"ptah.run/core/goschema"
	"ptah.run/internal/agentworkspace"
)

// repairFiles keeps the parser's ordinary directory selection and hides
// only files touched by the patch. No additional copy reaches disk.
type repairFiles struct {
	fs.FS
	changed []string
}

func (files repairFiles) ReadDir(dir string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(files.FS, dir)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(entries, func(entry fs.DirEntry) bool {
		return slices.Contains(files.changed, path.Join(dir, entry.Name()))
	}), nil
}

// UnchangedGo checks whether a previously skipped gate reports the same
// error without any of the patched Go files. Failure to load this subset
// supplies no evidence about validation or rendering.
func (r *Runner) UnchangedGo(ctx context.Context, scope *agentworkspace.Scope, changed []string) (Report, error) {
	root, err := os.OpenRoot(scope.Path())
	if err != nil {
		return Report{}, err
	}
	defer root.Close()
	db, err := goschema.ParseFS(r.opts.Owners.Annotations(), repairFiles{FS: root.FS(), changed: changed}, ".")
	if err != nil {
		return Report{}, ctx.Err()
	}
	return r.checkSchema(ctx, db)
}
