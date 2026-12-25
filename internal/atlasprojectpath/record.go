package atlasprojectpath

import (
	"context"
	"path/filepath"
	"sync"
)

// LoadRecord receives from a project-config load which local migration
// directories an atlas.hcl declared, so that a caller can resolve them against
// the directory that holds the file rather than the working directory. Attach
// one to the load's context with [WithLoadRecord].
type LoadRecord struct {
	mu   sync.Mutex
	dirs map[string]string
}

type loadRecordKey struct{}

// WithLoadRecord returns a context under which a project load fills in the
// returned record. A nil context starts from [context.Background].
func WithLoadRecord(ctx context.Context) (context.Context, *LoadRecord) {
	if ctx == nil {
		ctx = context.Background()
	}
	record := &LoadRecord{}
	return context.WithValue(ctx, loadRecordKey{}, record), record
}

// RecordMigrationDir records on ctx that an atlas.hcl in baseDir declared the
// local migration.dir value. It does nothing when ctx holds no record.
func RecordMigrationDir(ctx context.Context, value, baseDir string) {
	if ctx == nil {
		return
	}
	record, ok := ctx.Value(loadRecordKey{}).(*LoadRecord)
	if !ok {
		return
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if record.dirs == nil {
		record.dirs = make(map[string]string)
	}
	record.dirs[value] = baseDir
}

// MigrationDir resolves value, a migration.dir of the recorded load, against
// the directory of the atlas.hcl that declared it, and refuses one outside that
// directory. A value no atlas.hcl declared, such as one a ptah.yaml wrote, is
// returned as it is. A nil record declares nothing.
func (r *LoadRecord) MigrationDir(value string) (string, error) {
	if r == nil {
		return value, nil
	}
	r.mu.Lock()
	baseDir, declared := r.dirs[value]
	r.mu.Unlock()
	if !declared {
		return value, nil
	}
	return DeclaredDir(value, baseDir)
}

// DeclaredDir returns the directory a migration.dir declared by an atlas.hcl in
// baseDir names, refusing what [LocalDir] refuses. The result is spelled
// against baseDir, so it stays relative to the working directory when baseDir
// is, and reports print it that way.
func DeclaredDir(rawURL, baseDir string) (string, error) {
	if _, err := LocalDir(rawURL, baseDir); err != nil {
		return "", err
	}
	path, _, err := localPath(rawURL, "migration directories")
	if err != nil {
		return "", err
	}
	if filepath.IsAbs(path) {
		return path, nil
	}
	return filepath.Join(baseDir, path), nil
}
