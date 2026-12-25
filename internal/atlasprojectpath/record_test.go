package atlasprojectpath_test

import (
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasprojectpath"
	"ptah.run/internal/pathguard"
)

func TestDeclaredDir_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		baseDir string
		want    string
	}{
		{name: "file URL against the base", value: "file://migrations", baseDir: "deploy", want: "deploy/migrations"},
		{name: "plain path against the base", value: "./migrations", baseDir: "deploy", want: "deploy/migrations"},
		{name: "current directory base", value: "migrations", baseDir: ".", want: "migrations"},
		{name: "escaped URL", value: "file://my%20migrations", baseDir: "deploy", want: "deploy/my migrations"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			dir, err := atlasprojectpath.DeclaredDir(test.value, test.baseDir)

			c.Assert(err, qt.IsNil)
			c.Assert(dir, qt.Equals, filepath.FromSlash(test.want))
		})
	}
}

func TestDeclaredDir_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr string
	}{
		{name: "parent directory", value: "file://../migrations", wantErr: `".*" is outside allowed root ".*"`},
		{name: "query", value: "file://migrations?format=goose", wantErr: "migration directory URL query parameters are not supported yet"},
		{name: "another scheme", value: "https://host/dir", wantErr: "only local file:// migration directories are supported"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			dir, err := atlasprojectpath.DeclaredDir(test.value, "deploy")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(dir, qt.Equals, "")
		})
	}
}

func TestDeclaredDir_AbsolutePathInsideTheBase(t *testing.T) {
	c := qt.New(t)
	baseDir := t.TempDir()
	inside := filepath.Join(baseDir, "migrations")

	dir, err := atlasprojectpath.DeclaredDir("file://"+filepath.ToSlash(inside), baseDir)

	c.Assert(err, qt.IsNil)
	c.Assert(dir, qt.Equals, inside)
}

func TestLoadRecord_HappyPath(t *testing.T) {
	c := qt.New(t)
	ctx, record := atlasprojectpath.WithLoadRecord(context.Background())
	atlasprojectpath.RecordMigrationDir(ctx, "migrations", "deploy")

	declared, err := record.MigrationDir("migrations")
	c.Assert(err, qt.IsNil)
	written, err := record.MigrationDir("other")
	c.Assert(err, qt.IsNil)

	c.Assert(declared, qt.Equals, filepath.FromSlash("deploy/migrations"))
	c.Assert(written, qt.Equals, "other")
}

// TestLoadRecord_NothingRecorded covers a load nobody asked to record, and a
// caller that loaded no project.
func TestLoadRecord_NothingRecorded(t *testing.T) {
	c := qt.New(t)
	atlasprojectpath.RecordMigrationDir(context.Background(), "migrations", "deploy")
	var record *atlasprojectpath.LoadRecord

	dir, err := record.MigrationDir("migrations")

	c.Assert(err, qt.IsNil)
	c.Assert(dir, qt.Equals, "migrations")
}

func TestLoadRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	ctx, record := atlasprojectpath.WithLoadRecord(context.Background())
	atlasprojectpath.RecordMigrationDir(ctx, "../outside", "deploy")

	dir, err := record.MigrationDir("../outside")

	c.Assert(err, qt.ErrorIs, pathguard.ErrOutsideRoot)
	c.Assert(dir, qt.Equals, "")
}
