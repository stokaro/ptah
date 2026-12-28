//go:build !windows

package agentpatch_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentpatch"
	"ptah.run/internal/agentpolicy"
)

func TestRejectedMigrationRestoresPermissions(t *testing.T) {
	c := qt.New(t)
	scope := migrationScope(c)
	const name = "1700000000_init.up.sql"
	files := []string{name, checksumFileName(c, scope)}
	for _, file := range files {
		c.Assert(os.Chmod(filepath.Join(scope.Path(), file), 0o644), qt.IsNil)
	}
	plan, err := agentpatch.PlanPatch(scope, agentpatch.Patch{
		Class: agentpolicy.ClassMigrations, ExpectedDigest: digestOf(c, scope),
		Changes: []agentpatch.Change{{Path: name, Operation: agentpatch.Update, Content: "CREATE TABL t(id INT);"}},
	})
	c.Assert(err, qt.IsNil)
	result, err := agentpatch.Apply(t.Context(), plan, realGates(c))
	c.Assert(err, qt.ErrorIs, agentpatch.ErrGateFailed)
	c.Assert(result.RolledBack, qt.IsTrue)
	for _, file := range files {
		info, err := scope.Stat(file)
		c.Assert(err, qt.IsNil)
		c.Check(info.Mode().Perm(), qt.Equals, fs.FileMode(0o644), qt.Commentf("%s", file))
	}
}
