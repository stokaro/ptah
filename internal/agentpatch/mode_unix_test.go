//go:build !windows

package agentpatch_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentdiag"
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

// A name Windows does not allow is refused for a new file. A file that has one
// already stays in reach, because a patch that takes it away is the repair.
func TestPlanPatch_HappyPath_AFileWithAnUnportableNameCanBeTakenAway(t *testing.T) {
	c := qt.New(t)
	scope := scopeWith(c, map[string]string{"0001_a:b.sql": "SELECT 1;\n"})

	plan, err := agentpatch.PlanPatch(scope, agentpatch.Patch{
		Class: agentpolicy.ClassSchema, ExpectedDigest: digestOf(c, scope),
		Changes: []agentpatch.Change{
			{Path: "0001_a:b.sql", Operation: agentpatch.Delete},
			{Path: "0001_a_b.sql", Operation: agentpatch.Create, Content: "SELECT 1;\n"},
		},
	})

	c.Assert(err, qt.IsNil)
	_, err = agentpatch.Apply(t.Context(), plan, passing())
	c.Assert(err, qt.IsNil)
	c.Assert(readBack(c, scope, "0001_a_b.sql"), qt.Equals, "SELECT 1;\n")
}

// A link that leads nowhere makes a directory nobody can hash. The patch beside
// it can still be read, and the apply says who has to act.
func TestPlanPatch_ADirectoryWithADanglingLink(t *testing.T) {
	c := qt.New(t)
	scope := migrationScope(c)
	c.Assert(os.Symlink("nowhere.sql", filepath.Join(scope.Path(), "1700000300_d.up.sql")), qt.IsNil)

	plan, err := planOne(c, scope, agentpatch.Change{Path: "1700000100_b.up.sql", Operation: agentpatch.Create, Content: "SELECT 1;\n"})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Preview().Files[0].Diff, qt.Contains, "+SELECT 1;")
	err = plan.Applicable()
	c.Assert(err, qt.ErrorMatches, `Ptah cannot read the migration directory, with this patch or without it: .*1700000300_d\.up\.sql.*`)
	c.Assert(agentdiag.Of(err).Code, qt.Equals, agentdiag.CodeVerificationUnavailable)
}
