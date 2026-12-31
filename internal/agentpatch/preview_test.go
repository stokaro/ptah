package agentpatch_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agentpatch"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/migrateops"
	"ptah.run/migration/migrationfile"
)

// planOne plans one change against the scope as it is.
func planOne(c *qt.C, scope *agentworkspace.Scope, change agentpatch.Change) (*agentpatch.Plan, error) {
	c.Helper()
	return agentpatch.PlanPatch(scope, agentpatch.Patch{
		Class: scope.Class(), ExpectedDigest: digestOf(c, scope), Changes: []agentpatch.Change{change},
	})
}

// The expected text is what `diff -u` prints for the same two files, with the
// file name in place of its two header lines.
func TestPreview_DiffsTheEdgesOfAFile(t *testing.T) {
	const table = "CREATE TABLE a (id INT PRIMARY KEY);"
	tests := []struct {
		name   string
		before map[string]string
		change agentpatch.Change
		want   string
	}{
		{
			name:   "the final newline goes",
			before: map[string]string{"a.sql": table + "\n"},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Update, Content: table},
			want:   "--- a.sql\n+++ a.sql\n@@ -1 +1 @@\n-" + table + "\n+" + table + "\n\\ No newline at end of file\n",
		},
		{
			name:   "the final newline comes",
			before: map[string]string{"a.sql": "-- a\n" + table},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Update, Content: "-- a\n" + table + "\n"},
			want: "--- a.sql\n+++ a.sql\n@@ -1,2 +1,2 @@\n -- a\n-" + table +
				"\n\\ No newline at end of file\n+" + table + "\n",
		},
		{
			name:   "neither side has one",
			before: map[string]string{"a.sql": "-- a\n" + table},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Update, Content: "-- b\n" + table},
			want:   "--- a.sql\n+++ a.sql\n@@ -1,2 +1,2 @@\n--- a\n+-- b\n " + table + "\n\\ No newline at end of file\n",
		},
		{
			name:   "an empty file is created",
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Create},
			want:   "--- /dev/null\n+++ a.sql\n",
		},
		{
			name:   "an empty file is deleted",
			before: map[string]string{"a.sql": ""},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Delete},
			want:   "--- a.sql\n+++ /dev/null\n",
		},
		{
			name:   "a file of one line is created",
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Create, Content: table + "\n"},
			want:   "--- /dev/null\n+++ a.sql\n@@ -0,0 +1 @@\n+" + table + "\n",
		},
		{
			name:   "a file of two lines is deleted",
			before: map[string]string{"a.sql": "-- a\n" + table + "\n"},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Delete},
			want:   "--- a.sql\n+++ /dev/null\n@@ -1,2 +0,0 @@\n--- a\n-" + table + "\n",
		},
		{
			name:   "an empty file is filled",
			before: map[string]string{"a.sql": ""},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Update, Content: "-- a\n" + table + "\n"},
			want:   "--- a.sql\n+++ a.sql\n@@ -0,0 +1,2 @@\n+-- a\n+" + table + "\n",
		},
		{
			name:   "nothing changes",
			before: map[string]string{"a.sql": table + "\n"},
			change: agentpatch.Change{Path: "a.sql", Operation: agentpatch.Update, Content: table + "\n"},
			want:   "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := planOne(c, scopeWith(c, test.before), test.change)

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Preview().Files[0].Diff, qt.Equals, test.want)
		})
	}
}

// writeMigration puts a file in the migration directory behind the plan's back.
func writeMigration(c *qt.C, scope *agentworkspace.Scope, name string) {
	c.Helper()
	path := filepath.Join(scope.Path(), filepath.FromSlash(name))
	c.Assert(os.MkdirAll(filepath.Dir(path), 0o755), qt.IsNil)
	c.Assert(os.WriteFile(path, []byte("SELECT 1;\n"), 0o600), qt.IsNil)
}

// A name the directory cannot hold is the caller's mistake, and calling again
// answers the same. It is refused while the patch is planned, with the message
// every reader of the directory would give.
func TestPlanPatch_FailurePath_AMigrationNameTheDirectoryCannotHold(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "a version the directory has", path: "1700000000_b.up.sql", want: `invalid patch: duplicate up migration for version 1700000000: .*`},
		{name: "a name no format reads", path: "hello.sql", want: `(?s)invalid patch: migration file the Ptah format does not read: hello\.sql\. .*`},
		{name: "a version in a subdirectory", path: "sub/1700000000_b.up.sql", want: `invalid patch: duplicate up migration for version 1700000000: .*`},
		{name: "a new directory", path: "new/1700000300_b.up.sql",
			want: `invalid patch: "new/1700000300_b.up.sql" is in the directory "new", which does not exist, and a patch does not create directories`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := migrationScope(c)
			c.Assert(os.Mkdir(filepath.Join(scope.Path(), "sub"), 0o755), qt.IsNil)

			plan, err := planOne(c, scope, agentpatch.Change{Path: test.path, Operation: agentpatch.Create, Content: "SELECT 1;\n"})

			c.Assert(plan, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.want)
			diagnostic := agentdiag.Of(err)
			c.Assert(diagnostic.Code, qt.Equals, agentdiag.CodeInvalidPatch)
			c.Assert(diagnostic.Actor, qt.Equals, agentdiag.ActorCaller)
			c.Assert(diagnostic.Retryable, qt.IsFalse)
		})
	}
}

func TestPlanPatch_FailurePath_ASchemaFileInANewDirectory(t *testing.T) {
	c := qt.New(t)
	scope := scopeWith(c, nil)

	_, err := planOne(c, scope, agentpatch.Change{Path: "billing/b.go", Operation: agentpatch.Create, Content: "package billing\n"})

	c.Assert(err, qt.ErrorIs, agentpatch.ErrInvalidPatch)
	c.Assert(err, qt.ErrorMatches, `.*"billing/b.go" is in the directory "billing", which does not exist, .*`)
}

// The integrity files an Atlas-format directory can have: none, or its own.
var (
	unhashed []migrationfile.DirFormat
	hashed   = []migrationfile.DirFormat{migrationfile.DirFormatAtlas}
)

// atlasScope is a migration directory in the Atlas format with the integrity
// files sums names.
func atlasScope(c *qt.C, sums []migrationfile.DirFormat, extra ...string) *agentworkspace.Scope {
	c.Helper()
	scope := migrationScope(c)
	for _, name := range []string{"ptah.sum", "1700000000_init.up.sql", "1700000000_init.down.sql"} {
		c.Assert(os.Remove(filepath.Join(scope.Path(), name)), qt.IsNil)
	}
	for _, name := range append([]string{"1_a.sql", "2_b.sql"}, extra...) {
		writeMigration(c, scope, name)
	}
	for _, format := range sums {
		_, err := migrateops.Rehash(scope.Path(), format)
		c.Assert(err, qt.IsNil)
	}
	return scope
}

// A directory in the Atlas format has rules of its own for a name and for the
// version it carries. The refusal is the one a run of the directory gives.
func TestPlanPatch_FailurePath_ANameAnAtlasDirectoryCannotHold(t *testing.T) {
	tests := []struct {
		name string
		path string
		sums []migrationfile.DirFormat
		want string
	}{
		{name: "a version the directory has", path: "2_c.sql", want: `invalid patch: duplicate Atlas up migration for version 2: 2_b.sql and 2_c.sql`},
		{name: "a version a hashed directory has", path: "2_c.sql", sums: hashed, want: `invalid patch: duplicate Atlas up migration for version 2: 2_b.sql and 2_c.sql`},
		{name: "a version spelled another way", path: "02_c.sql", sums: hashed, want: `invalid patch: Atlas migration files .* spell version 2 two ways, .*`},
		{name: "a name in the Ptah format", path: "0000000005_x.up.sql", want: `invalid patch: migration files the Ptah format does not read: 1_a.sql, 2_b.sql\. .*`},
		{name: "a name in the Ptah format in a hashed directory", path: "0000000005_x.up.sql", sums: hashed,
			want: `invalid patch: migration files the selected format does not read: 1_a.sql, 2_b.sql\. .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := planOne(c, atlasScope(c, test.sums), agentpatch.Change{Path: test.path, Operation: agentpatch.Create, Content: "SELECT 1;\n"})

			c.Assert(plan, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err, qt.ErrorIs, agentpatch.ErrInvalidPatch)
		})
	}
}

// The controls for an Atlas directory: a free version, a version the same patch
// frees, and a duplicate that was there before, which the gates leave alone.
func TestPlanPatch_HappyPath_ANameAnAtlasDirectoryHolds(t *testing.T) {
	create := func(path string) agentpatch.Change {
		return agentpatch.Change{Path: path, Operation: agentpatch.Create, Content: "CREATE TABLE t (id BIGINT PRIMARY KEY);\n"}
	}
	tests := []struct {
		name    string
		extra   []string
		changes []agentpatch.Change
	}{
		{name: "a free version", changes: []agentpatch.Change{create("3_c.sql")}},
		{name: "a version the patch frees", changes: []agentpatch.Change{create("2_c.sql"), {Path: "2_b.sql", Operation: agentpatch.Delete}}},
		{name: "beside an old duplicate", extra: []string{"2_z.sql"}, changes: []agentpatch.Change{create("3_c.sql")}},
	}
	for _, test := range tests {
		for _, sums := range [][]migrationfile.DirFormat{unhashed, hashed} {
			t.Run(fmt.Sprintf("%s, %d integrity files", test.name, len(sums)), func(t *testing.T) {
				c := qt.New(t)
				scope := atlasScope(c, sums, test.extra...)
				plan, err := agentpatch.PlanPatch(scope, agentpatch.Patch{
					Class: agentpolicy.ClassMigrations, ExpectedDigest: digestOf(c, scope), Changes: test.changes,
				})
				c.Assert(err, qt.IsNil)

				result, err := agentpatch.Apply(t.Context(), plan, realGates(c))

				c.Assert(err, qt.IsNil)
				c.Assert(result.RolledBack, qt.IsFalse)
			})
		}
	}
}

// The check reads the directory as the patch leaves it: a version one change
// frees is free for another.
func TestPlanPatch_HappyPath_AVersionThePatchFrees(t *testing.T) {
	c := qt.New(t)
	scope := migrationScope(c)

	plan, err := agentpatch.PlanPatch(scope, agentpatch.Patch{
		Class: agentpolicy.ClassMigrations, ExpectedDigest: digestOf(c, scope),
		Changes: []agentpatch.Change{
			{Path: "1700000000_init.up.sql", Operation: agentpatch.Delete},
			{Path: "1700000000_users.up.sql", Operation: agentpatch.Create, Content: "CREATE TABLE users (id BIGINT PRIMARY KEY);\n"},
			{Path: "notes.md", Operation: agentpatch.Create, Content: "a file no reader takes for a migration\n"},
		},
	})

	c.Assert(err, qt.IsNil)
	result, err := agentpatch.Apply(t.Context(), plan, passing())
	c.Assert(err, qt.IsNil)
	c.Assert(result.IntegrityRefreshed, qt.IsTrue)
}

// A directory that nothing reads is not the fault of a patch beside the bad
// file. The patch can be reviewed, an apply is refused before it writes, and a
// patch that takes the bad file away goes through.
func TestPlanPatch_ADirectoryThatWasUnreadableBefore(t *testing.T) {
	c := qt.New(t)
	scope := migrationScope(c)
	writeMigration(c, scope, "hello.sql")
	before := digestOf(c, scope)

	plan, err := planOne(c, scope, agentpatch.Change{Path: "1700000100_b.up.sql", Operation: agentpatch.Create, Content: "SELECT 1;\n"})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.Preview().Files[0].Diff, qt.Contains, "+SELECT 1;")
	verifier := passing()

	result, err := agentpatch.Apply(t.Context(), plan, verifier)

	c.Assert(result, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `(?s)Ptah cannot read the migration directory, with this patch or without it: migration file the Ptah format does not read: hello\.sql\. .*`)
	c.Assert(agentdiag.Of(err).Code, qt.Equals, agentdiag.CodeVerificationUnavailable)
	c.Assert(agentdiag.Of(err).Actor, qt.Equals, agentdiag.ActorOperator)
	c.Assert(verifier.calls, qt.Equals, 0)
	c.Assert(digestOf(c, scope), qt.Equals, before)

	_, err = planOne(c, scope, agentpatch.Change{Path: "other.sql", Operation: agentpatch.Create, Content: "SELECT 1;\n"})
	c.Assert(err, qt.ErrorIs, agentpatch.ErrInvalidPatch, qt.Commentf("a problem the patch adds is the patch's"))

	repair, err := planOne(c, scope, agentpatch.Change{Path: "hello.sql", Operation: agentpatch.Delete})
	c.Assert(err, qt.IsNil)
	_, err = agentpatch.Apply(t.Context(), repair, passing())
	c.Assert(err, qt.IsNil)
}
