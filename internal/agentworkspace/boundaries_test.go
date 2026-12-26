package agentworkspace_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
)

// layout creates the files of one project and returns its root. A link is made
// at the root, with a target relative to it.
func layout(c *qt.C, files, links map[string]string) string {
	c.Helper()
	root := c.TempDir()
	writeTree(c, root, files)
	for name, target := range links {
		c.Assert(os.Symlink(filepath.FromSlash(target), filepath.Join(root, name)), qt.IsNil)
	}
	return root
}

// classes configures each directory for its class.
func classes(dirs map[agentpolicy.ArtifactClass]string) map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig {
	configured := make(map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig, len(dirs))
	for class, dir := range dirs {
		configured[class] = agentworkspace.ClassConfig{Dir: dir, Writable: true}
	}
	return configured
}

// projectFiles is a project with a schema beside its migrations.
func projectFiles() map[string]string {
	return map[string]string{
		"db/schema.sql":                    "CREATE TABLE users (id int);\n",
		"db/migrations/0001_init.up.sql":   "CREATE TABLE users (id int);\n",
		"db/migrations/ptah.sum":           "h1:x\n",
		"db/migrations/tests/users.yaml":   "tests: []\n",
		"models/user.go":                   "package models\n",
		".git/config":                      "[core]\n",
		".git/hooks/pre-commit.sample":     "#!/bin/sh\n",
		".ptah/agent-policy":               "deny artifact.write\n",
		".ptah/schema/users.sql":           "CREATE TABLE users (id int);\n",
		"legacy/atlas.sum":                 "h1:x\n",
		"legacy/20240101000000_init.sql":   "CREATE TABLE users (id int);\n",
		"models/nested/fixtures/seed.yaml": "rows: []\n",
	}
}

func TestOpen_FailurePath_OverlappingDirectories(t *testing.T) {
	tests := []struct {
		name  string
		dirs  map[agentpolicy.ArtifactClass]string
		links map[string]string
		outer agentpolicy.ArtifactClass
		inner agentpolicy.ArtifactClass
	}{
		{
			name:  "migrations inside schema",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "db", agentpolicy.ClassMigrations: "db/migrations"},
			outer: agentpolicy.ClassSchema, inner: agentpolicy.ClassMigrations,
		},
		{
			name:  "schema inside migrations",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "db/migrations/tests", agentpolicy.ClassMigrations: "db/migrations"},
			outer: agentpolicy.ClassMigrations, inner: agentpolicy.ClassSchema,
		},
		{
			name:  "one directory for both",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "db/migrations", agentpolicy.ClassMigrations: "db/migrations"},
			outer: agentpolicy.ClassMigrations, inner: agentpolicy.ClassSchema,
		},
		{
			name:  "schema at the repository root",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: ".", agentpolicy.ClassMigrations: "db/migrations"},
			outer: agentpolicy.ClassSchema, inner: agentpolicy.ClassMigrations,
		},
		{
			name:  "tests inside migrations",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassTests: "db/migrations/tests", agentpolicy.ClassMigrations: "db/migrations"},
			outer: agentpolicy.ClassMigrations, inner: agentpolicy.ClassTests,
		},
		{
			name:  "a symbolic link to the migrations",
			dirs:  map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "alias", agentpolicy.ClassMigrations: "db/migrations"},
			links: map[string]string{"alias": "db/migrations"},
			outer: agentpolicy.ClassMigrations, inner: agentpolicy.ClassSchema,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := layout(c, projectFiles(), test.links)

			workspace, err := agentworkspace.Open(agentworkspace.Config{Root: root, Classes: classes(test.dirs)})

			var overlap *agentworkspace.OverlapError
			c.Assert(err, qt.ErrorAs, &overlap)
			c.Assert(*overlap, qt.Equals, agentworkspace.OverlapError{Outer: test.outer, Inner: test.inner})
			c.Assert(workspace, qt.IsNil)
		})
	}
}

func TestOpen_HappyPath_SeparateDirectories(t *testing.T) {
	c := qt.New(t)
	root := layout(c, projectFiles(), nil)

	workspace, err := agentworkspace.Open(agentworkspace.Config{Root: root, Classes: classes(map[agentpolicy.ArtifactClass]string{
		agentpolicy.ClassSchema: "models", agentpolicy.ClassMigrations: "db/migrations", agentpolicy.ClassTests: "legacy",
	})})

	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(workspace.Close(), qt.IsNil) })
	c.Assert(workspace.Classes(), qt.HasLen, 3)
}

func TestOpen_FailurePath_ReservedDirectory(t *testing.T) {
	tests := []struct {
		name  string
		dir   string
		links map[string]string
	}{
		{name: "the git directory", dir: ".git"},
		{name: "a directory below it", dir: ".git/hooks"},
		{name: "a directory below .ptah", dir: ".ptah/schema"},
		{name: "a symbolic link into the git directory", dir: "hooks", links: map[string]string{"hooks": ".git/hooks"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := layout(c, projectFiles(), test.links)

			workspace, err := agentworkspace.Open(agentworkspace.Config{
				Root:    root,
				Classes: classes(map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: test.dir}),
			})

			c.Assert(err, qt.ErrorMatches, `.*it is inside \.(git|ptah), which no artifact class writes.*`)
			c.Assert(err, qt.ErrorIs, agentworkspace.ErrUnsafePath)
			c.Assert(workspace, qt.IsNil)
		})
	}
}

// rootScope opens a schema class at the root of a project, so every file of the
// project is in its directory.
func rootScope(c *qt.C, links map[string]string) *agentworkspace.Scope {
	c.Helper()
	root := layout(c, projectFiles(), links)
	workspace, err := agentworkspace.Open(agentworkspace.Config{
		Root:    root,
		Classes: classes(map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "."}),
	})
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(workspace.Close(), qt.IsNil) })
	scope, err := workspace.Scope(agentpolicy.ClassSchema)
	c.Assert(err, qt.IsNil)
	return scope
}

func TestCheckWritable_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "the git configuration", path: ".git/config", want: `.*writes below \.git.*`},
		{name: "a new hook", path: ".git/hooks/post-checkout", want: `.*writes below \.git.*`},
		{name: "a nested git directory", path: "db/.git/config", want: `.*writes below \.git.*`},
		{name: "the git file of a worktree", path: "db/.git", want: `.*writes below \.git.*`},
		{name: "the git directory in another case", path: ".GIT/config", want: `.*writes below \.git.*`},
		{name: "its NTFS short name", path: "git~1/config", want: `.*writes below \.git.*`},
		{name: "its NTFS stream name", path: ".git::$INDEX_ALLOCATION/config", want: `.*writes below \.git.*`},
		{name: "a code point HFS+ ignores", path: ".g\u200cit/config", want: `.*writes below \.git.*`},
		{name: "the agent policy", path: ".ptah/agent-policy", want: `.*writes below \.ptah.*`},
		{name: "the short name of .ptah", path: "PTAH~1/agent-policy", want: `.*writes below \.ptah.*`},
		{name: "a new SQL file beside ptah.sum", path: "db/migrations/notes.sql", want: `.*migration directory that holds db/migrations/ptah.sum.*`},
		{name: "a migration of another format", path: "db/migrations/0000000002_drop.up.cql", want: `.*migration directory that holds db/migrations/ptah.sum.*`},
		{name: "a migration", path: "db/migrations/0001_init.up.sql", want: `.*migration directory that holds db/migrations/ptah.sum.*`},
		{name: "a migration beside atlas.sum", path: "legacy/20240101000000_init.sql", want: `.*migration directory that holds legacy/atlas.sum.*`},
		// ptah applies the migrations of a directory's subdirectories too.
		{name: "a migration in a new subdirectory", path: "db/migrations/more/0000000002_drop.up.sql", want: `.*migration directory that holds db/migrations/ptah.sum.*`},
		{name: "a repeatable migration below ptah.sum", path: "db/migrations/tests/R__users.sql", want: `.*migration directory that holds db/migrations/ptah.sum.*`},
		{name: "through a link to the git directory", path: "gitlink/hooks/post-checkout", want: `.*goes through "gitlink", which is not a directory.*`},
		{name: "through a link to the migrations", path: "migrationlink/0002.up.sql", want: `.*goes through "migrationlink", which is not a directory.*`},
		{name: "through a file", path: "db/schema.sql/x", want: `.*goes through "db/schema.sql", which is not a directory.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := rootScope(c, map[string]string{"gitlink": ".git", "migrationlink": "db/migrations"})
			clean, err := scope.ResolvePath(test.path)
			c.Assert(err, qt.IsNil)

			err = scope.CheckWritable(clean)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err, qt.ErrorIs, agentworkspace.ErrUnsafePath)
		})
	}
}

// A class directory can itself be a subdirectory of a migration directory that
// no flag names.
func TestCheckWritable_FailurePath_BelowAMigrationDirectory(t *testing.T) {
	c := qt.New(t)
	root := layout(c, map[string]string{
		"db/migrations/ptah.sum":         "h1:x\n",
		"db/migrations/schema/users.sql": "CREATE TABLE users (id int);\n",
	}, nil)
	workspace, err := agentworkspace.Open(agentworkspace.Config{
		Root:    root,
		Classes: classes(map[agentpolicy.ArtifactClass]string{agentpolicy.ClassSchema: "db/migrations/schema"}),
	})
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(workspace.Close(), qt.IsNil) })
	scope, err := workspace.Scope(agentpolicy.ClassSchema)
	c.Assert(err, qt.IsNil)

	err = scope.CheckWritable("0000000002_drop.up.sql")

	c.Assert(err, qt.ErrorMatches, `.*migration directory that holds db/migrations/ptah.sum.*`)
	c.Assert(err, qt.ErrorIs, agentworkspace.ErrUnsafePath)
}

func TestCheckWritable_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		path string
	}{
		{name: "a schema file", path: "db/schema.sql"},
		{name: "a new file in a new directory", path: "db/views/active.sql"},
		// An Atlas directory is read at its top level only.
		{name: "a file below atlas.sum", path: "legacy/views/20240101000000_active.sql"},
		// Below ptah.sum only a file named as a migration is one, and a test
		// document is none, beside the migrations either.
		{name: "a test document below ptah.sum", path: "db/migrations/tests/users.yaml"},
		{name: "a test document beside ptah.sum", path: "db/migrations/users.test.yaml"},
		{name: "a git ignore file", path: ".gitignore"},
		{name: "a workflow", path: ".github/workflows/ci.yml"},
		{name: "a name that ends like a reserved one", path: "db/users.git"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := rootScope(c, nil)

			err := scope.CheckWritable(test.path)

			c.Assert(err, qt.IsNil)
		})
	}
}
