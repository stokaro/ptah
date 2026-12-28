package mcp_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A session whose artifact directories overlap does not start, and names both
// flags: a grant to write one class would write the other's files
// (stokaro/ptah#7659).
func TestWorkspaceFlags_FailurePath_OverlappingDirectories(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "migrations inside schema",
			args: []string{"--schema-dir", "db", "--migrations-dir", "db/migrations"},
			want: `--schema-dir "db" and --migrations-dir "db/migrations" overlap: .*`,
		},
		{
			name: "one directory for both",
			args: []string{"--schema-dir", "db/migrations", "--migrations-dir", "db/migrations"},
			want: `--migrations-dir "db/migrations" and --schema-dir "db/migrations" overlap: .*`,
		},
		{
			name: "schema at the repository root",
			args: []string{"--schema-dir", ".", "--tests-dir", "db/migrations"},
			want: `--schema-dir "." and --tests-dir "db/migrations" overlap: .*`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			c.Assert(os.MkdirAll(filepath.Join(root, "db", "migrations"), 0o755), qt.IsNil)
			c.Chdir(root)

			_, err := runMCP(c, append([]string{
				"--workspace", root, "--dialect", "postgres", "--allow-write", "schema", "--auto-approve",
			}, tc.args...)...)

			c.Assert(err, qt.ErrorMatches, tc.want)
		})
	}
}

func TestDatabaseInspectionClass_FailurePath(t *testing.T) {
	tests := []struct {
		name, class, verdict, want string
	}{
		{name: "production", class: "production", verdict: "allow", want: "production"},
		{name: "production with a prompt", class: "production", verdict: "ask", want: "production"},
		{name: "unclassified", class: "unclassified", verdict: "allow", want: "unclassified"},
		{name: "no class", verdict: "ask", want: "unclassified"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := runMCP(c, "--database-url", "sqlite://test.db", "--database-class", tt.class,
				"--allow-database-inspect", tt.verdict)
			c.Assert(err, qt.ErrorMatches, ".*--allow-database-inspect.*"+tt.want+".*")
		})
	}
}
