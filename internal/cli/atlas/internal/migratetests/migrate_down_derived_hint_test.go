package migratetests_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A migration without a down section is reverted by --plan, so the refusal of
// the ordinary rollback names it with the flags of this surface. A report names
// migration files, which a derived rollback does not have, so there the way out
// starts with leaving --format out.
func TestCompatCommand_MigrateDown_FailurePath_NamesTheDerivedRollback(t *testing.T) {
	tests := []struct {
		name, want string
		args       []string
	}{
		{name: "forwarded", want: "pass --plan with --dev-url"},
		{name: "forwarded with a dev database", args: []string{"--dev-url", "sqlite://dev?mode=memory"},
			want: "pass --plan with --dev-url"},
		{name: "report", args: []string{"--format", "{{ json . }}"},
			want: "run without --format and pass --plan with --dev-url"},
		{name: "report with a dev database", args: []string{"--format", "{{ json . }}", "--dev-url", "sqlite://dev?mode=memory"},
			want: "run without --format and pass --plan with --dev-url"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writeAtlasLintFile(c, dir, "1_a.sql", "CREATE TABLE a (id INTEGER PRIMARY KEY);\n")
			hashMigrationDir(c, dir)
			target := "sqlite://" + filepath.Join(c.TempDir(), "app.db")
			out, err := runAtlasPrecondition(c, "migrate", "apply", "--url", target, "--dir", "file://"+dir)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

			out, err = runAtlasPrecondition(c, append([]string{"migrate", "down", "--url", target, "--dir", "file://" + dir}, test.args...)...)

			c.Assert(err, qt.ErrorMatches, `.*migration 1 has no Atlas down migration; `+
				`add a down\.sql section to its file in the txtar form; `+
				`to derive the rollback from the schema difference instead, `+test.want)
			c.Assert(out, qt.Not(qt.Contains), "not implemented")
		})
	}
}
