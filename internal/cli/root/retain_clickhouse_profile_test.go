package root_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/envbool/envbooltest"
	"ptah.run/internal/replaytrust"
)

// pushReference is the argument `migrations push` requires.
const pushReference = "oci://127.0.0.1:1/app/migrations:v1"

// replayingCommands returns the path below the root of every native command
// that takes --trust-replay-sql, which are the commands that run SQL on a dev
// or shadow database, with the argument the command requires.
func replayingCommands(c *qt.C) [][]string {
	c.Helper()
	var paths [][]string
	var walk func(command *cobra.Command)
	walk = func(command *cobra.Command) {
		if command.Flags().Lookup(replaytrust.FlagName) != nil {
			path := strings.Fields(command.CommandPath())[1:]
			if strings.Contains(command.Use, "<oci-reference") {
				path = append(path, pushReference)
			}
			paths = append(paths, path)
		}
		for _, child := range command.Commands() {
			walk(child)
		}
	}
	walk(root.NewRootCommand())
	c.Assert(len(paths) >= 11, qt.IsTrue, qt.Commentf("%v", paths))
	return paths
}

// TestEveryReplayingCommandRetainsAClickHouseProfileSetting holds the flag to
// the whole family. A managed ClickHouse gives its user a settings profile the
// replay guard refuses and the user cannot change, so a command that replays
// and lacks the flag cannot run there. The flag reads no variable, because the
// names are a statement about one server.
func TestEveryReplayingCommandRetainsAClickHouseProfileSetting(t *testing.T) {
	for _, command := range replayingCommands(qt.New(t)) {
		t.Run(strings.Join(command, " "), func(t *testing.T) {
			c := qt.New(t)

			help, _, err := executeRootCommand(append(command, "--help")...)

			c.Assert(err, qt.IsNil)
			c.Assert(help, qt.Matches, `(?s).*--retain-clickhouse-profile-setting .*`)
			c.Assert(help, qt.Not(qt.Contains), "PTAH_RETAIN_CLICKHOUSE_PROFILE_SETTING")
		})
	}
}

// A blank name, a flag with no name, and names beside trust
// are refused by every command of the family before it does any work: none of
// these invocations names a database or a directory that exists.
func TestEveryReplayingCommandRefusesARetainedSetting_FailurePath(t *testing.T) {
	refusals := []struct {
		name  string
		flags []string
		want  string
	}{
		{"a blank name", []string{"--retain-clickhouse-profile-setting", "http_send_timeout,"},
			"--retain-clickhouse-profile-setting takes the name of a ClickHouse setting"},
		{"auto beside trust", []string{"--retain-clickhouse-profile-setting", "auto", "--trust-replay-sql"},
			"--retain-clickhouse-profile-setting and --trust-replay-sql exclude each other"},
		{"no name", []string{"--retain-clickhouse-profile-setting="},
			"--retain-clickhouse-profile-setting takes the name of a ClickHouse setting"},
		{"beside trust", []string{"--retain-clickhouse-profile-setting", "http_send_timeout", "--trust-replay-sql"},
			"--retain-clickhouse-profile-setting and --trust-replay-sql exclude each other"},
	}
	for _, command := range replayingCommands(qt.New(t)) {
		for _, refusal := range refusals {
			t.Run(strings.Join(command, " ")+"/"+refusal.name, func(t *testing.T) {
				c := qt.New(t)
				envbooltest.Unset(replaytrust.EnvVar)(t)
				t.Chdir(t.TempDir())

				stdout, stderr, err := executeRootCommand(slices.Concat(command, refusal.flags)...)

				c.Assert(err, qt.IsNotNil)
				c.Assert(stdout+stderr+err.Error(), qt.Contains, refusal.want)
			})
		}
	}
}

// A run that names no dev or shadow database replays nothing, so it refuses
// the flag it would ignore and says which one names the database.
func TestReplayingCommandRefusesARetainedSettingWithoutADatabase_FailurePath(t *testing.T) {
	const target = "sqlite://target.db"
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"migrations baseline", []string{"migrations", "baseline", "--db-url", target}, "with --shadow-db"},
		{"migrations up", []string{"migrations", "up", "--db-url", target}, "by --check-drift: no other step of the run replays SQL"},
		{"migrations down", []string{"migrations", "down", "--db-url", target, "--target", "0", "--confirm"}, "with --shadow-db"},
		{"migrations lint", []string{"migrations", "lint", "--migrations-dir", "."}, "with --dev-url"},
		{"migrations validate", []string{"migrations", "validate"}, "with --dev-url"},
		{"migrations generate", []string{"migrations", "generate", "--db-url", target}, "with --shadow-db or --dev-url"},
		{"migrations push", []string{"migrations", "push", pushReference}, "by --store-schemas"},
		{"schema apply", []string{"schema", "apply", "--db-url", target, "--schema-file", "schema.sql"}, "with --dev-url"},
		{"schema diff", []string{"schema", "diff", "--from", target, "--to", "file://schema.sql"}, "with --dev-url"},
		{"schema inspect", []string{"schema", "inspect", "--db-url", target}, "with --dev-url"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(replaytrust.EnvVar)(t)
			t.Chdir(t.TempDir())

			stdout, stderr, err := executeRootCommand(append(test.args, "--retain-clickhouse-profile-setting", "http_send_timeout")...)

			c.Assert(err, qt.IsNotNil)
			c.Assert(stdout+stderr+err.Error(), qt.Contains, "--retain-clickhouse-profile-setting is used only "+test.want)
		})
	}
}
