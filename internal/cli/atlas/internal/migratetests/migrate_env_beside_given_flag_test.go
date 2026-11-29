package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// A flag given on the command line wins over its PTAH_* variable, but the
// verb still reads the variable, and a value that does not parse is refused
// before the database is opened, as it is on a run that leaves the flag out
// (stokaro/ptah#6664).
func TestCompatCommand_MigrateApplyRefusesMalformedEnvironmentBesideAGivenFlag(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		value   string
		flag    string
		wantErr string
	}{
		{
			name:    "a flag mapped on the compatibility surface",
			env:     "PTAH_SKIP_LOCK",
			value:   "maybe",
			flag:    "--skip-lock=false",
			wantErr: `invalid boolean value "maybe" for PTAH_SKIP_LOCK`,
		},
		{
			name:    "a flag forwarded to the native command",
			env:     "PTAH_DRY_RUN",
			value:   "maybe",
			flag:    "--dry-run=false",
			wantErr: `invalid boolean value "maybe" for PTAH_DRY_RUN`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := writeCleanGateFixture(c)
			t.Setenv(test.env, test.value)

			_, err := runCleanGateApply(c, migrationsDir, dbPath, test.flag)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			_, statErr := os.Stat(dbPath)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// A native flag the adapter types on every forwarded run is not a flag of the
// compatibility verb, and its variable is not read there at all: a malformed
// value is neither refused nor applied. `migrate down` types --confirm and
// `migrate ls` types --verify-sum.
func TestCompatCommand_AdapterTypedFlagReadsNoVariable(t *testing.T) {
	tests := []struct {
		name, env string
		args      func(dirURL, dbURL string) []string
	}{
		{
			name: "migrate down and PTAH_CONFIRM",
			env:  "PTAH_CONFIRM",
			args: func(dirURL, dbURL string) []string {
				return []string{"migrate", "down", "--dir", dirURL, "--url", dbURL}
			},
		},
		{
			name: "migrate ls and PTAH_VERIFY_SUM",
			env:  "PTAH_VERIFY_SUM",
			args: func(dirURL, _ string) []string { return []string{"migrate", "ls", "--dir", dirURL} },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			migrationsDir := filepath.Join(root, "migrations")
			c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(migrationsDir, "20260101000001_notes.sql"),
				[]byte("-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE notes (id INTEGER PRIMARY KEY);\n\n-- down.sql --\nDROP TABLE notes;\n"),
				0o600), qt.IsNil)
			_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
			c.Assert(err, qt.IsNil)
			dirURL, dbURL := "file://"+migrationsDir, atlasurl.SQLiteURLFromPath(filepath.Join(root, "target.db"))
			run := func(args []string) error {
				cmd := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.Full())
				cmd.SetOut(new(bytes.Buffer))
				cmd.SetErr(new(bytes.Buffer))
				cmd.SetArgs(args)
				return cmd.Execute()
			}
			c.Assert(run([]string{"migrate", "apply", "--dir", dirURL, "--url", dbURL}), qt.IsNil)
			t.Setenv(test.env, "maybe")

			err = run(test.args(dirURL, dbURL))

			c.Assert(err, qt.IsNil)
		})
	}
}
