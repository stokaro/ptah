//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/generator"
)

func TestClickHouseCheckpointRetainsSelectedProfileSettings_HappyPath(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	account := profileUser(c, adminURL, shadow, "http_send_timeout = 180 READONLY")
	dir := writeStepDirectory(c, [][]string{{indexedTable}})
	args := []string{"migrations", "checkpoint", "--migrations-dir", dir, "--dry-run"}
	flag := []string{"--retain-clickhouse-profile-setting", "http_send_timeout"}

	refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		slices.Concat(args, []string{"--shadow-db", account})...)
	c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `http_send_timeout = "180"`)

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		slices.Concat(args, []string{"--shadow-db", account}, flag)...)
	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, `warning: the ClickHouse replay keeps settings of its user's profile: http_send_timeout = "180"`)
	c.Assert(got.Stdout, qt.Contains, "ADD INDEX `s_bf`")

	override := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		slices.Concat(args, []string{"--shadow-db", account + "?http_send_timeout=120"}, flag)...)
	c.Assert(override.ExitCode, qt.Equals, 2, historyComment(override))
	c.Assert(override.Stderr, qt.Contains, `requires "http_send_timeout" to come from the settings profile`)

	database := databaseNameOf(c, shadow)
	_, err := connectDevDialect(c, adminURL).ExecContext(c.Context(), "ALTER SETTINGS PROFILE ptah_"+database+
		" SETTINGS http_send_timeout = 180 READONLY, http_receive_timeout = 180 READONLY")
	c.Assert(err, qt.IsNil)
	unselected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		slices.Concat(args, []string{"--shadow-db", account}, flag)...)
	c.Assert(unselected.ExitCode, qt.Equals, 2, historyComment(unselected))
	c.Assert(unselected.Stderr, qt.Contains, `http_receive_timeout = "180"`)

	c.Assert(catalogReadBack(c, adminURL, []string{
		"SELECT name FROM system.tables WHERE database = '" + database + "'",
	}), qt.DeepEquals, [][]string{{}})
}

// A replay that keeps a setting refuses a statement it cannot confine without
// advising trust, which the same run would refuse. Without the flag, and on a
// user with no settings of its own, the refusal gives that advice.
func TestAKeptProfileSettingLeavesTheTrustAdviceOutE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	account := profileUser(c, adminURL, shadow, "http_send_timeout = 180 READONLY")
	args := []string{"migrations", "checkpoint", "--dry-run", "--migrations-dir", writeStepDirectory(c, [][]string{{"CREATE ROLE ptah_unconfined"}})}

	advised := runPtahIn(c, append(args, "--shadow-db", shadow)...)
	kept := runPtahIn(c, append(args, "--shadow-db", account, "--retain-clickhouse-profile-setting", "http_send_timeout")...)

	c.Assert(advised.Stderr, qt.Contains, "rejects CREATE ROLE", historyComment(advised))
	c.Assert(advised.Stderr, qt.Contains, "PTAH_TRUST_REPLAY_SQL=1", historyComment(advised))
	c.Assert(kept.Stderr, qt.Contains, "rejects CREATE ROLE", historyComment(kept))
	c.Assert(kept.Stderr, qt.Not(qt.Contains), "PTAH_TRUST_REPLAY_SQL", historyComment(kept))
}

// An embedder keeps a setting of the shadow user's profile with an option of the
// generator, and Diagnostics says which value the replay ran under.
func TestGenerateCheckpointFromShadowKeepsAProfileSettingE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	var diagnostics bytes.Buffer
	options := generator.CheckpointFromShadowOptions{
		Runtime:           must.Must(builtin.New()),
		ShadowDatabaseURL: profileUser(c, adminURL, shadow, "http_send_timeout = 180 READONLY"),
		MigrationsDir:     writeStepDirectory(c, [][]string{{indexedTable}}),
		Diagnostics:       &diagnostics,
	}

	_, _, refused := generator.GenerateCheckpointFromShadow(c.Context(), options)
	options.RetainClickHouseProfileSettings = []string{"http_send_timeout"}
	up, _, err := generator.GenerateCheckpointFromShadow(c.Context(), options)

	c.Assert(refused, qt.ErrorMatches, `(?s).*http_send_timeout = "180".*`)
	c.Assert(refused.Error(), qt.Not(qt.Contains), "--retain-clickhouse-profile-setting")
	c.Assert(err, qt.IsNil)
	c.Assert(up, qt.Contains, "ADD INDEX `s_bf`")
	c.Assert(diagnostics.String(), qt.Contains, `warning: the ClickHouse replay keeps settings of its user's profile: http_send_timeout = "180"`)
}

func TestClickHouseCheckpointWithholdsUnreadAccessCatalog_HappyPath(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	database := databaseNameOf(c, shadow)
	names := grantedDevUser(c, adminURL, database, slices.Concat(dropUser, []string{
		"GRANT SELECT ON system.data_skipping_indices TO {user}",
		"GRANT SELECT ON system.view_refreshes TO {user}",
		"GRANT SELECT ON system.resources TO {user}",
		"GRANT SELECT ON system.workloads TO {user}",
		"CREATE ROLE {role}",
		"CREATE ROW POLICY {role} ON {db}.t USING 1 TO ALL",
	}))
	admin := connectDevDialect(c, adminURL)
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.WithoutCancel(c.Context()), names.Replace("DROP ROW POLICY IF EXISTS {role} ON {db}.t"))
		c.Check(err, qt.IsNil)
	})
	dir := writeStepDirectory(c, [][]string{{indexedTable}})
	account := connectedAs(c, shadow, names.Replace("{user}"))
	args := []string{"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", account, "--dry-run"}

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)
	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, "the shadow account could not read the access catalog")
	c.Assert(got.Stdout, qt.Contains, "ptah:not-described policy")
	c.Assert(got.Stdout, qt.Contains, "ptah:not-described role")
	c.Assert(got.Stdout, qt.Contains, "reason=not-inspected")
	c.Assert(got.Stdout, qt.Contains, "ADD INDEX `s_bf`")
	c.Assert(got.Stdout, qt.Not(qt.Contains), "CREATE ROW POLICY")

	withRows := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, slices.Concat(args, []string{"--data-table", "t"})...)
	c.Assert(withRows.ExitCode, qt.Equals, 2, historyComment(withRows))
	c.Assert(withRows.Stderr, qt.Contains, "cannot carry reference rows when the shadow account cannot inspect row policies")
	c.Assert(catalogReadBack(c, adminURL, []string{
		"SELECT name FROM system.tables WHERE database = '" + database + "'",
		"SELECT short_name FROM system.row_policies WHERE database = '" + database + "'",
		names.Replace("SELECT name FROM system.roles WHERE name = '{role}'"),
	}), qt.DeepEquals, [][]string{{}, {names.Replace("{role}")}, {names.Replace("{role}")}})
}
