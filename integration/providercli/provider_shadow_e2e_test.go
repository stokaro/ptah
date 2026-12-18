//go:build integration

package providercli_test

import (
	"fmt"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/providerhost"
	"ptah.run/internal/readscope"
)

// The shadow replays run on a database the provider provisions or names: the
// provider's inspection reports its revision storage as reserved and its
// cleanup removes it, so a replay reads back the schema the migrations built
// and nothing of the migrator's own. The expected state comes from the
// command's output and from reading the database files back.

// A checkpoint replays the directory on the provider's shadow database and
// declares the schema the migrations built, without the revision table the
// replay wrote. A realm the provider creates in the operator's database holds
// the replay, and the operator's database keeps what it held.
func TestProviderCheckpointsAReplayOnItsShadowDatabase(t *testing.T) {
	for _, row := range []struct {
		name  string
		realm bool
	}{
		{"a provisioned database", false},
		{"a realm of the operator's database", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDevCLI(c)
			operator := filepath.Join(f.dir, "operator.db")
			createTable(c, operator, "kept")
			shadow := map[bool]string{false: "docker://fixture/1", true: fixtureAddress("localhost", operator)}[row.realm]

			out, diagnostics, code := executeProviderCLI(c.Context(), []string{
				"migrations", "checkpoint", "--provider-config", f.manifestPath, "--shadow-db", shadow,
				"--migrations-dir", hashedMigrations(c), "--dry-run",
			})

			f.assertStopped(c)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
			c.Assert(out, qt.Contains, "\nCREATE TABLE \"records\" (\"id\" INTEGER);\n")
			c.Assert(out, qt.Contains, "\nDROP TABLE \"records\";\n")
			c.Assert(out, qt.Not(qt.Contains), "schema_migrations")
			c.Assert(tables(c, operator), qt.DeepEquals, []string{"kept"})
		})
	}
}

// A rollback is verified, and planned from the schema difference, on the
// provider's shadow database before the target is touched. The two databases
// are told apart by what their sessions select, since the host reads no
// provider address.
func TestProviderVerifiesARollbackOnItsShadowDatabase(t *testing.T) {
	for _, row := range []struct {
		name string
		args []string
		want string
	}{
		{"down migrations", nil, "Rollback plan verified on shadow database"},
		{"a planned rollback", []string{"--plan"}, `DROP TABLE "records"`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDevCLI(c)
			dir := hashedMigrations(c)
			runProviderMigration(c, f.providerCLI, "up", "--migrations-dir", dir)

			out, diagnostics, code := executeProviderCLI(c.Context(), migrationArguments(f.providerCLI, "down",
				append([]string{"--migrations-dir", dir, "--target", "0", "--shadow-db", "docker://fixture/1", "--dry-run"}, row.args...)...))

			f.assertStopped(c)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s\n%s", out, diagnostics))
			c.Assert(out, qt.Contains, row.want)
			c.Assert(tables(c, f.databasePath), qt.Contains, "records")
		})
	}
}

// A shadow database that is the target is refused before anything runs on
// it, whichever rollback the command verifies.
func TestProviderVerifiesARollbackOnItsShadowDatabase_FailurePath(t *testing.T) {
	for _, row := range []struct {
		name string
		args []string
		want string
	}{
		{"down migrations", nil, "rollback verification failed: shadow database must be distinct from target database"},
		{"a planned rollback", []string{"--plan"}, "dynamic rollback planning failed: dev database must be distinct from target database"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDevCLI(c)
			dir := hashedMigrations(c)
			runProviderMigration(c, f.providerCLI, "up", "--migrations-dir", dir)

			out, diagnostics, code := executeProviderCLI(c.Context(), migrationArguments(f.providerCLI, "down",
				append([]string{"--migrations-dir", dir, "--target", "0", "--shadow-db", f.address, "--dry-run"}, row.args...)...))

			f.assertStopped(c)
			c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("%s", out))
			c.Assert(diagnostics, qt.Contains, row.want)
			c.Assert(tables(c, f.databasePath), qt.Contains, "records")
		})
	}
}

// reservingStorageSpec is the dev database fixture, provisioning into dir,
// whose provider reserves its revision storage on the engine's observed model
// as well as on tables. A read records at the storage's name that no value of
// the model can be there, as the YDB provider records its history tables and
// its lock node on each of its native kinds.
func reservingStorageSpec(c *qt.C, dir string) providerhost.Spec {
	c.Helper()
	spec := devdbSpec(c, dir)
	spec.Environment = append(spec.Environment, "FIXTURE_HISTORY_RESERVATION=models")
	return spec
}

// A checkpoint replays the directory on the shadow database of a provider that
// reserves its revision storage on a native kind, and declares the schema the
// migrations built. The replay writes that storage, and the read records at
// its name that no object of the kind can be there. The record describes the
// provider's storage, not a part of the database the read could not
// establish, so the snapshot takes it. A snapshot that refused the record
// would refuse every checkpoint of such an engine.
func TestProviderCheckpointsAReplayWhoseStorageReservesANativeKind_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	f := devCLI{providerCLI: newProviderCLI(c, reservingStorageSpec(c, dir)), dir: dir}

	out, diagnostics, code := executeProviderCLI(c.Context(), []string{
		"migrations", "checkpoint", "--provider-config", f.manifestPath, "--shadow-db", "docker://fixture/1",
		"--migrations-dir", hashedMigrations(c), "--dry-run",
	})

	f.assertStopped(c)
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(out, qt.Contains, "\nCREATE TABLE \"records\" (\"id\" INTEGER);\n")
	c.Assert(out, qt.Contains, "\nDROP TABLE \"records\";\n")
	c.Assert(out, qt.Not(qt.Contains), "schema_migrations")
}

// A snapshot read of a database that holds the revision storage carries the
// record the checkpoint above takes: the provider reserves the storage's name
// on the model's kind, and the read records there that no value of the model
// can be. The read passes as a snapshot.
func TestProviderSnapshotReadOfStorageReservedOnANativeKind_HappyPath(t *testing.T) {
	c := qt.New(t)
	spec := reservingStorageSpec(c, c.TempDir())
	f := newProviderCLI(c, spec)
	runProviderMigration(c, f, "up", "--migrations-dir", hashedMigrations(c))
	host, err := providerhost.Start(c.Context(), spec)
	c.Assert(err, qt.IsNil)
	c.Cleanup(host.Close)
	ctx, err := dbschema.WithNativeConnections(c.Context(), host.Connections())
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(ctx, f.address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(connection.Close(), qt.IsNil) })

	observed, err := dbschema.ReadSchemaWithSchemasContext(readscope.Snapshot(ctx), connection, nil)

	c.Assert(err, qt.IsNil)
	var reserved, recorded []string
	for _, name := range observed.ReservedNames {
		reserved = append(reserved, fmt.Sprintf("%s %s", name.Identity.Kind, name.Identity.Name.Source))
	}
	for _, record := range observed.FeatureCoverage.SubjectRecords() {
		recorded = append(recorded, fmt.Sprintf("%s %s: %s (%s)", record.Kind, record.Subject.Name.Source, record.Knowledge.State, record.Knowledge.Reason))
	}
	c.Assert(reserved, qt.DeepEquals, []string{"table schema_migrations", "example.org/fixture/retention schema_migrations"})
	c.Assert(recorded, qt.DeepEquals, []string{
		"example.org/fixture/retention schema_migrations: unrepresentable (the name holds the fixture's revision storage)",
	})
	c.Assert(observed.Tables, qt.HasLen, 1)
	c.Assert(observed.Tables[0].Name, qt.Equals, "records")
}
