//go:build integration

package generator_test

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/generator"
)

func TestGenerateMigration_SQLServerIndexDirectionRoundTrip(t *testing.T) {
	c := qt.New(t)
	targetURL := provisionSQLServerGeneratorDatabase(c, "target")
	shadowURL := provisionSQLServerGeneratorDatabase(c, "shadow")
	target := connectSQLServerGeneratorDatabase(c, targetURL)
	ctx := t.Context()

	_, err := target.ExecContext(ctx, `
CREATE TABLE [dbo].[users] (
    [id] int NOT NULL,
    [status] int NOT NULL
);
CREATE INDEX [idx_users_status] ON [dbo].[users] ([status] ASC);`)
	c.Assert(err, qt.IsNil)
	c.Assert(readSQLServerGeneratorIndexDirection(c, target), qt.IsFalse)

	migrationsDir := filepath.Join(t.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0755), qt.IsNil)
	writeSQLServerGeneratorInitialMigration(c, migrationsDir)
	targetSchema := sqlServerGeneratorTargetSchema()

	files, err := generator.GenerateMigration(ctx, generator.GenerateMigrationOptions{
		Runtime:           must.Must(builtin.New()),
		Generated:         targetSchema,
		DBConn:            target,
		MigrationName:     "index_status_desc",
		OutputDir:         migrationsDir,
		ShadowDatabaseURL: shadowURL,
		Schemas:           []string{"dbo"},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	pair := files.Files[0]

	upSQL, err := os.ReadFile(pair.UpFile)
	c.Assert(err, qt.IsNil)
	downSQL, err := os.ReadFile(pair.DownFile)
	c.Assert(err, qt.IsNil)
	c.Assert(string(upSQL), qt.Contains, "([status] DESC)")
	c.Assert(string(downSQL), qt.Contains, "([status])")

	execSQLServerGeneratorMigration(c, target, string(upSQL))
	c.Assert(readSQLServerGeneratorIndexDirection(c, target), qt.IsTrue)

	execSQLServerGeneratorMigration(c, target, string(downSQL))
	c.Assert(readSQLServerGeneratorIndexDirection(c, target), qt.IsFalse)

	execSQLServerGeneratorMigration(c, target, string(upSQL))
	c.Assert(readSQLServerGeneratorIndexDirection(c, target), qt.IsTrue)
}

// execSQLServerGeneratorMigration runs a generated migration file one batch
// at a time, as the migrator runs it. The file ends every batch with GO,
// which is a command of the client, not T-SQL, so the file cannot be sent to
// the server as one batch.
func execSQLServerGeneratorMigration(c *qt.C, target *dbschema.DatabaseConnection, script string) {
	c.Helper()
	for _, statement := range sqlutil.SplitStatementsWithCommentsForDialect(script, platform.SQLServer) {
		_, err := target.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

func sqlServerGeneratorTargetSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "dbo", Name: "users"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INT"},
			{StructName: "User", Name: "status", Type: "INT"},
		},
		Indexes: []schemamodel.Index{
			{
				StructName: "User",
				Name:       "idx_users_status",
				Fields:     []string{"status"},
				Parts: []schemamodel.IndexPart{
					{Name: "status", Desc: true},
				},
			},
		},
	}
}

func readSQLServerGeneratorIndexDirection(
	c *qt.C,
	conn *dbschema.DatabaseConnection,
) bool {
	c.Helper()
	schema, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, []string{"dbo"})
	c.Assert(err, qt.IsNil)
	indexes := make([]catalog.Index, 0, len(schema.Indexes))
	for _, index := range schema.Indexes {
		if index.Name == "idx_users_status" {
			indexes = append(indexes, index)
		}
	}
	c.Assert(indexes, qt.HasLen, 1)
	c.Assert(indexes[0].Parts, qt.HasLen, 1)
	return indexes[0].Parts[0].Desc
}

func writeSQLServerGeneratorInitialMigration(c *qt.C, dir string) {
	c.Helper()
	upSQL := `
CREATE TABLE [dbo].[users] (
    [id] int NOT NULL,
    [status] int NOT NULL
);
CREATE INDEX [idx_users_status] ON [dbo].[users] ([status] ASC);
`
	downSQL := "DROP TABLE [dbo].[users];\n"
	c.Assert(
		os.WriteFile(
			filepath.Join(dir, "0000000001_initial.up.sql"),
			[]byte(upSQL),
			0600,
		),
		qt.IsNil,
	)
	c.Assert(
		os.WriteFile(
			filepath.Join(dir, "0000000001_initial.down.sql"),
			[]byte(downSQL),
			0600,
		),
		qt.IsNil,
	)
}

func provisionSQLServerGeneratorDatabase(c *qt.C, role string) string {
	c.Helper()
	adminURL := sqlServerGeneratorAdminURL(c)
	databaseName := "ptah_777_" + role + "_" +
		time.Now().UTC().Format("20060102150405.000000000")
	admin := connectSQLServerGeneratorDatabase(c, adminURL)
	_, err := admin.ExecContext(
		c.Context(),
		"CREATE DATABASE "+quoteSQLServerGeneratorIdentifier(databaseName)+
			" COLLATE SQL_Latin1_General_CP1_CI_AS",
	)
	c.Assert(err, qt.IsNil)

	c.Cleanup(func() {
		cleanupCtx, cancelCleanup := context.WithTimeout(
			context.Background(),
			30*time.Second,
		)
		defer cancelCleanup()
		cleanup, cleanupErr := dbschema.ConnectToDatabase(cleanupCtx, adminURL)
		c.Assert(cleanupErr, qt.IsNil)
		defer dbschema.CloseAndWarn(cleanup)
		_, cleanupErr = cleanup.ExecContext(
			cleanupCtx,
			"ALTER DATABASE "+quoteSQLServerGeneratorIdentifier(databaseName)+
				" SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE "+
				quoteSQLServerGeneratorIdentifier(databaseName),
		)
		c.Assert(cleanupErr, qt.IsNil)
	})

	parsed, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("database", databaseName)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func sqlServerGeneratorAdminURL(t testing.TB) string {
	t.Helper()
	return dbtarget.URL(t, dbtarget.SQLServer)
}

func connectSQLServerGeneratorDatabase(
	c *qt.C,
	databaseURL string,
) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), databaseURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		dbschema.CloseAndWarn(conn)
	})
	return conn
}

func quoteSQLServerGeneratorIdentifier(value string) string {
	return "[" + strings.ReplaceAll(value, "]", "]]") + "]"
}
