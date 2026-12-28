//go:build integration

package migrator_test

import (
	"runtime"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// On MySQL the revision row holds each statement of a transaction while it runs,
// because the server may commit before the migration ends. A run that read the
// marks of the file again for each statement would allocate for four times the
// statements about sixteen times the memory.
func TestMigrateUp_ReadsTheMarksOfAFileOnceMySQLLive(t *testing.T) {
	c := qt.New(t)
	const marked = "-- atlas:sensitive\nINSERT INTO VAULT VALUES ('s3cr%et/p@ss word', 0);\n"

	small := allocatedOnMySQL(t, marked, 200)
	large := allocatedOnMySQL(t, marked, 800)

	c.Assert(float64(large)/float64(small) < 6, qt.IsTrue, qt.Commentf("200 statements allocate %d bytes and 800 allocate %d", small, large))
}

// allocatedOnMySQL returns the bytes that applying a file of count statements
// after head allocates.
func allocatedOnMySQL(t *testing.T, head string, count int) uint64 {
	t.Helper()
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), mySQLFamilyScratchDatabaseURL(t, "mysql", dbtarget.MySQLAdmin, "ptah_marks"))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	body := "CREATE TABLE VAULT (WORD TEXT, N INTEGER);\n" + head +
		strings.Repeat("INSERT INTO VAULT VALUES ('"+strings.Repeat("A WORD OF THE FILE ", 20)+"', 1);\n", count)
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"1_vault.up.sql": {Data: []byte(body)}, "1_vault.down.sql": {Data: []byte("DROP TABLE VAULT;\n")},
	})
	c.Assert(err, qt.IsNil)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestMigrateUpLongCheckpointMySQLFamilyLive(t *testing.T) {
	for _, test := range []struct {
		dialect string
		admin   dbtarget.Engine
	}{
		{"mysql", dbtarget.MySQLAdmin}, {"mariadb", dbtarget.MariaDBAdmin},
	} {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.dialect+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				conn, err := dbschema.ConnectToDatabase(c.Context(), mySQLFamilyScratchDatabaseURL(t, test.dialect, test.admin, "ptah_long"))
				c.Assert(err, qt.IsNil)
				defer dbschema.CloseAndWarn(conn)
				payload := strings.Repeat("x", 70000)
				fsys := fstest.MapFS{
					"1_long.up.sql":   {Data: []byte("CREATE TABLE payload (v LONGTEXT); INSERT INTO payload VALUES ('" + payload + "');")},
					"1_long.down.sql": {Data: []byte("DROP TABLE payload;")},
				}
				old, err := migrator.NewFSMigrator(conn, fsys)
				c.Assert(err, qt.IsNil)
				old = old.WithRevisionTableFormat(format)
				c.Assert(old.Initialize(c.Context()), qt.IsNil)
				_, err = conn.ExecContext(c.Context(), "ALTER TABLE "+old.MigrationsTableIdentifier()+" MODIFY COLUMN error TEXT NULL, MODIFY COLUMN error_stmt TEXT NULL")
				c.Assert(err, qt.IsNil)
				run, err := migrator.NewFSMigrator(conn, fsys)
				c.Assert(err, qt.IsNil)
				run = run.WithRevisionTableFormat(format)
				c.Assert(run.MigrateUp(c.Context()), qt.IsNil)
				var length int
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT LENGTH(v) FROM payload").Scan(&length), qt.IsNil)
				c.Assert(length, qt.Equals, len(payload))
			})
		}
	}
}
