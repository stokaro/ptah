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
// because the server may commit before the migration ends. The digest of what ran
// before the statement is read from the file each time. A run that read the
// marks again too would allocate more for a file that has a mark.
func TestMigrateUp_ReadsTheMarksOfAFileOnceMySQLLive(t *testing.T) {
	c := qt.New(t)
	const statement = "INSERT INTO VAULT VALUES ('s3cr%et/p@ss word', 0);\n"

	plain := allocatedOnMySQL(t, "-- sensitive\n"+statement)
	marked := allocatedOnMySQL(t, "-- atlas:sensitive\n"+statement)

	c.Assert(float64(marked)/float64(plain) < 1.15, qt.IsTrue, qt.Commentf("the file allocates %d bytes without a mark and %d with one", plain, marked))
}

// allocatedOnMySQL returns the bytes that applying a file of 150 statements after
// head allocates.
func allocatedOnMySQL(t *testing.T, head string) uint64 {
	t.Helper()
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), mySQLFamilyScratchDatabaseURL(t, "mysql", dbtarget.MySQLAdmin, "ptah_marks"))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	body := "CREATE TABLE VAULT (WORD TEXT, N INTEGER);\n" + head +
		strings.Repeat("INSERT INTO VAULT VALUES ('"+strings.Repeat("A WORD OF THE FILE ", 20)+"', 1);\n", 150)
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
