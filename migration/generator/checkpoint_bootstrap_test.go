package generator_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrator"
)

// TestCheckpointBootstrapEquivalence is the proof the checkpoint mechanism owes
// a new database: the two paths to version C agree on the schema and on the
// rows the migrations after C read.
//
// Path A replays the whole history. Path B applies the checkpoint alone. They
// then run the same post-checkpoint migration, which updates a row only the
// bootstrap could have put there, and are compared again.
func TestCheckpointBootstrapEquivalence(t *testing.T) {
	c := qt.New(t)
	history := writeHistoryWithReferenceData(c)

	upSQL, downSQL := generateSQLiteCheckpoint(c, history, "regions")

	c.Assert(upSQL, qt.Contains, generator.BootstrapDataMarker+" regions rows=2")
	c.Assert(upSQL, qt.Contains, `INSERT INTO "regions"`)

	checkpointDir := c.TempDir()
	writeFile(c, filepath.Join(checkpointDir, "0000000003_snapshot.checkpoint.up.sql"), upSQL)
	writeFile(c, filepath.Join(checkpointDir, "0000000003_snapshot.checkpoint.down.sql"), downSQL)

	fullHistory := applyDirectory(c, history, "full-history.db")
	fromCheckpoint := applyDirectory(c, checkpointDir, "from-checkpoint.db")

	c.Assert(fromCheckpoint.regions, qt.DeepEquals, fullHistory.regions)
	c.Assert(fromCheckpoint.columns, qt.DeepEquals, fullHistory.columns)

	// The migration after the checkpoint reads a row the bootstrap carried. On
	// a database that started from a schema-only checkpoint it would update
	// nothing, and the two paths would part here rather than at the schema.
	writeFile(c, filepath.Join(history, "0000000004_promote.up.sql"),
		"UPDATE regions SET tier = 'gold' WHERE code = 'NO';\n")
	writeFile(c, filepath.Join(history, "0000000004_promote.down.sql"),
		"UPDATE regions SET tier = 'standard' WHERE code = 'NO';\n")
	writeFile(c, filepath.Join(checkpointDir, "0000000004_promote.up.sql"),
		"UPDATE regions SET tier = 'gold' WHERE code = 'NO';\n")
	writeFile(c, filepath.Join(checkpointDir, "0000000004_promote.down.sql"),
		"UPDATE regions SET tier = 'standard' WHERE code = 'NO';\n")

	fullHistoryAfter := applyDirectory(c, history, "full-history-after.db")
	fromCheckpointAfter := applyDirectory(c, checkpointDir, "from-checkpoint-after.db")

	c.Assert(fromCheckpointAfter.regions, qt.DeepEquals, fullHistoryAfter.regions)
	// Norway, not the first row by code: the update names one row, and a
	// bootstrap that had carried no rows would have updated nothing at all.
	c.Assert(regionByCode(c, fromCheckpointAfter.regions, "NO")["tier"], qt.Equals, "gold")
	c.Assert(regionByCode(c, fromCheckpointAfter.regions, "CZ")["tier"], qt.Equals, "standard")
}

// TestCheckpointWithoutDataTablesCarriesNoRows keeps the existing contract: a
// checkpoint that was not asked for data is still schema-only.
func TestCheckpointWithoutDataTablesCarriesNoRows(t *testing.T) {
	c := qt.New(t)
	history := writeHistoryWithReferenceData(c)

	upSQL, _ := generateSQLiteCheckpoint(c, history)

	c.Assert(upSQL, qt.Not(qt.Contains), generator.BootstrapDataMarker)
	c.Assert(upSQL, qt.Not(qt.Contains), "INSERT INTO")
}

func TestCheckpointBootstrapRefusesAnUnusableTable(t *testing.T) {
	tests := []struct {
		name    string
		table   string
		message string
	}{
		{
			name:    "absent table",
			table:   "missing",
			message: `.*bootstrap table missing does not exist at this version`,
		},
		{
			name:    "table without a primary key",
			table:   "events",
			message: `.*bootstrap table events has no primary key.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			history := writeHistoryWithReferenceData(c)

			_, _, err := generator.GenerateCheckpointFromShadow(context.Background(), generator.CheckpointFromShadowOptions{Runtime: must.Must(builtin.New()), ShadowDatabaseURL: "sqlite://" + filepath.Join(c.TempDir(), "shadow.db"),
				MigrationsDir: history,
				Dialect:       "sqlite",
				DataTables:    []string{test.table},
			})

			c.Assert(err, qt.ErrorMatches, test.message)
		})
	}
}

// A key over two columns reaches the shadow read as a key of the table rather
// than as a flag on a column. The checkpoint keys the rows on it, and carries
// them.
func TestCheckpointBootstrapKeysATableLevelPrimaryKey(t *testing.T) {
	c := qt.New(t)
	history := c.TempDir()
	writeFile(c, filepath.Join(history, "0000000001_rates.up.sql"),
		"CREATE TABLE rates (region TEXT NOT NULL, tier TEXT NOT NULL, amount INTEGER NOT NULL, PRIMARY KEY (region, tier));\n"+
			"INSERT INTO rates (region, tier, amount) VALUES ('NO', 'standard', 7);\n"+
			"INSERT INTO rates (region, tier, amount) VALUES ('NO', 'premium', 11);\n")
	writeFile(c, filepath.Join(history, "0000000001_rates.down.sql"), "DROP TABLE rates;\n")

	upSQL, _ := generateSQLiteCheckpoint(c, history, "rates")

	c.Assert(upSQL, qt.Contains, generator.BootstrapDataMarker+" rates rows=2")
	c.Assert(upSQL, qt.Contains, `INSERT INTO "rates"`)
}

type appliedDatabase struct {
	regions []map[string]any
	columns []string
}

// writeHistoryWithReferenceData writes a history whose reference rows are
// created by one migration and changed by a later one, so a bootstrap that read
// the latest declarations instead of the replayed database would be visibly
// wrong.
func writeHistoryWithReferenceData(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	writeFile(c, filepath.Join(dir, "0000000001_regions.up.sql"),
		"CREATE TABLE regions (code TEXT PRIMARY KEY, name TEXT NOT NULL);\n"+
			"INSERT INTO regions (code, name) VALUES ('NO', 'Norway');\n"+
			"INSERT INTO regions (code, name) VALUES ('CZ', 'Czechia');\n"+
			"CREATE TABLE events (recorded_at TEXT NOT NULL);\n")
	writeFile(c, filepath.Join(dir, "0000000001_regions.down.sql"),
		"DROP TABLE events;\nDROP TABLE regions;\n")
	writeFile(c, filepath.Join(dir, "0000000002_tier.up.sql"),
		"ALTER TABLE regions ADD COLUMN tier TEXT;\n"+
			"UPDATE regions SET tier = 'standard';\n")
	writeFile(c, filepath.Join(dir, "0000000002_tier.down.sql"),
		"ALTER TABLE regions DROP COLUMN tier;\n")
	return dir
}

func generateSQLiteCheckpoint(c *qt.C, historyDir string, dataTables ...string) (upSQL, downSQL string) {
	c.Helper()
	up, down, err := generator.GenerateCheckpointFromShadow(context.Background(), generator.CheckpointFromShadowOptions{Runtime: must.Must(builtin.New()), ShadowDatabaseURL: "sqlite://" + filepath.Join(c.TempDir(), "shadow.db"),
		MigrationsDir: historyDir,
		Dialect:       "sqlite",
		DataTables:    dataTables,
	})
	c.Assert(err, qt.IsNil)
	return up, down
}

func applyDirectory(c *qt.C, dir, name string) appliedDatabase {
	c.Helper()
	ctx := context.Background()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://"+filepath.Join(c.TempDir(), name))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(ctx), qt.IsNil)

	schema, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, nil)
	c.Assert(err, qt.IsNil)
	columns := make([]string, 0)
	for _, table := range schema.Tables {
		if table.Name != "regions" {
			continue
		}
		for _, column := range table.Columns {
			columns = append(columns, column.Name)
		}
	}
	rows, err := dbschema.ReadTableRows(ctx, conn, "", "regions", []string{"code", "name", "tier"})
	c.Assert(err, qt.IsNil)
	return appliedDatabase{regions: sortedByCode(rows), columns: columns}
}

func sortedByCode(rows []map[string]any) []map[string]any {
	sorted := make([]map[string]any, len(rows))
	copy(sorted, rows)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && stringValue(sorted[j-1]["code"]) > stringValue(sorted[j]["code"]); j-- {
			sorted[j-1], sorted[j] = sorted[j], sorted[j-1]
		}
	}
	return sorted
}

func regionByCode(c *qt.C, rows []map[string]any, code string) map[string]any {
	c.Helper()
	for _, row := range rows {
		if stringValue(row["code"]) == code {
			return row
		}
	}
	c.Fatalf("no region %q in %v", code, rows)
	return nil
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}

func writeFile(c *qt.C, path, contents string) {
	c.Helper()
	c.Assert(os.WriteFile(path, []byte(contents), 0o600), qt.IsNil)
}

// TestCheckpointBootstrapCarriesBinaryColumnBytewise holds a checkpoint to the
// bytes and the storage class of a BLOB column. SQLite accepts a text literal
// into a BLOB column without complaint and stores it as TEXT, so a fresh
// database bootstrapped that way holds the same bytes under a different type,
// and a later `WHERE payload = X'...'` matches nothing there
// (stokaro/ptah#3297).
func TestCheckpointBootstrapCarriesBinaryColumnBytewise(t *testing.T) {
	c := qt.New(t)
	history := c.TempDir()
	writeFile(c, filepath.Join(history, "0000000001_payloads.up.sql"),
		"CREATE TABLE payloads (code TEXT PRIMARY KEY, payload BLOB NOT NULL);\n"+
			"INSERT INTO payloads (code, payload) VALUES ('alpha', X'5cff41'), ('beta', X'5c5c42'), ('gamma', X'275c5c'), ('delta', X'');\n")
	writeFile(c, filepath.Join(history, "0000000001_payloads.down.sql"), "DROP TABLE payloads;\n")

	upSQL, downSQL := generateSQLiteCheckpoint(c, history, "payloads")

	c.Assert(upSQL, qt.Contains, generator.BootstrapDataMarker+" payloads rows=4")
	checkpoint := c.TempDir()
	writeFile(c, filepath.Join(checkpoint, "0000000002_snapshot.checkpoint.up.sql"), upSQL)
	writeFile(c, filepath.Join(checkpoint, "0000000002_snapshot.checkpoint.down.sql"), downSQL)

	want := []string{"alpha blob 5CFF41", "beta blob 5C5C42", "delta blob ", "gamma blob 275C5C"}
	c.Assert(readPayloads(c, history, "full-history.db"), qt.DeepEquals, want)
	c.Assert(readPayloads(c, checkpoint, "from-checkpoint.db"), qt.DeepEquals, want)
}

// readPayloads applies dir to a new SQLite database and reads each payload
// back as its storage class and its bytes, both computed by SQLite rather than
// by the reader the checkpoint was generated with.
func readPayloads(c *qt.C, dir, name string) []string {
	c.Helper()
	ctx := context.Background()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://"+filepath.Join(c.TempDir(), name))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(ctx), qt.IsNil)

	rows, err := conn.QueryContext(ctx,
		"SELECT code || ' ' || typeof(payload) || ' ' || hex(payload) FROM payloads ORDER BY code")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	got := make([]string, 0)
	for rows.Next() {
		var line string
		c.Assert(rows.Scan(&line), qt.IsNil)
		got = append(got, line)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return got
}

// TestCheckpointBootstrapCreatesTriggersAfterTheRows checkpoints a history
// whose AFTER INSERT trigger on t1 writes a row of audit, carrying the rows of
// both tables. Created before the rows, the trigger fires on each carried row
// of t1, and the carried rows of audit then fail on their key: the trigger
// goes after the rows, as a dump orders them, and fires on the next row.
func TestCheckpointBootstrapCreatesTriggersAfterTheRows(t *testing.T) {
	c := qt.New(t)
	history := c.TempDir()
	writeFile(c, filepath.Join(history, "0000000001_audit.up.sql"),
		"CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT);\n"+
			"CREATE TABLE audit (id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER);\n"+
			"CREATE TRIGGER trg1 AFTER INSERT ON t1 FOR EACH ROW BEGIN INSERT INTO audit (n) VALUES (NEW.id); END;\n"+
			"INSERT INTO t1 (id, v) VALUES (1, 'a'), (2, 'b');\n")
	writeFile(c, filepath.Join(history, "0000000001_audit.down.sql"), "DROP TABLE audit;\nDROP TABLE t1;\n")

	upSQL, downSQL := generateSQLiteCheckpoint(c, history, "t1", "audit")

	c.Assert(upSQL, qt.Matches, `(?s).*`+generator.BootstrapDataMarker+` audit rows=2\n.*\n\nCREATE TRIGGER "trg1" [^\n]*\n`)
	checkpoint := c.TempDir()
	writeFile(c, filepath.Join(checkpoint, "0000000002_snapshot.checkpoint.up.sql"), upSQL)
	writeFile(c, filepath.Join(checkpoint, "0000000002_snapshot.checkpoint.down.sql"), downSQL)
	c.Assert(auditAfterANewRow(c, history, "full-history.db"), qt.DeepEquals, []string{"1:1", "2:2", "3:3"})
	c.Assert(auditAfterANewRow(c, checkpoint, "from-checkpoint.db"), qt.DeepEquals, []string{"1:1", "2:2", "3:3"})
}

// auditAfterANewRow applies dir to a new SQLite database, inserts a third row
// into t1, and reads the rows of audit back as id:n in id order.
func auditAfterANewRow(c *qt.C, dir, name string) []string {
	c.Helper()
	ctx := context.Background()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://"+filepath.Join(c.TempDir(), name))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(ctx), qt.IsNil)
	_, err = conn.ExecContext(ctx, "INSERT INTO t1 (id, v) VALUES (3, 'c')")
	c.Assert(err, qt.IsNil)

	rows, err := conn.QueryContext(ctx, "SELECT id || ':' || n FROM audit ORDER BY id")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	got := make([]string, 0)
	for rows.Next() {
		var line string
		c.Assert(rows.Scan(&line), qt.IsNil)
		got = append(got, line)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return got
}

func bootstrapHistory(c *qt.C, sql string) string {
	c.Helper()
	dir := c.TempDir()
	writeFile(c, filepath.Join(dir, "0000000001_sample.up.sql"), sql)
	writeFile(c, filepath.Join(dir, "0000000001_sample.down.sql"), "-- no rollback\n")
	return dir
}

func replayBootstrap(c *qt.C, up, down string) *dbschema.DatabaseConnection {
	c.Helper()
	dir := c.TempDir()
	writeFile(c, filepath.Join(dir, "0000000002_snapshot.checkpoint.up.sql"), up)
	writeFile(c, filepath.Join(dir, "0000000002_snapshot.checkpoint.down.sql"), down)
	ctx := context.Background()
	conn, err := dbschema.ConnectToDatabase(ctx, atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "fresh.db")))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	_, err = conn.ExecContext(ctx, "PRAGMA foreign_keys = ON")
	c.Assert(err, qt.IsNil)
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(ctx), qt.IsNil, qt.Commentf("%s", up))
	return conn
}

func TestCheckpointBootstrapRecomputesGeneratedColumns(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, "CREATE TABLE r(id int primary key, a int, b int generated always as (a*2) stored);\nINSERT INTO r(id,a) VALUES (1,1),(2,2);\n")
	up, down := generateSQLiteCheckpoint(c, history, "r")
	c.Assert(up, qt.Contains, `INSERT INTO "r" ("a", "id")`)
	fresh := replayBootstrap(c, up, down)
	rows, err := dbschema.ReadTableRows(t.Context(), fresh, "", "r", []string{"id", "a", "b"})
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.HasLen, 2)
	correct, err := fresh.QueryContext(t.Context(), "SELECT id FROM r WHERE b=a*2 AND id=a")
	c.Assert(err, qt.IsNil)
	defer correct.Close()
	c.Assert(correct.Next(), qt.IsTrue)
	c.Assert(correct.Next(), qt.IsTrue)
	c.Assert(correct.Err(), qt.IsNil)
}

func TestCheckpointBootstrapOrdersForeignKeys(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE reg(id int PRIMARY KEY);
 CREATE TABLE cty(id int PRIMARY KEY,r int REFERENCES reg(id));
 INSERT INTO reg VALUES (1);
 INSERT INTO cty VALUES (1,1);
 CREATE TABLE cat(id int PRIMARY KEY,parent int REFERENCES cat(id));
 INSERT INTO cat VALUES (3,null),(10,3);
 `)
	up, down := generateSQLiteCheckpoint(c, history, "cty", "reg", "cat")
	c.Assert(strings.Index(up, `INSERT INTO "reg"`) < strings.Index(up, `INSERT INTO "cty"`), qt.IsTrue, qt.Commentf("%s", up))
	c.Assert(strings.Index(up, "VALUES (3, NULL)") < strings.Index(up, "VALUES (10, 3)"), qt.IsTrue, qt.Commentf("%s", up))
	again, _ := generateSQLiteCheckpoint(c, history, "cty", "reg", "cat")
	_, first, found := strings.Cut(up, generator.BootstrapDataMarker)
	c.Assert(found, qt.IsTrue)
	_, second, _ := strings.Cut(again, generator.BootstrapDataMarker)
	c.Assert(first, qt.Equals, second)
	fresh := replayBootstrap(c, up, down)
	rows, err := dbschema.ReadTableRows(t.Context(), fresh, "", "cat", []string{"id", "parent"})
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.HasLen, 2)
}

func TestCheckpointBootstrapRefusesRowCycle(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE cat(id int PRIMARY KEY,parent int REFERENCES cat(id));
 INSERT INTO cat VALUES (3,null),(10,3);
 UPDATE cat SET parent=10 WHERE id=3;
 `)
	_, _, err := generator.GenerateCheckpointFromShadow(t.Context(), generator.CheckpointFromShadowOptions{
		Runtime: must.Must(builtin.New()), ShadowDatabaseURL: atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "shadow.db")),
		MigrationsDir: history, Dialect: "sqlite", DataTables: []string{"cat"},
	})
	c.Assert(err, qt.ErrorMatches, ".*cat.*cycle.*")
}

func TestCheckpointBootstrapRefusesOmittedParent(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE reg(id int PRIMARY KEY);
 CREATE TABLE cty(id int PRIMARY KEY,r int REFERENCES reg(id));
 INSERT INTO reg VALUES (1);
 INSERT INTO cty VALUES (1,NULL),(2,1);
 `)
	_, _, err := generator.GenerateCheckpointFromShadow(t.Context(), generator.CheckpointFromShadowOptions{
		Runtime: must.Must(builtin.New()), ShadowDatabaseURL: atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "shadow.db")),
		MigrationsDir: history, Dialect: "sqlite", DataTables: []string{"cty"},
	})
	c.Assert(err, qt.ErrorMatches, ".*cty.*--data-table reg.*")
}

func TestCheckpointBootstrapAllowsUnusedParent(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE reg(a int, b int, PRIMARY KEY(a,b));
 CREATE TABLE cty(id int PRIMARY KEY, a int, b int, FOREIGN KEY (a,b) REFERENCES reg(a,b));
 CREATE TABLE empty(id int PRIMARY KEY, a int, b int, FOREIGN KEY (a,b) REFERENCES reg(a,b));
 INSERT INTO cty VALUES (1,NULL,1),(2,1,NULL),(3,NULL,NULL);
 `)
	up, down := generateSQLiteCheckpoint(c, history, "cty", "empty")
	c.Assert(up, qt.Contains, generator.BootstrapDataMarker+" empty rows=0")
	fresh := replayBootstrap(c, up, down)
	rows, err := dbschema.ReadTableRows(t.Context(), fresh, "", "cty", []string{"id", "a", "b"})
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.HasLen, 3)
}

func TestCheckpointBootstrapImplicitSelfReference(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE cat(id int PRIMARY KEY, parent int REFERENCES cat);
 INSERT INTO cat VALUES (3,NULL),(10,3);
 `)
	up, down := generateSQLiteCheckpoint(c, history, "cat")
	c.Assert(up, qt.Contains, "VALUES (3, NULL)")
	c.Assert(up, qt.Contains, "VALUES (10, 3)")
	c.Assert(strings.Index(up, "VALUES (3, NULL)") < strings.Index(up, "VALUES (10, 3)"), qt.IsTrue, qt.Commentf("%s", up))
	fresh := replayBootstrap(c, up, down)
	rows, err := dbschema.ReadTableRows(t.Context(), fresh, "", "cat", []string{"id", "parent"})
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.HasLen, 2)
}

func TestCheckpointBootstrapImplicitCompositeSelfReference(t *testing.T) {
	c := qt.New(t)
	history := bootstrapHistory(c, `CREATE TABLE cat(z int, a int, pz int, pa int, PRIMARY KEY(z,a), FOREIGN KEY(pz,pa) REFERENCES cat);
 INSERT INTO cat VALUES (7,3,NULL,NULL),(9,10,7,3);
 `)
	up, down := generateSQLiteCheckpoint(c, history, "cat")
	fresh := replayBootstrap(c, up, down)
	rows, err := dbschema.ReadTableRows(t.Context(), fresh, "", "cat", []string{"z", "a", "pz", "pa"})
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.HasLen, 2)
}
