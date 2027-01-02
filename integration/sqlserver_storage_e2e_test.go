//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// storageEntities is a Go package declaring a filegroup with files, a
// partition function, a scheme that maps its partitions onto the filegroup
// and PRIMARY, functions whose boundaries the server spells its own
// way, and one plain table.
func storageEntities(c *qt.C, files string) string {
	c.Helper()
	root := c.TempDir()
	source := fmt.Sprintf(`package entities

//ptah:schema:filegroup name="fg_hot" files=%q
type HotFilegroup struct{}

//ptah:schema:partition_function name="pf_orders" input="int" range="RIGHT" values="100,200"
type OrdersFunction struct{}

//ptah:schema:partition_scheme name="ps_orders" function="pf_orders" filegroups="fg_hot,fg_hot,PRIMARY"
type OrdersScheme struct{}

// SQL Server reports these boundaries in its own spelling, 1.50 and
// 2024-01-01T00:00:00, which a comparison has to read as the declared values.
//ptah:schema:partition_function name="pf_amounts" input="decimal(10,2)" values="1.5,20"
type AmountsFunction struct{}

//ptah:schema:partition_function name="pf_payment" input="money" values="1.2345,9.8765"
type PaymentFunction struct{}

//ptah:schema:partition_function name="pf_percent" input="float(53)" values="1.23456789012345,7.890123456789"
type PercentFunction struct{}

//ptah:schema:partition_function name="pf_unsorted" input="integer" values="200,100"
type UnsortedFunction struct{}

//ptah:schema:partition_function name="pf_days" input="datetime2" values="'2024-01-01','2024-07-01 12:30:00.5'"
type DaysFunction struct{}

//ptah:schema:table name="fg_note"
type Note struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
}
`, files)
	c.Assert(os.WriteFile(filepath.Join(root, "entities.go"), []byte(source), 0o600), qt.IsNil)
	return root
}

// sqlServerDataFile is the path the database gives a data file placed beside
// its primary data file: that file's directory, the database name, and the
// file name.
func sqlServerDataFile(c *qt.C, db *sql.DB, file string) string {
	c.Helper()
	var primary, database string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT physical_name, DB_NAME() FROM sys.database_files WHERE file_id = 1`).
		Scan(&primary, &database), qt.IsNil)
	directory := primary[:strings.LastIndexAny(primary, `/\`)+1]
	return directory + database + "_" + file + ".ndf"
}

const (
	// storageFilegroups reads every rows filegroup but PRIMARY.
	storageFilegroups = `SELECT name FROM sys.filegroups WHERE type = 'FG' AND data_space_id <> 1 ORDER BY name`
	// storageFiles reads each data file of fg_hot as name=path.
	storageFiles = `SELECT df.name + N'=' + df.physical_name FROM sys.database_files AS df
		JOIN sys.filegroups AS fg ON fg.data_space_id = df.data_space_id
		WHERE fg.name = N'fg_hot' ORDER BY df.file_id`
	// storageFunction reads pf_orders as its range, its parameter type and each
	// boundary value.
	storageFunction = `SELECT CASE pf.boundary_value_on_right WHEN 1 THEN N'RIGHT' ELSE N'LEFT' END
		+ N' ' + TYPE_NAME(pp.system_type_id) + N' ' + CONVERT(nvarchar(20), rv.value)
		FROM sys.partition_functions AS pf
		JOIN sys.partition_parameters AS pp ON pp.function_id = pf.function_id
		JOIN sys.partition_range_values AS rv ON rv.function_id = pf.function_id
		WHERE pf.name = N'pf_orders' ORDER BY rv.boundary_id`
	// storageScheme reads the function of ps_orders and the filegroup of each
	// of its partitions.
	storageScheme = `SELECT pf.name + N' ' + fg.name FROM sys.partition_schemes AS ps
		JOIN sys.partition_functions AS pf ON pf.function_id = ps.function_id
		JOIN sys.destination_data_spaces AS dds ON dds.partition_scheme_id = ps.data_space_id AND dds.destination_id <= pf.fanout
		JOIN sys.filegroups AS fg ON fg.data_space_id = dds.data_space_id
		WHERE ps.name = N'ps_orders' ORDER BY dds.destination_id`
)

// storageApply runs schema apply of the entities under root against target
// with the given mode flag, outside a transaction.
func storageApply(c *qt.C, target, root, mode string) clirun.Result {
	c.Helper()
	return runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", root, "--tx-mode", "none", mode)
}

// TestSQLServerStorageE2E applies a filegroup with a file, a partition
// function and a partition scheme declared in Go annotations, reads each back
// from the catalog, and plans nothing on the next run. A second file, placed
// at an explicit path, is then declared: the plan adds that file alone, and
// the catalog holds both afterwards.
//
// SQL Server refuses ALTER DATABASE inside a user transaction (error 226), so
// an apply in the default file mode refuses the plan before it runs a
// statement, and every run after it asks for --tx-mode none.
func TestSQLServerStorageE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	first := storageEntities(c, "fg_hot_1")

	refused := runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", first, "--auto-approve")

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "requires execution outside a transaction; apply it with --tx-mode none")
	c.Assert(sqlServerStrings(c, db, storageFilegroups), qt.HasLen, 0)

	planned := storageApply(c, target, first, "--dry-run")

	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Contains, "ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];")
	c.Assert(planned.Stdout, qt.Contains, "CREATE PARTITION FUNCTION [pf_orders] (int) AS RANGE RIGHT FOR VALUES (100, 200);")
	c.Assert(planned.Stdout, qt.Contains, "CREATE PARTITION SCHEME [ps_orders] AS PARTITION [pf_orders] TO ([fg_hot], [fg_hot], [PRIMARY]);")
	c.Assert(sqlServerStrings(c, db, storageFilegroups), qt.HasLen, 0)

	applied := storageApply(c, target, first, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerStrings(c, db, storageFilegroups), qt.DeepEquals, []string{"fg_hot"})
	c.Assert(sqlServerStrings(c, db, storageFiles), qt.DeepEquals, []string{"fg_hot_1=" + sqlServerDataFile(c, db, "fg_hot_1")})
	c.Assert(sqlServerStrings(c, db, storageFunction), qt.DeepEquals, []string{"RIGHT int 100", "RIGHT int 200"})
	c.Assert(sqlServerStrings(c, db, storageScheme), qt.DeepEquals, []string{"pf_orders fg_hot", "pf_orders fg_hot", "pf_orders PRIMARY"})

	settled := storageApply(c, target, first, "--dry-run")

	c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	explicit := sqlServerDataFile(c, db, "explicit")
	second := storageEntities(c, "fg_hot_1,fg_hot_2="+explicit)

	grown := storageApply(c, target, second, "--dry-run")

	c.Assert(grown.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", grown.Stdout, grown.Stderr))
	c.Assert(grown.Stdout, qt.Contains,
		"ALTER DATABASE CURRENT ADD FILE (NAME = N'fg_hot_2', FILENAME = N'"+explicit+"') TO FILEGROUP [fg_hot];")
	c.Assert(grown.Stdout, qt.Not(qt.Contains), "ADD FILEGROUP")
	c.Assert(grown.Stdout, qt.Not(qt.Contains), "PARTITION")

	added := storageApply(c, target, second, "--auto-approve")

	c.Assert(added.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", added.Stdout, added.Stderr))
	c.Assert(sqlServerStrings(c, db, storageFiles), qt.DeepEquals,
		[]string{"fg_hot_1=" + sqlServerDataFile(c, db, "fg_hot_1"), "fg_hot_2=" + explicit})
	again := storageApply(c, target, second, "--dry-run")
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("stderr:\n%s", again.Stderr))
}

// TestSQLServerStorageMigrationsE2E generates migrations for the same
// declaration and runs them. SQL Server refuses ALTER DATABASE inside a user
// transaction, so the filegroup and its file go to a migration of their own
// that runs without one, ahead of the migration whose partition scheme names
// the filegroup. After the run the database holds what was declared and a
// comparison finds nothing to do.
func TestSQLServerStorageMigrationsE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	root := storageEntities(c, "fg_hot_1")
	dir := c.TempDir()

	generated := runPtahIn(c, "migrations", "generate", "--db-url", target, "--root-dir", root, "--migrations-dir", dir, "--name", "storage")

	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	ups := storageMigrationFiles(c, dir, ".up.sql")
	c.Assert(ups, qt.HasLen, 2)
	c.Assert(ups[0], qt.Matches, `\d+_storage_autocommit\.up\.sql`)
	c.Assert(ups[1], qt.Matches, `\d+_storage_transactional\.up\.sql`)
	leading := storageMigrationText(c, dir, ups[0])
	c.Assert(leading, qt.Contains, "ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];")
	c.Assert(leading, qt.Not(qt.Contains), "PARTITION")
	rest := storageMigrationText(c, dir, ups[1])
	c.Assert(rest, qt.Contains, "CREATE PARTITION SCHEME [ps_orders] AS PARTITION [pf_orders] TO ([fg_hot], [fg_hot], [PRIMARY]);")
	c.Assert(rest, qt.Not(qt.Contains), "ALTER DATABASE")

	up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerStrings(c, db, storageFiles), qt.DeepEquals, []string{"fg_hot_1=" + sqlServerDataFile(c, db, "fg_hot_1")})
	c.Assert(sqlServerStrings(c, db, storageScheme), qt.DeepEquals, []string{"pf_orders fg_hot", "pf_orders fg_hot", "pf_orders PRIMARY"})

	settled := storageApply(c, target, root, "--dry-run")

	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("stderr:\n%s", settled.Stderr))
}

// storageMigrationFiles lists the names in dir that end in suffix, in order.
func storageMigrationFiles(c *qt.C, dir, suffix string) []string {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	names = slices.DeleteFunc(names, func(name string) bool { return !strings.HasSuffix(name, suffix) })
	slices.Sort(names)
	return names
}

// storageMigrationText reads the migration name in dir.
func storageMigrationText(c *qt.C, dir, name string) string {
	c.Helper()
	text, err := os.ReadFile(filepath.Join(dir, name))
	c.Assert(err, qt.IsNil)
	return string(text)
}

// TestSQLServerStorageUnmanagedE2E holds a filegroup an administrator added
// against a schema that declares no filegroup. The schema manages no
// filegroup, so the plan leaves it alone and reports it as unmanaged, and the
// filegroup is still there afterwards.
func TestSQLServerStorageUnmanagedE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db, "ALTER DATABASE CURRENT ADD FILEGROUP [fg_dba]")
	root := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(root, "entities.go"), []byte(`package entities

//ptah:schema:table name="dba_note"
type Note struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
}
`), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", root, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "FILEGROUP")

	settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", root, "--dry-run")

	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("stderr:\n%s", settled.Stderr))
	c.Assert(settled.Stderr, qt.Contains,
		"UNMANAGED: SQL Server filegroup fg_dba: the schema declares no filegroup, so it manages none and nothing is planned for this one")
	c.Assert(sqlServerStrings(c, db, storageFilegroups), qt.DeepEquals, []string{"fg_dba"})
}

// placementEntities is a Go package declaring a filegroup with a file, a
// partition scheme over it, and a table stored where tablePlacement says,
// whose amount index is spread over the scheme by that column.
func placementEntities(c *qt.C, tablePlacement string) string {
	c.Helper()
	root := c.TempDir()
	source := fmt.Sprintf(`package entities

//ptah:schema:filegroup name="fg_hot" files="fg_hot_1"
type HotFilegroup struct{}

//ptah:schema:partition_function name="pf_orders" input="int" range="RIGHT" values="100,200"
type OrdersFunction struct{}

//ptah:schema:partition_scheme name="ps_orders" function="pf_orders" filegroups="fg_hot,fg_hot,PRIMARY"
type OrdersScheme struct{}

//ptah:schema:table name="placed_orders" on=%q
type Order struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="amount" type="INT" not_null="true"
	//ptah:schema:index name="ix_placed_orders_amount" fields="amount" on="ps_orders(amount)"
	Amount int
}
`, tablePlacement)
	c.Assert(os.WriteFile(filepath.Join(root, "entities.go"), []byte(source), 0o600), qt.IsNil)
	return root
}

// clusteredPlacementEntities declares a heap table whose clustered index,
// which is no key constraint, is stored on fg_hot.
const clusteredPlacementEntities = `package entities

//ptah:schema:filegroup name="fg_hot" files="fg_hot_1"
type HotFilegroup struct{}

//ptah:schema:table name="clus_orders"
type ClusteredOrder struct {
	//ptah:schema:field name="id" type="INT" not_null="true"
	//ptah:schema:index name="ix_clus_orders_id" fields="id" type="CLUSTERED" on="fg_hot"
	ID int
}
`

// clusteredPlacement reads where clus_orders and its clustered index are
// stored: the table and the index are one set of rows.
const clusteredPlacement = `SELECT t.name + N'/' + COALESCE(i.name, N'') + N'=' + ds.name
	FROM sys.indexes AS i
	JOIN sys.tables AS t ON t.object_id = i.object_id
	JOIN sys.data_spaces AS ds ON ds.data_space_id = i.data_space_id
	WHERE t.name = N'clus_orders'
	ORDER BY i.index_id`

// TestSQLServerClusteredIndexPlacementE2E stores a table through its
// clustered index on a filegroup and plans nothing on the next run. Read as
// the table's placement alone, the index reads as one on PRIMARY, and the
// next plan refuses to move it.
func TestSQLServerClusteredIndexPlacementE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	root := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(root, "entities.go"), []byte(clusteredPlacementEntities), 0o600), qt.IsNil)

	applied := storageApply(c, target, root, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerStrings(c, db, clusteredPlacement), qt.DeepEquals, []string{"clus_orders/ix_clus_orders_id=fg_hot"})

	settled := storageApply(c, target, root, "--dry-run")

	c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}

// storagePlacement reads the data space of placed_orders and of its amount
// index, each as object=data space, with the partition column in
// parentheses where there is one. The table is where its heap or clustered
// index is.
const storagePlacement = `SELECT CASE WHEN i.index_id <= 1 THEN t.name ELSE i.name END + N'=' + ds.name
		+ COALESCE(N'(' + c.name + N')', N'')
	FROM sys.indexes AS i
	JOIN sys.tables AS t ON t.object_id = i.object_id
	JOIN sys.data_spaces AS ds ON ds.data_space_id = i.data_space_id
	LEFT JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.partition_ordinal = 1
	LEFT JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
	WHERE t.name = N'placed_orders' AND (i.index_id <= 1 OR i.name = N'ix_placed_orders_amount')
	ORDER BY i.index_id`

// TestSQLServerPlacementE2E creates a table on a filegroup and an index on a
// partition scheme, reads both placements back from the catalog, and plans
// nothing on the next run. A declaration that moves the table to another
// filegroup is refused by name, and the table stays where it is.
func TestSQLServerPlacementE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	root := placementEntities(c, "fg_hot")

	applied := storageApply(c, target, root, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout, qt.Contains, ") ON [fg_hot];")
	c.Assert(applied.Stdout, qt.Contains, "CREATE INDEX [ix_placed_orders_amount] ON [placed_orders] ([amount]) ON [ps_orders]([amount]);")
	c.Assert(sqlServerStrings(c, db, storagePlacement), qt.DeepEquals,
		[]string{"placed_orders=fg_hot", "ix_placed_orders_amount=ps_orders(amount)"})

	settled := storageApply(c, target, root, "--dry-run")

	c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	moved := storageApply(c, target, placementEntities(c, "PRIMARY"), "--dry-run")

	c.Assert(moved.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", moved.Stdout, moved.Stderr))
	c.Assert(moved.Stderr, qt.Contains,
		"SQL Server placement of dbo.placed_orders: the declaration places it ON PRIMARY and the database holds it ON fg_hot")
	c.Assert(sqlServerStrings(c, db, storagePlacement), qt.DeepEquals,
		[]string{"placed_orders=fg_hot", "ix_placed_orders_amount=ps_orders(amount)"})
}

// TestIntrospectSQLServerStorageNamedWithAComma_E2E introspects a partition
// scheme on a filegroup whose name holds a comma. The annotation keeps the
// filegroups of a scheme as a list separated by commas, so the generated scheme
// would map three filegroups instead of two. The command refuses it by name, and
// the HCL description of the same database keeps it.
func TestIntrospectSQLServerStorageNamedWithAComma_E2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id INT NOT NULL)", "ALTER DATABASE CURRENT ADD FILEGROUP [a,b]",
		"CREATE PARTITION FUNCTION pf (int) AS RANGE LEFT FOR VALUES (10)", "CREATE PARTITION SCHEME ps AS PARTITION pf TO ([a,b], [PRIMARY])")

	refused := runPtahIn(c, "introspect", "--db-url", database, "--output", filepath.Join(c.TempDir(), "models"))
	described := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "hcl")

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `a Go annotation cannot declare partition scheme "ps" on filegroups ["a,b" "PRIMARY"]`)
	c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))
	c.Assert(described.Stdout, qt.Contains, `filegroups = ["a,b", "PRIMARY"]`)
}
