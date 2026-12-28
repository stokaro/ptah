package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// TestDescriptors_DataAgreesWithTheRetiredSwitches pins each built-in
// engine's Literals and ManagedData sections, the parts of its Seeds section
// other than the tracker statement, and its Savepoint, against the answers of
// the switches migration/datadiff, internal/managedrows and migration/seeder
// kept before they read the descriptor. The rows are keyed by the constants those
// switches compared with, so a descriptor that drifts from the switch it
// replaced fails here by name.
func TestDescriptors_DataAgreesWithTheRetiredSwitches(t *testing.T) {
	type data struct {
		literals    descriptor.Literals
		managedData descriptor.ManagedData
		seeds       descriptor.Seeds
		savepoint   descriptor.Savepoint
	}
	const mysqlTables = "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'"
	portableSavepoint := descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT", Release: "RELEASE SAVEPOINT"}
	postgresFamily := data{
		literals: descriptor.Literals{BinaryPrefix: `'\x`, BinarySuffix: `'::bytea`, TimestampOffset: true},
		managedData: descriptor.ManagedData{
			IdentityRefusesInsert: descriptor.IdentityInsertGeneratedAlways,
			SequenceSeed: "SELECT setval(pg_get_serial_sequence('{{table_text}}', '{{column_text}}'), {{aggregate}}({{column}})) " +
				"FROM {{table}} HAVING {{aggregate}}({{column}}) {{comparison}} {{start}}",
			SharedSequenceSeed: "SELECT setval('{{sequence_text}}', {{aggregate}}(seed.value)) FROM ({{values}}) AS seed (value) " +
				"HAVING {{aggregate}}(seed.value) {{comparison}} {{start}}",
		},
		seeds:     descriptor.Seeds{Transactional: true},
		savepoint: portableSavepoint,
	}
	mysqlFamily := data{
		literals:    descriptor.Literals{NumericBool: true, BackslashEscapes: true, BinaryPrefix: "X'", BinarySuffix: "'"},
		managedData: descriptor.ManagedData{DateTimeWallClock: true},
		seeds:       descriptor.Seeds{Transactional: true, TablesQuery: mysqlTables},
		savepoint:   portableSavepoint,
	}
	postgres := postgresFamily
	postgres.managedData.FlexibleUUID = true
	postgres.managedData.OverrideSystemValue = true
	mysql := mysqlFamily
	mysql.managedData.CanonicalJSON = true
	want := map[string]data{
		platform.Postgres:    postgres,
		platform.CockroachDB: postgresFamily,
		platform.YugabyteDB:  postgresFamily,
		platform.MySQL:       mysql,
		platform.MariaDB:     mysqlFamily,
		platform.SQLite: {
			literals: descriptor.Literals{BinaryPrefix: "X'", BinarySuffix: "'", TimestampOffset: true},
			seeds: descriptor.Seeds{
				Transactional: true,
				TablesQuery:   `SELECT name FROM sqlite_master WHERE type = 'table' AND lower(substr(name, 1, 7)) NOT IN ('sqlite_', 'libsql_')`,
			},
			savepoint: portableSavepoint,
		},
		platform.ClickHouse: {
			literals:    descriptor.Literals{NumericBool: true, BackslashEscapes: true, BinaryPrefix: "X'", BinarySuffix: "'"},
			managedData: descriptor.ManagedData{AlterTableUpdate: true},
			seeds:       descriptor.Seeds{TablesQuery: "SELECT name FROM system.tables WHERE database = currentDatabase() AND is_temporary = 0"},
		},
		platform.SQLServer: {
			literals:    descriptor.Literals{NumericBool: true, BinaryPrefix: "0x"},
			managedData: descriptor.ManagedData{IdentityRefusesInsert: descriptor.IdentityInsertAutoIncrement},
			seeds:       descriptor.Seeds{Transactional: true},
			savepoint:   descriptor.Savepoint{Create: "SAVE TRANSACTION", Rollback: "ROLLBACK TRANSACTION"},
		},
		platform.Oracle: {
			literals: descriptor.Literals{
				NumericBool: true, BinaryPrefix: "HEXTORAW('", BinarySuffix: "')",
				TimestampPrefix: "TIMESTAMP ", TimestampOffset: true, ByOwner: true,
			},
			managedData: descriptor.ManagedData{
				DateIncludesTime:      true,
				DecimalFloat:          true,
				IdentityRefusesInsert: descriptor.IdentityInsertGeneratedAlways,
			},
			seeds: descriptor.Seeds{
				Transactional: true,
				TablesQuery: "SELECT t.table_name FROM all_tables t WHERE t.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') " +
					"AND t.dropped = 'NO' AND NOT " + builtindialects.OracleViewContainer + " AND NOT " + builtindialects.OracleKeptTable,
			},
			savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT"},
		},
	}

	described := builtindialects.Descriptors()

	c := qt.New(t)
	c.Assert(described, qt.HasLen, len(want))
	for _, dialect := range described {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			expected, found := want[dialect.Name]
			c.Assert(found, qt.IsTrue)
			seeds := dialect.Seeds
			seeds.Tracker = ""
			c.Assert(dialect.Literals, qt.DeepEquals, expected.literals)
			c.Assert(dialect.ManagedData, qt.DeepEquals, expected.managedData)
			c.Assert(seeds, qt.DeepEquals, expected.seeds)
			c.Assert(dialect.Savepoint, qt.DeepEquals, expected.savepoint)
		})
	}
}

// TestDescriptors_TrackerStatements pins which engines create the seed
// tracker with a statement of their own, and what makes each one theirs. The
// rest take the portable CREATE TABLE IF NOT EXISTS, which migration/seeder
// holds; its white-box tests pin the SQL Server and Oracle statements whole.
func TestDescriptors_TrackerStatements(t *testing.T) {
	want := map[string]string{
		platform.ClickHouse: "ENGINE = MergeTree ORDER BY seed_path",
		platform.SQLServer:  "IF OBJECT_ID(N'{{table_text}}', N'U') IS NULL",
		platform.Oracle:     "IF SQLCODE != -955 THEN",
	}
	for _, dialect := range builtindialects.Descriptors() {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dialect.Seeds.Tracker, qt.Contains, want[dialect.Name])
			c.Assert(dialect.Seeds.Tracker == "", qt.Equals, want[dialect.Name] == "")
		})
	}
}

// TestDescriptors_Carriers pins the statements of each engine that run another
// one they hold. An engine left out of the table has none.
func TestDescriptors_Carriers(t *testing.T) {
	postgres := []string{descriptor.CarrierExplainAnalyze, descriptor.CarrierPrepareAs}
	want := map[string][]string{
		platform.Postgres:    postgres,
		platform.YugabyteDB:  postgres,
		platform.CockroachDB: postgres,
		platform.MySQL:       {descriptor.CarrierExplainAnalyze, descriptor.CarrierPrepareFrom},
		platform.MariaDB: {
			descriptor.CarrierAnalyze, descriptor.CarrierPrepareFrom, descriptor.CarrierExecuteImmediate,
			descriptor.CarrierSetStatement, descriptor.CarrierCompound,
		},
		platform.ClickHouse: {descriptor.CarrierParallelWith},
		platform.Oracle:     {descriptor.CarrierPLSQLBlock},
	}
	for _, dialect := range builtindialects.Descriptors() {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dialect.Grammar.Forms.Carriers, qt.DeepEquals, want[dialect.Name])
		})
	}
}
