package builtindialects_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// TestDescriptors_ConversionAgreesWithTheRetiredSwitches pins each built-in
// engine's Conversion section against the answers of the switches the schema
// readers and converters kept before they read the descriptor: the MySQL
// family's property shortcuts, INT foreign keys, row format and constraint
// comments; ClickHouse's owned row policies; the PostgreSQL family's owned
// sequences, implicit routine grants, index methods, row-level security, PUBLIC
// policies and identity imports; and YDB's database-root paths and index
// methods. The rows are keyed by the constants those switches compared with,
// so a descriptor that drifts from the switch it replaced fails here by name.
// No switch preceded PortableTypes, and
// TestDescriptors_PortableTypesLeaveOutWhatTheEngineLacks reads them. None
// preceded CurrentTimeWords and DefaultOnUpdate either; the first are the words
// Liquibase 5.0.4 leaves without quotes, and only the MySQL family has a column's
// ON UPDATE.
func TestDescriptors_ConversionAgreesWithTheRetiredSwitches(t *testing.T) {
	// The PostgreSQL family and Oracle name a sequence in GRANT as they name
	// a table, measured on PostgreSQL 19, CockroachDB v26.4.1, YugabyteDB
	// 2026.1.2 and Oracle 23.26.3. No switch preceded it.
	postgresFamily := descriptor.Conversion{
		PrimaryKeyNames:           true,
		OwnedSequences:            true,
		SequenceGrantsByName:      true,
		ImplicitRoutineGrants:     true,
		IndexTypeIsMethod:         true,
		RowLevelSecurity:          true,
		EmptyPolicyRolesArePublic: true,
		AutoIncrementIdentity:     true,
	}
	// PostgreSQL, YugabyteDB and CockroachDB state the schema every database
	// is created with, measured on PostgreSQL 18.6, on YugabyteDB 2026.1.2,
	// which holds what PostgreSQL does, and on CockroachDB v25.4 and v26.4.2,
	// which gives PUBLIC CREATE as well and no comment.
	postgres := postgresFamily
	postgres.ConstraintComments = true
	postgres.DefaultSchemaUsage = true
	postgres.DefaultSchemaComment = "standard public schema"
	cockroach := postgresFamily
	cockroach.DefaultSchemaUsage = true
	cockroach.DefaultSchemaCreate = true
	// YugabyteDB installs extensions of its own in every database: measured
	// on 2024.2.9.1, which installs pg_stat_statements, and 2026.1.2, which
	// installs postgres_fdw as well.
	yugabyte := postgres
	yugabyte.ConstraintComments = false
	yugabyte.ServerExtensions = []string{"pg_stat_statements", "postgres_fdw"}
	mysqlFamily := descriptor.Conversion{
		PropertyShortcuts:    true,
		SerialForeignKeyType: "INT",
		RowFormatProperty:    true,
		ConstraintComments:   true,
		DefaultOnUpdate:      true,
	}
	want := map[string]descriptor.Conversion{
		platform.Postgres:    postgres,
		platform.CockroachDB: cockroach,
		platform.YugabyteDB:  yugabyte,
		platform.MySQL:       mysqlFamily,
		platform.MariaDB:     mysqlFamily,
		platform.ClickHouse:  {RowPolicyOwned: true},
		platform.SQLite:      {CurrentTimeWords: []string{"CURRENT_TIMESTAMP"}},
		platform.SQLServer:   {PrimaryKeyNames: true, TinyIntUnsigned: true},
		platform.Oracle: {
			PrimaryKeyNames:      true,
			SequenceGrantsByName: true,
			CurrentTimeWords:     []string{"CURRENT_TIMESTAMP", "SYSDATE", "SYSTIMESTAMP"},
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
			conversion := dialect.Conversion
			conversion.PortableTypes = nil
			c.Assert(conversion, qt.DeepEquals, expected)
		})
	}
}

// TestDescriptors_RowLevelSecurityStartsWithPostgres pins the order the
// row-level security reader takes its identifier rules from: the first
// registered dialect that holds the model is PostgreSQL, whose default
// schema is public.
func TestDescriptors_RowLevelSecurityStartsWithPostgres(t *testing.T) {
	c := qt.New(t)
	described := builtindialects.Descriptors()

	first := slices.IndexFunc(described, func(dialect descriptor.Dialect) bool {
		return dialect.Conversion.RowLevelSecurity
	})

	c.Assert(first, qt.Not(qt.Equals), -1)
	c.Assert(described[first].Name, qt.Equals, platform.Postgres)
}
