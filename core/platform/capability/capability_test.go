package capability_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/capabilityline"
)

// The version strings below are what four servers answer about themselves.
// They are literals rather than a shared fixture because BannerPlatform's whole
// job is reading these bytes: a helper that produced them would be a second
// spelling of the thing under test.
const (
	// sqlServer2025Banner is @@VERSION from a live
	// mcr.microsoft.com/mssql/server:2025-latest container, the same bytes
	// capability_internal_test.go pins (an external test package cannot read
	// that file's unexported const). The marketing year in front of the product
	// version is why this banner needs a product token at all: the shared
	// parser reads it as major 2025.
	sqlServer2025Banner = "Microsoft SQL Server 2025 (RTM-CU7) (KB5096981) - 17.0.4065.4 (X64) \n" +
		"\tJul  8 2026 23:26:08 \n" +
		"\tCopyright (C) 2025 Microsoft Corporation\n" +
		"\tEnterprise Developer Edition (64-bit) on Linux (Ubuntu 24.04.4 LTS) <X64>"

	// sqlServer2022Banner is the shorter shape this file already resolves in
	// TestResolveServerVersion, kept here so both are read by one table.
	sqlServer2022Banner = "Microsoft SQL Server 2022 (RTM-CU12) - 16.0.4115.5"

	// clickHouseVersionFull is system.build_options VERSION_FULL, measured on
	// clickhouse/clickhouse-server:26.7. It is the ClickHouse surface that
	// names the product: SELECT version() answers a bare "26.7.3.19".
	clickHouseVersionFull = "ClickHouse 26.7.3.19"

	// clickHouseBinaryBanner is `clickhouse-server --version` from the same
	// container — the string an operator is most likely to paste, since the
	// in-band one carries no name.
	clickHouseBinaryBanner = "ClickHouse server version 26.7.3.19 (official build)."

	// mySQLClientBannerOnMariaDB is what `mysql --version` prints on a MariaDB
	// installation. It is the reason "mysql" is not a product token: the client
	// name is shared, and the server it names here is MariaDB.
	mySQLClientBannerOnMariaDB = "mysql  Ver 15.1 Distrib 10.11.6-MariaDB, for debian-linux-gnu (x86_64)"
)

func TestCapabilities_Has_NilSafe(t *testing.T) {
	c := qt.New(t)

	var caps capability.Capabilities
	c.Assert(caps.Has(capability.DropConstraintIfExists), qt.IsFalse)
	c.Assert(caps.Validate(), qt.IsNil)
}

func TestCapabilities_Has(t *testing.T) {
	c := qt.New(t)

	caps := capability.Of(map[capability.Capability]bool{
		capability.DropConstraintGeneric: true,
		capability.DropIndexIfExists:     false,
	})
	c.Assert(caps.Has(capability.DropConstraintGeneric), qt.IsTrue)
	c.Assert(caps.Has(capability.DropIndexIfExists), qt.IsFalse, qt.Commentf("present-but-disabled must read as absent"))
	c.Assert(caps.Has(capability.RowLevelSecurity), qt.IsFalse, qt.Commentf("missing key must read as absent"))
}

func TestCapabilities_Validate_UnknownKey(t *testing.T) {
	c := qt.New(t)

	caps := capability.Of(map[capability.Capability]bool{"definately_a_typo": true})
	c.Assert(caps.Validate(), qt.ErrorMatches, `unknown capability "definately_a_typo"`)

	// Disabled unknown keys are rejected too: a typo must never validate.
	caps = capability.Of(map[capability.Capability]bool{"another_typo": false})
	c.Assert(caps.Validate(), qt.ErrorMatches, `unknown capability "another_typo"`)
}

func TestCapabilities_Validate_RequiresEdge(t *testing.T) {
	c := qt.New(t)

	// IF EXISTS on a statement the target does not have is a contradiction.
	caps := capability.Of(map[capability.Capability]bool{
		capability.DropConstraintIfExists: true,
		capability.DropConstraintGeneric:  false,
	})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capability "drop_constraint_if_exists" requires "drop_constraint_generic", which is not enabled`)

	// A missing (rather than disabled) requirement is equally invalid.
	caps = capability.Of(map[capability.Capability]bool{capability.DropConstraintIfExists: true})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capability "drop_constraint_if_exists" requires "drop_constraint_generic", which is not enabled`)

	// Satisfying the edge fixes the set.
	caps = capability.Of(map[capability.Capability]bool{
		capability.DropConstraintIfExists: true,
		capability.DropConstraintGeneric:  true,
	})
	c.Assert(caps.Validate(), qt.IsNil)

	// DROP CHECK presupposes enforced CHECK constraints.
	caps = capability.Of(map[capability.Capability]bool{capability.DropCheckClause: true})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capability "drop_check_clause" requires "check_constraints_enforced", which is not enabled`)

	// A materialized view is a view whose result is stored, so a target that
	// has no views cannot have one (stokaro/ptah#929).
	caps = capability.Of(map[capability.Capability]bool{capability.MaterializedViews: true})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capability "materialized_views" requires "views", which is not enabled`)
	caps = capability.Of(map[capability.Capability]bool{capability.MaterializedViews: true, capability.Views: true})
	c.Assert(caps.Validate(), qt.IsNil)

	// Replace syntax for a statement the target does not have is the same
	// contradiction as IF EXISTS above.
	caps = capability.Of(map[capability.Capability]bool{capability.CreateOrReplaceTrigger: true})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capability "create_or_replace_trigger" requires "triggers", which is not enabled`)
	caps = capability.Of(map[capability.Capability]bool{capability.CreateOrReplaceTrigger: true, capability.Triggers: true})
	c.Assert(caps.Validate(), qt.IsNil)
}

func TestCapabilities_Validate_MutexGroup(t *testing.T) {
	c := qt.New(t)

	caps := capability.Of(map[capability.Capability]bool{
		capability.EnumInlineColumn: true,
		capability.EnumCustomType:   true,
	})
	c.Assert(caps.Validate(), qt.ErrorMatches,
		`capabilities enum_inline_column and enum_custom_type are mutually exclusive`)

	// One of the two (or neither) is fine.
	c.Assert(capability.Of(map[capability.Capability]bool{capability.EnumInlineColumn: true}).Validate(), qt.IsNil)
	c.Assert(capability.Of(map[capability.Capability]bool{capability.EnumCustomType: true}).Validate(), qt.IsNil)
	c.Assert(capability.Capabilities{}.Validate(), qt.IsNil)
}

func TestCapabilities_Validate_ForeignKeyReferencePolicy(t *testing.T) {
	c := qt.New(t)

	c.Assert(capability.Of(map[capability.Capability]bool{
		capability.ForeignKeys: true,
	}).Validate(), qt.ErrorMatches,
		`capability "foreign_keys" requires exactly one foreign-key reference policy`)

	c.Assert(capability.Of(map[capability.Capability]bool{
		capability.ForeignKeys:                        true,
		capability.ForeignKeysRequireUniqueReference:  true,
		capability.ForeignKeysRequireIndexedReference: true,
	}).Validate(), qt.ErrorMatches,
		`capabilities foreign_keys_require_unique_reference and foreign_keys_require_indexed_reference are mutually exclusive`)

	c.Assert(capability.Of(map[capability.Capability]bool{
		capability.ForeignKeys:                        true,
		capability.ForeignKeysRequireIndexedReference: true,
	}).Validate(), qt.IsNil)
}

func TestPresets_AllValid_AndCoverEveryRegisteredCapability(t *testing.T) {
	c := qt.New(t)

	presets := map[string]capability.Capabilities{
		"MySQL84":        capability.MySQL84(),
		"MySQL8019":      capability.MySQL8019(),
		"MySQL8016":      capability.MySQL8016(),
		"MySQLLegacy":    capability.MySQLLegacy(),
		"MariaDB1011":    capability.MariaDB1011(),
		"MariaDB121":     capability.MariaDB121(),
		"MariaDBLegacy":  capability.MariaDBLegacy(),
		"Postgres17":     capability.Postgres17(),
		"Postgres18":     capability.Postgres18(),
		"Postgres15":     capability.Postgres15(),
		"Postgres16":     capability.Postgres16(),
		"Postgres12":     capability.Postgres12(),
		"Postgres11":     capability.Postgres11(),
		"Postgres13":     capability.Postgres13(),
		"ClickHouse24":   capability.ClickHouse24(),
		"ClickHouse2510": capability.ClickHouse2510(),
		"ClickHouse266":  capability.ClickHouse266(),
		"SQLite3":        capability.SQLite3(),
		"CockroachDB23":  capability.CockroachDB23(),
		"CockroachDB243": capability.CockroachDB243(),
		"CockroachDB25":  capability.CockroachDB25(),
		"CockroachDB26":  capability.CockroachDB26(),
		"CockroachDB263": capability.CockroachDB263(),
		"CockroachDB264": capability.CockroachDB264(),
		"YugabyteDB25":   capability.YugabyteDB25(),
		"SQLServer2022":  capability.SQLServer2022(),
	}
	for name, preset := range presets {
		c.Assert(preset.Validate(), qt.IsNil, qt.Commentf("preset %s must validate", name))
		// Presets enumerate every registered capability explicitly, so the
		// docs matrix and the code never drift silently.
		for _, key := range capability.All() {
			present := preset.Established(key)
			c.Assert(present, qt.IsTrue, qt.Commentf("preset %s is missing registry key %q", name, key))
		}
		c.Assert(preset.Len(), qt.Equals, len(capability.All()), qt.Commentf("preset %s carries an extra key", name))
	}
}

func TestPresets_KeyDifferences(t *testing.T) {
	c := qt.New(t)

	// The MySQL family never gets IF EXISTS guards; MariaDB does.
	c.Assert(capability.MySQL84().Has(capability.DropConstraintIfExists), qt.IsFalse)
	c.Assert(capability.MySQL84().Has(capability.DropIndexIfExists), qt.IsFalse)
	c.Assert(capability.MySQL84().Has(capability.ForeignKeysRequireUniqueReference), qt.IsTrue)
	c.Assert(capability.MySQL8019().Has(capability.ForeignKeysRequireUniqueReference), qt.IsFalse)
	c.Assert(capability.MySQL8019().Has(capability.ForeignKeysRequireIndexedReference), qt.IsTrue)
	c.Assert(capability.MariaDB1011().Has(capability.DropConstraintIfExists), qt.IsTrue)
	c.Assert(capability.MariaDB1011().Has(capability.DropIndexIfExists), qt.IsTrue)
	c.Assert(capability.MariaDB1011().Has(capability.ForeignKeysRequireUniqueReference), qt.IsFalse)
	c.Assert(capability.MariaDB1011().Has(capability.ForeignKeysRequireIndexedReference), qt.IsTrue)

	// Version ladder within MySQL.
	c.Assert(capability.MySQL84().Has(capability.DropConstraintGeneric), qt.IsTrue)
	c.Assert(capability.MySQL8016().Has(capability.DropConstraintGeneric), qt.IsFalse)
	c.Assert(capability.MySQL8016().Has(capability.CheckConstraintsEnforced), qt.IsTrue)
	c.Assert(capability.Postgres13().Has(capability.IndexIncludeSPGiST), qt.IsFalse)
	c.Assert(capability.Postgres16().Has(capability.IndexIncludeSPGiST), qt.IsTrue)
	c.Assert(capability.MySQLLegacy().Has(capability.CheckConstraintsEnforced), qt.IsFalse)

	// Postgres version presets gate CREATE OR REPLACE TRIGGER and SP-GiST
	// INCLUDE (PG 14+), plus generated-column SET EXPRESSION (PG 17+).
	c.Assert(capability.Postgres17().Has(capability.AlterGeneratedColumnExpression), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.AlterGeneratedColumnExpression), qt.IsFalse)
	c.Assert(capability.Postgres16().Has(capability.CreateOrReplaceTrigger), qt.IsTrue)
	c.Assert(capability.Postgres13().Has(capability.CreateOrReplaceTrigger), qt.IsFalse)
	c.Assert(capability.Postgres13().Has(capability.AlterGeneratedColumnExpression), qt.IsFalse)
	c.Assert(capability.Postgres13().Has(capability.CreateIndexConcurrently), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.RoleManagement), qt.IsTrue)

	// Enum modeling is mutually exclusive and dialect-appropriate.
	c.Assert(capability.MySQL84().Has(capability.EnumInlineColumn), qt.IsTrue)
	c.Assert(capability.MySQL84().Has(capability.EnumCustomType), qt.IsFalse)
	// MySQL and MariaDB joined once the read half existed: a role is a row in
	// mysql.user, marked account_locked with an expired password on MySQL 8.4
	// and carrying is_role on MariaDB 11.8 (stokaro/ptah#1762).
	c.Assert(capability.MySQL84().Has(capability.RoleManagement), qt.IsTrue)
	c.Assert(capability.MariaDB1011().Has(capability.RoleManagement), qt.IsTrue)
	// SQLite is the control on that move: it has no roles at all, so a change
	// that turned the key on family-wide rather than for the two engines that
	// have them reddens here.
	c.Assert(capability.SQLite3().Has(capability.RoleManagement), qt.IsFalse)
	// ClickHouse has named roles and GRANT/REVOKE, measured live on 24.10 and
	// 26.7, and no role attributes at all. The key names the first pair and
	// never the second, which is why an engine with neither LOGIN nor a
	// password still carries it.
	c.Assert(capability.ClickHouse24().Has(capability.RoleManagement), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.EnumCustomType), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.EnumInlineColumn), qt.IsFalse)

	// DROP CHECK is a MySQL-only spelling (MariaDB rejects it — verified
	// live), present exactly in the enforcing MySQL windows.
	c.Assert(capability.MySQL84().Has(capability.DropCheckClause), qt.IsTrue)
	c.Assert(capability.MySQL8016().Has(capability.DropCheckClause), qt.IsTrue)
	c.Assert(capability.MySQLLegacy().Has(capability.DropCheckClause), qt.IsFalse)
	c.Assert(capability.MariaDB1011().Has(capability.DropCheckClause), qt.IsFalse)
	c.Assert(capability.Postgres16().Has(capability.DropCheckClause), qt.IsFalse)

	// The legacy MariaDB floor drops every modern guarantee.
	legacy := capability.MariaDBLegacy()
	c.Assert(legacy.Has(capability.DropConstraintGeneric), qt.IsFalse)
	c.Assert(legacy.Has(capability.DropConstraintIfExists), qt.IsFalse)
	c.Assert(legacy.Has(capability.DropIndexIfExists), qt.IsFalse)
	c.Assert(legacy.Has(capability.CheckConstraintsEnforced), qt.IsFalse)
	c.Assert(legacy.Has(capability.EnumInlineColumn), qt.IsTrue)

	// Distributed-SQL targets share the PostgreSQL family but not every
	// PostgreSQL feature.
	cockroach := capability.CockroachDB23()
	c.Assert(cockroach.Has(capability.EnumCustomType), qt.IsTrue)
	c.Assert(cockroach.Has(capability.ForeignKeys), qt.IsTrue)
	c.Assert(cockroach.Has(capability.CreateIndexConcurrently), qt.IsFalse)
	c.Assert(cockroach.Has(capability.IndexIncludeSPGiST), qt.IsFalse)
	c.Assert(cockroach.Has(capability.XMLType), qt.IsFalse)
	c.Assert(cockroach.Has(capability.AdvisoryLocks), qt.IsFalse)
	c.Assert(cockroach.Has(capability.RoleManagement), qt.IsTrue)
	c.Assert(cockroach.Has(capability.RowLevelSecurity), qt.IsTrue)
	c.Assert(cockroach.Has(capability.Sequences), qt.IsTrue)

	yugabyte := capability.YugabyteDB25()
	c.Assert(yugabyte.Has(capability.EnumCustomType), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.ForeignKeys), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.CreateIndexConcurrently), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.DropIndexConcurrently), qt.IsFalse)
	c.Assert(yugabyte.Has(capability.IndexIncludeSPGiST), qt.IsFalse)
	c.Assert(yugabyte.Has(capability.RoleManagement), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.RowLevelSecurity), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.Sequences), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.AdvisoryLocks), qt.IsTrue)

	// Object kinds (stokaro/ptah#929 item 5). Every row below was measured
	// against a live server of that engine.
	c.Assert(capability.Postgres16().Has(capability.Views), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.MaterializedViews), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.Functions), qt.IsTrue)
	c.Assert(capability.Postgres16().Has(capability.Triggers), qt.IsTrue)
	c.Assert(cockroach.Has(capability.MaterializedViews), qt.IsTrue)
	c.Assert(cockroach.Has(capability.Triggers), qt.IsFalse)
	c.Assert(capability.CockroachDB243().Has(capability.Triggers), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.MaterializedViews), qt.IsTrue)
	c.Assert(yugabyte.Has(capability.Triggers), qt.IsTrue)

	// Outside the PostgreSQL family most of these keys record the engine rather
	// than gating an emission yet. MySQL accepts CREATE MATERIALIZED VIEW and
	// then recomputes the result on every read, so the key that names a STORED
	// result is off for it just as it is for MariaDB, which refuses the
	// statement outright.
	//
	// ClickHouse is the exception: MaterializedViews is on there because a path
	// emits, reads back and plans the object, not because the engine has the
	// feature. See the ClickHouse24 preset's own comment for the live
	// measurements, and stokaro/ptah#1462.
	c.Assert(capability.MySQL84().Has(capability.Views), qt.IsTrue)
	c.Assert(capability.MySQL84().Has(capability.MaterializedViews), qt.IsFalse)
	c.Assert(capability.MariaDB1011().Has(capability.MaterializedViews), qt.IsFalse)
	c.Assert(capability.MariaDB1011().Has(capability.Triggers), qt.IsTrue)
	c.Assert(capability.SQLite3().Has(capability.Triggers), qt.IsTrue)
	c.Assert(capability.SQLite3().Has(capability.Functions), qt.IsFalse)
	c.Assert(capability.ClickHouse24().Has(capability.MaterializedViews), qt.IsTrue)
	c.Assert(capability.ClickHouse24().Has(capability.Triggers), qt.IsFalse)
	c.Assert(capability.ClickHouse24().Has(capability.Functions), qt.IsFalse)

	sqlServer := capability.SQLServer2022()
	c.Assert(sqlServer.Has(capability.Views), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.MaterializedViews), qt.IsFalse)
	// The engine hosts scalar functions; Ptah has no SQL Server path that reads
	// one back, and the key names the generator rather than the engine. See the
	// preset's own comment for the measurement (stokaro/ptah#929).
	// Functions moved once the read half existed: INFORMATION_SCHEMA.PARAMETERS
	// publishes the signature as rows, so no T-SQL header parser was needed
	// (stokaro/ptah#1720).
	c.Assert(sqlServer.Has(capability.Functions), qt.IsTrue)
	// ClickHouse is the control on that move, as it is for row-level security:
	// a change that turned the key on family-wide rather than for this one
	// preset reddens here.
	c.Assert(capability.ClickHouse24().Has(capability.Functions), qt.IsFalse)
	c.Assert(sqlServer.Has(capability.Triggers), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.DropConstraintGeneric), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.CheckConstraintsEnforced), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.ForeignKeys), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.CreateOrReplaceTrigger), qt.IsTrue)
	// Sequences is the one key on this preset that moved from false to true,
	// and it moved because the three halves it names -- render, read back,
	// plan -- now all exist for this target (stokaro/ptah#1626).
	c.Assert(sqlServer.Has(capability.Sequences), qt.IsTrue)
	c.Assert(sqlServer.Has(capability.EnumInlineColumn), qt.IsFalse)
	c.Assert(sqlServer.Has(capability.EnumCustomType), qt.IsFalse)
	// RowLevelSecurity moved for the same reason Sequences did, and the same
	// three halves back it: a SECURITY POLICY is rendered, read out of
	// sys.security_policies joined to sys.security_predicates, and planned
	// (stokaro/ptah#1699).
	c.Assert(sqlServer.Has(capability.RowLevelSecurity), qt.IsTrue)
	// ClickHouse joined on its own evidence (stokaro/ptah#1736): CREATE, ALTER
	// and DROP ROW POLICY are rendered, system.row_policies is read back, and
	// the planner plans them.
	c.Assert(capability.ClickHouse24().Has(capability.RowLevelSecurity), qt.IsTrue)
	// The control that kept a family-wide flip from passing unnoticed moves
	// with it rather than leaving: MySQL and SQLite have no row-level security
	// at all, so a change that turned the key on for everything reddens here.
	c.Assert(capability.MySQL84().Has(capability.RowLevelSecurity), qt.IsFalse)
	c.Assert(capability.SQLite3().Has(capability.RowLevelSecurity), qt.IsFalse)
}

func TestCapabilities_With_DoesNotMutateReceiver(t *testing.T) {
	c := qt.New(t)

	base := capability.MariaDB1011()
	derived := base.With(capability.DropIndexIfExists, false)

	c.Assert(base.Has(capability.DropIndexIfExists), qt.IsTrue, qt.Commentf("receiver must stay untouched"))
	c.Assert(derived.Has(capability.DropIndexIfExists), qt.IsFalse)
	c.Assert(derived.Validate(), qt.IsNil)

	// With on the zero set makes a set.
	var empty capability.Capabilities
	derived = empty.With(capability.DropConstraintGeneric, true)
	c.Assert(derived.Has(capability.DropConstraintGeneric), qt.IsTrue)
	c.Assert(empty.Has(capability.DropConstraintGeneric), qt.IsFalse)
}

// TestCapabilities_ZeroSetAnswersNothing pins the zero set as the empty one:
// it answers no key, and no key is enabled.
func TestCapabilities_ZeroSetAnswersNothing(t *testing.T) {
	c := qt.New(t)

	var zero capability.Capabilities

	c.Assert(zero.Len(), qt.Equals, 0)
	c.Assert(zero.Established(capability.DropIndexIfExists), qt.IsFalse)
	c.Assert(zero.Has(capability.DropIndexIfExists), qt.IsFalse)
	c.Assert(zero.Equal(capability.Of(make(map[capability.Capability]bool))), qt.IsTrue)
}

func TestDefaultDialects(t *testing.T) {
	c := qt.New(t)

	dialects := capability.DefaultDialects()
	c.Assert(dialects, qt.Not(qt.HasLen), 0)
	c.Assert(slices.IsSorted(dialects), qt.IsTrue)

	for _, dialect := range dialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(capability.ForDialect(dialect).Len(), qt.Not(qt.Equals), 0)
			c.Assert(capability.ForDialect(dialect).Validate(), qt.IsNil)
		})
	}

	dialects[0] = "mutated"
	c.Assert(capability.ForDialect("mutated").Len(), qt.Equals, 0)
	c.Assert(slices.IsSorted(capability.DefaultDialects()), qt.IsTrue)
}

func TestForDialect(t *testing.T) {
	c := qt.New(t)

	c.Assert(capability.ForDialect("mysql").Has(capability.DropConstraintIfExists), qt.IsFalse)
	c.Assert(capability.ForDialect("mariadb").Has(capability.DropConstraintIfExists), qt.IsTrue)
	c.Assert(capability.ForDialect("postgres").Has(capability.CreateIndexConcurrently), qt.IsTrue)
	c.Assert(capability.ForDialect("postgres").Has(capability.AlterGeneratedColumnExpression), qt.IsTrue)
	// Dialect aliases go through platform.NormalizeDialect.
	c.Assert(capability.ForDialect("postgresql").Has(capability.EnumCustomType), qt.IsTrue)
	c.Assert(capability.ForDialect("pgx").Has(capability.EnumCustomType), qt.IsTrue)
	c.Assert(capability.ForDialect("ch").Has(capability.EnumInlineColumn), qt.IsTrue)
	c.Assert(capability.ForDialect("sqlite3").Has(capability.CheckConstraintsEnforced), qt.IsTrue)
	c.Assert(capability.ForDialect("sqlite").Has(capability.ForeignKeys), qt.IsTrue)
	c.Assert(capability.ForDialect("sqlite").Has(capability.EnumInlineColumn), qt.IsFalse)
	c.Assert(capability.ForDialect("sqlite").Has(capability.EnumCustomType), qt.IsFalse)
	c.Assert(capability.ForDialect("crdb").Has(capability.CreateIndexConcurrently), qt.IsFalse)
	c.Assert(capability.ForDialect("yugabyte").Has(capability.CreateIndexConcurrently), qt.IsTrue)
	c.Assert(capability.ForDialect("mssql").Has(capability.CreateOrReplaceTrigger), qt.IsTrue)
	c.Assert(capability.ForDialect("sql-server").Has(capability.ForeignKeys), qt.IsTrue)
	c.Assert(capability.ForDialect("oracle").Has(capability.ObjectExistenceGuards), qt.IsTrue)
	c.Assert(capability.ForDialect("oracle").Has(capability.TransactionalDDL), qt.IsFalse)
	// Unknown dialects get the conservative zero set. The name has to be one
	// NormalizeDialect knows nothing about, which "oracle" is not; "db2" is
	// named by nothing there.
	c.Assert(capability.ForDialect("db2").Len(), qt.Equals, 0)
}

func TestForServerVersion(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		version string
		// probe capability and its expected value pin the resolved preset
		probe capability.Capability
		want  bool
	}{
		{"mysql 8.0.19+ line", "mysql", "8.0.42", capability.DropConstraintGeneric, true},
		{"mysql 8.0.42-log suffix", "mysql", "8.0.42-log", capability.DropConstraintGeneric, true},
		{"mysql 8.0 permits nonunique referenced keys", "mysql", "8.0.42", capability.ForeignKeysRequireUniqueReference, false},
		{"mysql 8.4 requires unique referenced keys", "mysql", "8.4.0", capability.ForeignKeysRequireUniqueReference, true},
		{"mysql 9.x line", "mysql", "9.7.1", capability.DropConstraintGeneric, true},
		{"mysql 9 requires unique referenced keys", "mysql", "9.7.1", capability.ForeignKeysRequireUniqueReference, true},
		{"mysql 8.1 minor above zero", "mysql", "8.1.0", capability.DropConstraintGeneric, true},
		{"mysql 8.0.19 exact boundary", "mysql", "8.0.19", capability.DropConstraintGeneric, true},
		{"mysql 8.0.18 upper edge of the DROP CHECK window", "mysql", "8.0.18", capability.DropConstraintGeneric, false},
		{"mysql 8.0.16 exact boundary", "mysql", "8.0.16", capability.CheckConstraintsEnforced, true},
		{"mysql 8.0.15 below the CHECK window", "mysql", "8.0.15", capability.CheckConstraintsEnforced, false},
		{"mysql 8.0.16 window has checks", "mysql", "8.0.17", capability.CheckConstraintsEnforced, true},
		{"mysql 8.0.16 window lacks generic drop", "mysql", "8.0.17", capability.DropConstraintGeneric, false},
		{"mysql 8.0.16 window has DROP CHECK", "mysql", "8.0.17", capability.DropCheckClause, true},
		{"mysql legacy lacks enforced checks", "mysql", "5.7.44", capability.CheckConstraintsEnforced, false},
		{"mariadb via own dialect", "mariadb", "10.11.6-MariaDB-1:10.11.6+maria~ubu2204", capability.DropConstraintIfExists, true},
		{"mariadb over mysql protocol prefix", "mysql", "5.5.5-10.11.6-MariaDB", capability.DropConstraintIfExists, true},
		{"mariadb 10.2 exact boundary", "mariadb", "10.2.44-MariaDB", capability.DropConstraintIfExists, true},
		{"mariadb 11.x line", "mariadb", "11.4.2-MariaDB", capability.DropConstraintIfExists, true},
		{"mariadb pre-10.2 degrades to the legacy floor", "mariadb", "10.1.48-MariaDB", capability.DropConstraintIfExists, false},
		{"mariadb pre-10.2 over mysql protocol prefix", "mysql", "5.5.5-10.1.48-MariaDB", capability.CheckConstraintsEnforced, false},
		{"mariadb unparseable stays on the modern preset", "mariadb", "MariaDB something", capability.DropConstraintIfExists, true},
		// The literal banner PostgreSQL 18.4 reports, so the row moves the
		// moment the resolver stops recognizing the engine the CI services run.
		{"postgres 18 banner", "postgres", "PostgreSQL 18.4 (Debian 18.4-1.pgdg13+1) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit", capability.AlterGeneratedColumnExpression, true},
		{"postgres 18 keeps concurrent index builds", "postgres", "PostgreSQL 18.4 (Debian 18.4-1.pgdg13+1) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit", capability.CreateIndexConcurrently, true},
		// Non-interference control for the row above: teaching the resolver a
		// newer engine must not widen what an older one is offered. Lowering
		// the PostgreSQL 17 boundary to reach 18 differently would redden this.
		{"postgres 15 stays below the 17 boundary", "postgres", "PostgreSQL 15.13 (Debian 15.13-1.pgdg120+1)", capability.AlterGeneratedColumnExpression, false},
		{"postgres 17 banner", "postgres", "PostgreSQL 17.5", capability.AlterGeneratedColumnExpression, true},
		{"postgres 16 banner", "postgres", "PostgreSQL 16.3 (Debian 16.3-1.pgdg120+1)", capability.CreateOrReplaceTrigger, true},
		{"postgres 16 lacks generated expression alter", "postgres", "PostgreSQL 16.3", capability.AlterGeneratedColumnExpression, false},
		{"postgres 14 exact boundary", "postgres", "PostgreSQL 14.0", capability.CreateOrReplaceTrigger, true},
		{"postgres 13 plain", "postgres", "13.14", capability.CreateOrReplaceTrigger, false},
		{"postgres 13 still concurrent-capable", "postgres", "13.14", capability.CreateIndexConcurrently, true},
		{"cockroach banner disables concurrent indexes", "postgres", "CockroachDB CCL v23.2.5 (x86_64-pc-linux-gnu)", capability.CreateIndexConcurrently, false},
		{"cockroach banner disables XML", "postgres", "CockroachDB CCL v23.2.5 (x86_64-pc-linux-gnu)", capability.XMLType, false},
		{"yugabytedb banner keeps concurrent indexes", "postgres", "PostgreSQL 11.2-YB-2.25.1.0-b0 on x86_64-pc-linux-gnu, compiled by clang", capability.CreateIndexConcurrently, true},
		// The banners the servers reported where pg_get_triggerdef was asked
		// for (stokaro/ptah#3707): absent on 25.4, present from 26.2 and on
		// every YugabyteDB line.
		{"cockroach 25.4 has no trigger definitions", "postgres", "CockroachDB CCL v25.4.16 (x86_64-pc-linux-gnu, built 2026/09/02 15:29:39, go1.23.12 X:nocoverageredesign)", capability.CatalogTriggerDefinitions, false},
		{"cockroach 26.2 has trigger definitions", "postgres", "CockroachDB CCL v26.2.7 (x86_64-pc-linux-gnu, built 2026/09/21 19:51:39, go1.25.13)", capability.CatalogTriggerDefinitions, true},
		{"cockroach 26.3 has trigger definitions", "postgres", "CockroachDB CCL v26.3.1 (x86_64-pc-linux-gnu, built 2026/08/24 17:36:57, go1.26.6)", capability.CatalogTriggerDefinitions, true},
		{"yugabytedb 2024.2 has trigger definitions", "yugabytedb", "PostgreSQL 11.2-YB-2024.2.10.0-b0 on x86_64-pc-linux-gnu, compiled by clang version 17.0.6", capability.CatalogTriggerDefinitions, true},
		{"postgres 18 has trigger definitions", "postgres", "PostgreSQL 18.6 (Debian 18.6-1.pgdg13+2) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit", capability.CatalogTriggerDefinitions, true},
		{"unparseable falls back to dialect default", "mysql", "who knows", capability.DropConstraintGeneric, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ForServerVersion(tt.dialect, tt.version)
			c.Assert(caps.Validate(), qt.IsNil)
			c.Assert(caps.Has(tt.probe), qt.Equals, tt.want,
				qt.Commentf("dialect=%s version=%q probe=%s", tt.dialect, tt.version, tt.probe))
		})
	}
}

func TestForServerVersionResultReportsFallback(t *testing.T) {
	c := qt.New(t)

	caps, versionSpecific := capability.ForServerVersionResult("mysql", "8.0.17")
	c.Assert(versionSpecific, qt.IsFalse)
	c.Assert(caps.Has(capability.DropCheckClause), qt.IsTrue)
	c.Assert(caps.Has(capability.DropConstraintGeneric), qt.IsFalse)

	caps, versionSpecific = capability.ForServerVersionResult("mysql", "who knows")
	c.Assert(versionSpecific, qt.IsFalse)
	c.Assert(caps.Has(capability.DropConstraintGeneric), qt.IsTrue)

	caps, versionSpecific = capability.ForServerVersionResult("mariadb", "MariaDB something")
	c.Assert(versionSpecific, qt.IsFalse)
	c.Assert(caps.Has(capability.DropConstraintIfExists), qt.IsTrue)
}

// TestResolveServerVersionReportsSaturation pins the version-saturation
// answer for every refined dialect: one row per (dialect, version) below the
// newest measured line, inside it, exactly at it, and above it.
//
// The "above" rows are the point of the test. Each ladder ends in an
// open-topped arm, so a server newer than anything Ptah measured still lands
// on the newest preset — which is byte-identical to ForDialect's. Those rows
// therefore assert wantVersionSpecific=false: nothing version-specific was
// selected, and saying otherwise is the silent saturation completion criterion
// 3 of issue #916 rejects. #791 (MySQL 26.x) and #108 (MariaDB 12.x) unblock
// on exactly these rows. The wantCaps column pins the preset at the same time,
// so a row cannot go green by resolving to some other set.
func TestResolveServerVersionReportsSaturation(t *testing.T) {
	tests := []struct {
		name                string
		dialect             string
		version             string
		wantCaps            capability.Capabilities
		wantVersionSpecific bool
		wantSaturated       bool
		wantNewestMeasured  string
	}{
		// MySQL: the separately numbered 26.x generation is measured on exact lines 26.7 and 26.10.
		{"mysql undeclared legacy line", "mysql", "5.7.44", capability.MySQLLegacy(), false, false, "26.10"},
		// The 8.0 patch ladder, one row per step. Each threshold is the one the
		// hand-rolled gate it replaced carried: VIEW_TABLE_USAGE at 8.0.13 and
		// SHOW_ROUTINE at 8.0.20 (stokaro/ptah#916 item 3).
		{"mysql 8.0 below the catalog step", "mysql", "8.0.12", capability.MySQL80(), false, false, "26.10"},
		{"mysql 8.0 at the catalog step", "mysql", "8.0.13", capability.MySQL8013(), false, false, "26.10"},
		{"mysql 8.0 at the check step", "mysql", "8.0.16", capability.MySQL8016(), false, false, "26.10"},
		{"mysql 8.0 at the drop-constraint step", "mysql", "8.0.19", capability.MySQL8019(), false, false, "26.10"},
		{"mysql 8.0 at the privilege step", "mysql", "8.0.20", capability.MySQL8020(), false, false, "26.10"},
		{"mysql 8.0 below the instant-position step", "mysql", "8.0.28", capability.MySQL8020(), false, false, "26.10"},
		{"mysql 8.0 at the instant-position step", "mysql", "8.0.29", capability.MySQL8029(), false, false, "26.10"},
		{"mysql undeclared 8.0 line", "mysql", "8.0.42-log", capability.MySQL8029(), false, false, "26.10"},
		{"mysql measured 8 LTS line", "mysql", "8.4.11", capability.MySQL84(), true, false, "26.10"},
		{"mysql former LTS line", "mysql", "9.7.1", capability.MySQL84(), true, false, "26.10"},
		{"mysql gap after measured 9 line", "mysql", "9.8.0", capability.MySQL84(), false, false, "26.10"},
		{"mysql undeclared generation gap", "mysql", "25.1.0", capability.MySQL84(), false, false, "26.10"},
		{"mysql sibling below measured minor", "mysql", "26.6.0", capability.MySQL84(), false, false, "26.10"},
		{"mysql on a measured line below the newest", "mysql", "26.7.0", capability.MySQL84(), true, false, "26.10"},
		{"mysql between measured minors", "mysql", "26.8.0", capability.MySQL84(), false, false, "26.10"},
		{"mysql at the newest measured line", "mysql", "26.10.0", capability.MySQL84(), true, false, "26.10"},
		{"mysql sibling above measured minor", "mysql", "26.11.0", capability.MySQL84(), false, true, "26.10"},
		{"mysql far above", "mysql", "99.0", capability.MySQL84(), false, true, "26.10"},

		// TiDB opens its version string with the MySQL release it imitates, and
		// its own version decides.
		{"tidb at the newest measured major", "mysql", "8.0.11-TiDB-v8.5.8", capability.TiDB75(), true, false, "8.x"},
		{"tidb at the oldest measured major", "mysql", "8.0.11-TiDB-v7.5.8", capability.TiDB75(), true, false, "8.x"},
		{"tidb below every measured major", "mysql", "5.7.25-TiDB-v6.5.12", capability.TiDB75(), false, false, "8.x"},
		{"tidb far above", "mysql", "8.0.11-TiDB-v99.0.0", capability.TiDB75(), false, true, "8.x"},

		// MariaDB scopes foreign key names to the table from 12.1.
		{"mariadb undeclared legacy line", "mariadb", "10.1.48-MariaDB", capability.MariaDBLegacy(), false, false, "12.3"},
		{"mariadb below the instant-position step", "mariadb", "10.3.39-MariaDB", capability.MariaDB103(), false, false, "12.3"},
		{"mariadb at the instant-position step", "mariadb", "10.4.0-MariaDB", capability.MariaDB104(), false, false, "12.3"},
		{"mariadb inside", "mariadb", "10.11.6-MariaDB", capability.MariaDB1011(), true, false, "12.3"},
		{"mariadb measured 11.4 LTS line", "mariadb", "11.4.5-MariaDB", capability.MariaDB1011(), true, false, "12.3"},
		{"mariadb gap inside major 11", "mariadb", "11.5.2-MariaDB", capability.MariaDB1011(), false, false, "12.3"},
		{"mariadb former LTS line", "mariadb", "11.8.2-MariaDB", capability.MariaDB1011(), true, false, "12.3"},
		{"mariadb sibling after measured 11 line", "mariadb", "11.9.0-MariaDB", capability.MariaDB1011(), false, false, "12.3"},
		{"mariadb sibling below measured minor", "mariadb", "12.2.0-MariaDB", capability.MariaDB121(), false, false, "12.3"},
		{"mariadb at the newest measured line", "mariadb", "12.3.0-MariaDB", capability.MariaDB121(), true, false, "12.3"},
		{"mariadb sibling above measured minor", "mariadb", "12.4.0-MariaDB", capability.MariaDB121(), false, true, "12.3"},
		{"mariadb far above", "mariadb", "99.0.0-MariaDB", capability.MariaDB121(), false, true, "12.3"},
		{
			"mariadb above over the mysql replication prefix",
			"mysql", "5.5.5-12.3.0-MariaDB", capability.MariaDB121(), true, false, "12.3",
		},

		// PostgreSQL: Postgres18 is the top preset, and 19 is the newest
		// measured line, planned as Postgres18. 17 and 18 are separate arms
		// because a live PostgreSQL 18 disagreed with Postgres17 on exactly one
		// key -- named_not_null_constraints -- and agreed on the other 45
		// decided rows (stokaro/ptah#2161).
		// 13 is the oldest measured line. A version below it is recognized and
		// never credited, and below 12 its preset has no generated column.
		{"postgres 9.6", "postgres", "9.6", capability.Postgres11(), false, false, "19.x"},
		{"postgres 11", "postgres", "PostgreSQL 11.16 (Debian 11.16-1.pgdg90+1)", capability.Postgres11(), false, false, "19.x"},
		{"postgres 12", "postgres", "PostgreSQL 12.22", capability.Postgres12(), false, false, "19.x"},
		{"postgres at the oldest measured line", "postgres", "PostgreSQL 13.0", capability.Postgres13(), true, false, "19.x"},
		{"postgres below", "postgres", "PostgreSQL 13.14 (Debian)", capability.Postgres13(), true, false, "19.x"},
		{"postgres inside", "postgres", "PostgreSQL 16.3 (Debian)", capability.Postgres16(), true, false, "19.x"},
		{"postgres former current line", "postgres", "PostgreSQL 17.5", capability.Postgres17(), true, false, "19.x"},
		{"postgres 18", "postgres", "PostgreSQL 18.4 (Debian)", capability.Postgres18(), true, false, "19.x"},
		{"postgres at the newest measured line", "postgres", "PostgreSQL 19.0 (Debian 19.0-1.pgdg13+1) on x86_64-pc-linux-gnu", capability.Postgres18(), true, false, "19.x"},
		{"postgres far above", "postgres", "PostgreSQL 99.0", capability.Postgres18(), false, true, "19.x"},

		// Controls. An unparseable version never reports saturation, and a
		// dialect with no version ladder reports neither a ceiling nor
		// saturation — refining those is the rest of issue #916.
		{"mysql unparseable", "mysql", "who knows", capability.MySQL84(), false, false, ""},
		{"mariadb unparseable", "mariadb", "MariaDB something", capability.MariaDB1011(), false, false, "12.3"},
		{"postgres empty", "postgres", "", capability.Postgres17(), false, false, ""},
		{
			"cockroachdb 26.2 selects its measured preset",
			"postgres", "CockroachDB CCL v26.2.4 (x86_64-pc-linux-gnu)", capability.CockroachDB26(), true, false, "26.4",
		},
		{
			"cockroachdb 26.1 is not claimed as its measured 26.2 sibling",
			"postgres", "CockroachDB CCL v26.1.4 (x86_64-pc-linux-gnu)", capability.CockroachDB25(), false, false, "26.4",
		},
		{
			// 26.3 stopped being a version above the ladder when it was
			// published and measured: it is the line that carries CREATE
			// DOMAIN (stokaro/ptah#1735).
			"cockroachdb 26.3 selects the line that carries CREATE DOMAIN",
			"postgres", "CockroachDB CCL v26.3.0 (x86_64-pc-linux-gnu)", capability.CockroachDB263(), true, false, "26.4",
		},
		{
			"cockroachdb 26.4 selects the measured 26.4 line",
			"postgres", "CockroachDB CCL v26.4.0 (x86_64-pc-linux-gnu)", capability.CockroachDB264(), true, false, "26.4",
		},
		{
			"cockroachdb 26.5 saturates above the measured 26.4 line",
			"postgres", "CockroachDB CCL v26.5.0 (x86_64-pc-linux-gnu)", capability.CockroachDB264(), false, true, "26.4",
		},
		{
			"cockroachdb 25.4 selects its measured preset",
			"postgres", "CockroachDB CCL v25.4.5 (x86_64-pc-linux-gnu)", capability.CockroachDB25(), true, false, "26.4",
		},
		{
			"cockroachdb 25.5 uses the conservative preset without claiming measurement",
			"postgres", "CockroachDB CCL v25.5.1 (x86_64-pc-linux-gnu)", capability.CockroachDB25(), false, false, "26.4",
		},
		// YugabyteDB gained a ladder in stokaro/ptah#916, and the number it
		// climbs is the one AFTER the "-YB-" marker: the 15.2 in front of it is
		// the PostgreSQL compatibility version.
		{
			"yugabytedb on its newest measured line",
			"postgres", "PostgreSQL 15.2-YB-2026.1.0.0-b0 on x86_64-pc-linux-gnu",
			capability.YugabyteDB25(), true, false, "2026.1",
		},
		{
			"yugabytedb below the engine swap",
			"postgres", "PostgreSQL 11.2-YB-2024.2.4.0-b0 on x86_64-pc-linux-gnu",
			capability.YugabyteDB24(), true, false, "2026.1",
		},
		{
			"yugabytedb past the newest measured line",
			"postgres", "PostgreSQL 15.12-YB-2027.1.0.0-b0 on x86_64-pc-linux-gnu",
			capability.YugabyteDB25(), false, true, "2026.1",
		},
		// The ClickHouse ladder starts at 24.11. The 25.3 line is above the
		// step and below the newest measured line, so it climbs to the upper
		// arm, is not attributable to a declared line (25.3 is not one), and is
		// not saturated either.
		// These three name the constant rather than its value, unlike the rows
		// above. `MySQL267` and `ClickHouse267` are both "26.7" today, so a
		// literal here reads as though it were the MySQL rows' answer and a
		// blind replace when one of them moves corrupts the other
		// (stokaro/ptah#2802).
		{"clickhouse between the two steps, on no declared line", "clickhouse", "25.3.1.100", capability.ClickHouse2411(), false, false, capabilityline.ClickHouse2612},
		{"clickhouse on a measured line below the newest", "clickhouse", capabilityline.ClickHouse267 + ".3.19", capability.ClickHouse266(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse on a nearer measured line below the newest", "clickhouse", capabilityline.ClickHouse268 + ".2.7", capability.ClickHouse266(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse three measured lines below the newest", "clickhouse", capabilityline.ClickHouse269 + ".1.1629", capability.ClickHouse266(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse two measured lines below the newest", "clickhouse", capabilityline.ClickHouse2610 + ".3.7", capability.ClickHouse266(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse on the line below the newest", "clickhouse", capabilityline.ClickHouse2611 + ".1.2942", capability.ClickHouse2611(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse on its newest measured line", "clickhouse", capabilityline.ClickHouse2612 + ".4.14", capability.ClickHouse2611(), true, false, capabilityline.ClickHouse2612},
		{"clickhouse past the newest measured line", "clickhouse", "27.1.1.1", capability.ClickHouse2611(), false, true, capabilityline.ClickHouse2612},
		// SQLite has a ladder for column renames at 3.25, table rename
		// reference updates at 3.26 and ALTER COLUMN ... NOT NULL at 3.53.
		// It reports VersionSpecific because a
		// version DID select an arm, and no newest measured line because the
		// matrix declares one SQLite cell and it has no container to measure
		// (stokaro/ptah#916).
		{"sqlite at the NOT NULL step", "sqlite", "3.53.0", capability.SQLite3(), true, false, ""},
		{"sqlite below the NOT NULL step", "sqlite", "3.52.9", capability.SQLite352(), true, false, ""},
		{"sqlite at the table rename step", "sqlite", "3.26.0", capability.SQLite326(), true, false, ""},
		{"sqlite at the column rename step", "sqlite", "3.25.0", capability.SQLite325(), true, false, ""},
		{"sqlite below the rename step", "sqlite", "3.24.0", capability.SQLite324(), true, false, ""},
		// SQL Server has a ladder of one arm: the three declared lines answered
		// the capability probe identically, so the version selects which line
		// an observation belongs to rather than which set it receives. The
		// number read is the one after the dash -- the marketing year in front
		// of it is what the shared parse would take (stokaro/ptah#3190).
		{
			"sqlserver on a measured line below the newest",
			"sqlserver", "Microsoft SQL Server 2022 (RTM-CU12) - 16.0.4115.5",
			capability.SQLServer2022(), true, false, capabilityline.SQLServer2025,
		},
		{
			"sqlserver on its newest measured line",
			"sqlserver", sqlServer2025Banner,
			capability.SQLServer2022(), true, false, capabilityline.SQLServer2025,
		},
		{
			"sqlserver on a line the matrix does not declare",
			"sqlserver", "Microsoft SQL Server 2016 (SP3) (KB5003279) - 13.0.6300.2 (X64)",
			capability.SQLServer2022(), false, false, capabilityline.SQLServer2025,
		},
		{
			"sqlserver past the newest measured line",
			"sqlserver", "Microsoft SQL Server 2028 (RTM) - 18.0.1000.1 (X64)",
			capability.SQLServer2022(), false, true, capabilityline.SQLServer2025,
		},
		{
			"sqlserver with no readable product version",
			"sqlserver", "Microsoft SQL Server", capability.SQLServer2022(), false, false, "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got := capability.ResolveServerVersion(tt.dialect, tt.version)

			comment := qt.Commentf("dialect=%s version=%q", tt.dialect, tt.version)
			c.Assert(got.Capabilities.Validate(), qt.IsNil, comment)
			c.Assert(got.Capabilities, qt.DeepEquals, tt.wantCaps, comment)
			c.Assert(got.VersionSpecific, qt.Equals, tt.wantVersionSpecific, comment)
			c.Assert(got.Saturated, qt.Equals, tt.wantSaturated, comment)
			c.Assert(got.NewestMeasured, qt.Equals, tt.wantNewestMeasured, comment)

			// Saturated and VersionSpecific are two readings of one fact and
			// must never both be true: a preset reached by running off the top
			// of the ladder is the dialect default, not a version-specific
			// selection.
			c.Assert(got.Saturated && got.VersionSpecific, qt.IsFalse, comment)

			// Recognized carries the same obligation from the other end, over
			// every row this table already covers: a string the resolver never
			// read cannot have selected a measured release line.
			c.Assert(got.Recognized || !got.VersionSpecific, qt.IsTrue, comment)

			// The two older entry points answer from the same resolution, so
			// the boolean ForServerVersionResult hands an existing caller is
			// the one asserted above.
			caps, versionSpecific := capability.ForServerVersionResult(tt.dialect, tt.version)
			c.Assert(caps, qt.DeepEquals, tt.wantCaps, comment)
			c.Assert(versionSpecific, qt.Equals, tt.wantVersionSpecific, comment)
			c.Assert(capability.ForServerVersion(tt.dialect, tt.version), qt.DeepEquals, tt.wantCaps, comment)
		})
	}
}

// TestForServerVersionResultDoesNotSaturateSilently is completion criterion 3
// of issue #916, transcribed:
//
//	ForServerVersionResult("mysql", "26.7.0") no longer returns a set
//	identical to ("mysql", "8.4.0"), OR it returns versionSpecific=false.
//	Same for mariadb 12.3.0 vs 10.11.6. Silently saturating while returning
//	true is what fails. #791 and #108 unblock on exactly this row.
//
// Each row below is now backed by a live capability-matrix run. An identical
// set with a true boolean is therefore a measured version-specific answer, not
// silent saturation. The separate ResolveServerVersion assertions pin the
// newest measured line and ensure a later unmeasured version still saturates.
func TestForServerVersionResultDoesNotSaturateSilently(t *testing.T) {
	tests := []struct {
		name              string
		dialect           string
		above             string
		inside            string
		wantIdenticalSet  bool
		wantAboveSpecific bool
	}{
		{"mysql 26.7.0 against 8.4.0 (#791)", "mysql", "26.7.0", "8.4.0", true, true},
		{"mariadb 12.3.0 against 10.11.6 (#108)", "mariadb", "12.3.0-MariaDB", "10.11.6-MariaDB", false, true},
		// PostgreSQL answers the criterion the other way, and more strongly:
		// the two lines do not resolve to the same set at all. A live
		// PostgreSQL 18 disagreed with Postgres17 on named_not_null_constraints
		// and agreed on every other decided row, so 18 has its own preset and
		// the question of saturating silently cannot arise here
		// (stokaro/ptah#2161).
		{"postgres 18.4 against 17.5", "postgres", "PostgreSQL 18.4", "PostgreSQL 17.5", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			comment := qt.Commentf("dialect=%s above=%q inside=%q", tt.dialect, tt.above, tt.inside)
			aboveCaps, aboveSpecific := capability.ForServerVersionResult(tt.dialect, tt.above)
			insideCaps, insideSpecific := capability.ForServerVersionResult(tt.dialect, tt.inside)

			identicalSet := aboveCaps.Equal(insideCaps)
			c.Assert(identicalSet, qt.Equals, tt.wantIdenticalSet, comment)
			c.Assert(aboveSpecific, qt.Equals, tt.wantAboveSpecific, comment)

			// The control: the version inside the measured line is what a true
			// boolean is for. Without it a resolver that answered false for
			// every input would pass the assertion above.
			c.Assert(insideSpecific, qt.IsTrue, comment)
		})
	}
}

func TestDoc(t *testing.T) {
	c := qt.New(t)

	for _, key := range capability.All() {
		c.Assert(capability.Doc(key), qt.Not(qt.Equals), "", qt.Commentf("registry entry %q must carry documentation", key))
	}
	c.Assert(capability.Doc("nope"), qt.Equals, "")
}

// TestResolveServerVersionRecognizesUsableStrings pins Recognized, the field
// that separates "this string named no server at all" from every other reason
// a resolution is not version-specific.
//
// The pairing is the point. Measured on 47e04645, an unreadable string on a
// laddered dialect and a perfectly good version on a dialect with no ladder
// answered VersionSpecific=false, Saturated=false and NewestMeasured="" alike
// — identical in all three published fields while being opposite answers to
// the only question an operator's input raises. That is why `ptah sql lint
// --dialect postgres --version not-a-version` exited 0 and reported
// "not-a-version" as the version it had applied: no field could say the
// string had been ignored.
func TestResolveServerVersionRecognizesUsableStrings(t *testing.T) {
	tests := []struct {
		name           string
		dialect        string
		version        string
		wantRecognized bool
	}{
		// The collision, one row per side.
		{"postgres unreadable string", "postgres", "not-a-version", false},
		{"sqlite good version with no ladder", "sqlite", "3.45.0", true},
		{"sqlserver good version with no ladder", "sqlserver", "16.0.4115.5", true},
		{"clickhouse good version with no ladder", "clickhouse", "25.3.1.100", true},

		// Other shapes that name no server.
		{"postgres empty string", "postgres", "", false},
		{"postgres bare word", "postgres", "latest", false},
		{"postgres dotted letters", "postgres", "v.x.y", false},
		{"mysql unreadable string", "mysql", "who knows", false},
		{"mariadb banner carrying no version", "mariadb", "MariaDB something", false},
		{"cockroachdb banner carrying no version", "postgres", "cockroachdb", false},

		// Recognized outcomes that are still not version-specific: the field
		// must not degenerate into a second spelling of VersionSpecific.
		{"postgres saturated above the ladder", "postgres", "PostgreSQL 99.0", true},
		{"mysql between measured lines", "mysql", "8.0.42-log", true},
		{"cockroachdb between measured lines", "postgres", "CockroachDB CCL v25.5.1", true},

		// Version-specific outcomes, including a dialect answered from the
		// banner without a version ever being parsed.
		{"postgres measured line", "postgres", "PostgreSQL 16.3 (Debian)", true},
		{"mysql measured line", "mysql", "8.4.11", true},
		{"mariadb measured line", "mariadb", "10.11.6-MariaDB", true},
		{"cockroachdb measured line", "postgres", "CockroachDB CCL v25.4.5", true},
		{"yugabytedb answers from the banner alone", "postgres", "PostgreSQL 15.2-YB-2026.1.0.0-b0", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got := capability.ResolveServerVersion(tt.dialect, tt.version)

			comment := qt.Commentf("dialect=%s version=%q", tt.dialect, tt.version)
			c.Assert(got.Recognized, qt.Equals, tt.wantRecognized, comment)

			// A string that was never read cannot have selected a measured
			// release line, so a caller may read Recognized on its own.
			c.Assert(got.Recognized || !got.VersionSpecific, qt.IsTrue, comment)
		})
	}
}

// TestResolveServerVersionSeparatesTheThreeFieldCollision executes the
// collision TestResolveServerVersionRecognizesUsableStrings describes, as one
// claim rather than two rows: two inputs that agree in every field published
// before Recognized existed, and disagree in the answer a caller holding
// operator input needs.
func TestResolveServerVersionSeparatesTheThreeFieldCollision(t *testing.T) {
	c := qt.New(t)

	unreadable := capability.ResolveServerVersion("postgres", "not-a-version")
	// A banner that named its product and carried no number. Every dialect
	// with a ladder reports VersionSpecific once a version selects an arm, so
	// the recognized half of this collision has to be a string the ladder
	// could not read rather than a dialect that has none.
	numberless := capability.ResolveServerVersion("sqlserver", "Microsoft SQL Server")

	c.Assert(unreadable.VersionSpecific, qt.Equals, numberless.VersionSpecific)
	c.Assert(unreadable.Saturated, qt.Equals, numberless.Saturated)
	c.Assert(unreadable.NewestMeasured, qt.Equals, numberless.NewestMeasured)

	c.Assert(unreadable.Recognized, qt.IsFalse)
	c.Assert(numberless.Recognized, qt.IsTrue)
}

// TestResolveServerVersionReportsTheDialectItAnsweredFrom pins the field that
// makes the banner precedence observable.
//
// A product banner outranks the declared dialect on purpose: MariaDB announces
// itself over the MySQL protocol and CockroachDB over the PostgreSQL one, so on
// a live connection the string is better evidence than the driver name. The
// returned Capabilities carry no record of that override, which is fine for a
// connection and a trap for two values a person typed — "mysql" plus a MariaDB
// banner is a contradiction that resolved silently before ResolvedDialect
// existed. internal/servertarget refuses that contradiction; it reads
// BannerPlatform rather than this field, because this one reports the ladder
// the preset came from and a PostgreSQL-family dialect keeps its own ladder for
// a banner naming only PostgreSQL.
func TestResolveServerVersionReportsTheDialectItAnsweredFrom(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		version  string
		resolved string
	}{
		{name: "a MariaDB banner outranks mysql", dialect: "mysql", version: "10.11.6-MariaDB", resolved: "mariadb"},
		{name: "a PostgreSQL banner outranks mysql", dialect: "mysql", version: "PostgreSQL 16.3 (Debian)", resolved: "postgres"},
		{name: "a PostgreSQL banner outranks sqlite", dialect: "sqlite", version: "PostgreSQL 16.3 (Debian)", resolved: "postgres"},
		{name: "the replication prefix outranks mysql", dialect: "mysql", version: "5.5.5-10.11.6-MariaDB", resolved: "mariadb"},
		{name: "a CockroachDB banner outranks sqlite", dialect: "sqlite", version: "CockroachDB CCL v25.4.5", resolved: "cockroachdb"},
		{name: "a YugabyteDB banner outranks postgres", dialect: "postgres", version: "PostgreSQL 15.2-YB-2026.1.0.0-b0", resolved: "yugabytedb"},
		{name: "a PostgreSQL banner agrees with postgres", dialect: "postgres", version: "PostgreSQL 16.3 (Debian)", resolved: "postgres"},
		{name: "a dotted version keeps the declared mysql", dialect: "mysql", version: "8.0.42-log", resolved: "mysql"},
		{name: "a dotted version keeps the declared mariadb", dialect: "mariadb", version: "10.11.6", resolved: "mariadb"},
		{name: "a laddered alias normalizes", dialect: "postgresql", version: "16.3", resolved: "postgres"},
		{name: "a dialect with no ladder keeps its own name", dialect: "clickhouse", version: "24.8.4.13", resolved: "clickhouse"},
		{name: "an unreadable string keeps the declared dialect", dialect: "postgres", version: "not-a-version", resolved: "postgres"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(test.dialect, test.version)

			c.Assert(resolution.ResolvedDialect, qt.Equals, test.resolved)
		})
	}
}

// TestResolveServerVersionDistributedSQLBannersOutrankThePostgresOne is the
// ordering control for the PostgreSQL branch.
//
// Two of the three product banners contain the word "postgres": CockroachDB
// speaks the PostgreSQL wire protocol, and YugabyteDB reports its engine
// version as "PostgreSQL 11.2-YB-…". If the PostgreSQL branch were checked
// first, both would resolve to a PostgreSQL preset and every live connection to those engines would be planned as
// PostgreSQL.
func TestResolveServerVersionDistributedSQLBannersOutrankThePostgresOne(t *testing.T) {
	tests := []struct {
		name     string
		version  string
		resolved string
		want     capability.Capabilities
	}{
		{
			name:     "CockroachDB speaks the PostgreSQL wire protocol",
			version:  "CockroachDB CCL v25.4.5 (x86_64-pc-linux-gnu)",
			resolved: "cockroachdb",
			want:     capability.CockroachDB25(),
		},
		{
			name:     "YugabyteDB reports a PostgreSQL engine version",
			version:  "PostgreSQL 15.2-YB-2026.1.0.0-b0",
			resolved: "yugabytedb",
			want:     capability.YugabyteDB25(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion("postgres", test.version)

			c.Assert(resolution.ResolvedDialect, qt.Equals, test.resolved)
			c.Assert(resolution.Capabilities, qt.DeepEquals, test.want)
		})
	}
}

// TestResolveServerVersionCockroachDBLadderTakesADottedVersion closes the gap
// between the two spellings of the same server.
//
// The CockroachDB ladder was reachable only through a string containing
// "cockroachdb". A dotted "25.4.5" — the documented shape on every other
// dialect — fell through to the unladdered default and received ForDialect's
// CockroachDB26, which differs from the measured CockroachDB25 preset on
// create_or_replace_trigger, drop_constraint_generic and
// drop_constraint_if_exists. It also reported NewestMeasured "" and
// VersionSpecific false, so a caller was told CockroachDB has no ladder while
// one was sitting right there.
func TestResolveServerVersionCockroachDBLadderTakesADottedVersion(t *testing.T) {
	tests := []struct {
		name     string
		dotted   string
		banner   string
		specific bool
	}{
		{
			name:     "a measured line",
			dotted:   "25.4.5",
			banner:   "CockroachDB CCL v25.4.5",
			specific: true,
		},
		{
			name:     "a line below the newest measurement",
			dotted:   "23.1.0",
			banner:   "CockroachDB CCL v23.1.0",
			specific: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			dotted := capability.ResolveServerVersion("cockroachdb", test.dotted)
			banner := capability.ResolveServerVersion("cockroachdb", test.banner)

			c.Assert(dotted.Capabilities, qt.DeepEquals, banner.Capabilities)
			c.Assert(dotted.VersionSpecific, qt.Equals, test.specific)
			c.Assert(dotted.VersionSpecific, qt.Equals, banner.VersionSpecific)
			c.Assert(dotted.NewestMeasured, qt.Equals, banner.NewestMeasured)
			c.Assert(dotted.NewestMeasured, qt.Not(qt.Equals), "")
		})
	}
}

// TestResolveServerVersionCockroachDB25IsNotTheDialectDefault is the
// non-vacuity control for the test above.
//
// If the two presets were the same set, routing the dotted form through the
// ladder would be unobservable and the test would be measuring nothing.
func TestResolveServerVersionCockroachDB25IsNotTheDialectDefault(t *testing.T) {
	c := qt.New(t)

	c.Assert(capability.ForDialect("cockroachdb"), qt.DeepEquals, capability.CockroachDB26())
	c.Assert(capability.CockroachDB25(), qt.Not(qt.DeepEquals), capability.CockroachDB26())
	c.Assert(capability.ResolveServerVersion("cockroachdb", "25.4.5").Capabilities,
		qt.DeepEquals, capability.CockroachDB25())
}

// TestBannerPlatform pins the one ordered table of product tokens, including
// the empty answer.
//
// The order is the part that can silently rot: three of the products announce
// the PostgreSQL engine in their own banner, so PostgreSQL has to be claimed
// after all three. The tokens below it name no engine but their own, so their
// position is free. A bare version names no product at all, which is what lets
// a caller holding operator input tell "8.0.42 on mysql" from "PostgreSQL 16.3
// on mysql" — and the rows that answer "" are as load-bearing as the rows that
// answer a product: they are what keeps the table from claiming servers whose
// version surface never names itself.
func TestBannerPlatform(t *testing.T) {
	tests := []struct {
		name    string
		version string
		want    string
	}{
		{name: "a CockroachDB banner", version: "CockroachDB CCL v25.4.5 (x86_64-pc-linux-gnu)", want: "cockroachdb"},
		{name: "a YugabyteDB banner names PostgreSQL first", version: "PostgreSQL 15.2-YB-2026.1.0.0-b0", want: "yugabytedb"},
		{name: "a plain PostgreSQL banner", version: "PostgreSQL 16.3 (Debian 16.3-1.pgdg120+1)", want: "postgres"},
		{name: "a MariaDB banner", version: "10.11.6-MariaDB-1:10.11.6+maria~ubu2204", want: "mariadb"},
		{name: "the MariaDB replication prefix", version: "5.5.5-10.11.6-MariaDB", want: "mariadb"},
		{name: "a SQL Server @@VERSION banner", version: sqlServer2025Banner, want: "sqlserver"},
		{name: "the SQL Server banner already in this file", version: sqlServer2022Banner, want: "sqlserver"},
		{name: "a ClickHouse VERSION_FULL row", version: clickHouseVersionFull, want: "clickhouse"},
		{name: "a ClickHouse binary banner", version: clickHouseBinaryBanner, want: "clickhouse"},
		{name: "ClickHouse SELECT version() names no product", version: "26.7.3.19", want: ""},
		{name: "a dotted version names no product", version: "8.0.42", want: ""},
		{name: "a dotted version with a suffix names no product", version: "8.0.42-log", want: ""},
		{name: "a MySQL server names no product", version: "9.7.1", want: ""},
		{name: "a SQLite server names no product", version: "3.53.0", want: ""},
		{name: "the MySQL client banner names MariaDB, not MySQL", version: mySQLClientBannerOnMariaDB, want: "mariadb"},
		{name: "an unreadable string names no product", version: "not-a-version", want: ""},
		{name: "the empty string names no product", version: "", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(capability.BannerPlatform(test.version), qt.Equals, test.want)
		})
	}
}

// TestResolveServerVersionSQLServerBannersAnswerFromTheProductTheyName pins the
// product the token table learned to read.
//
// The answer that matters is which PRODUCT the resolution claims. SQL Server
// has a ladder, of one arm, so the release line follows from the number after
// the dash once the product is settled.
//
// ClickHouse belongs in TestResolveServerVersion_ClickHouseLadder rather than
// beside it: a row asserting VersionSpecific is false cannot describe a dialect
// whose declared lines are measured, and the cross-dialect claim those rows
// carry lives there. Without these tokens both banners name nothing, and the
// shared parser spends the first number it finds on the DECLARED dialect's
// ladder: a SQL Server @@VERSION opens with its marketing year, so
// ResolveServerVersion("postgres", <banner>) answers Postgres17 and reports
// itself saturated past release line 18, for a PostgreSQL 2025 that does not
// exist.
//
// The two "on another dialect" rows are the ones with teeth. The two rows on
// each product's own dialect are the control: adding a token must not change
// the answer a matching pair already got.
// ClickHouse resolves MODIFY REFRESH dependencies from 26.6. CHECK GRANT is a statement on
// 26.7.3.19 and a syntax error on 24.10.4.191 -- measured on both live servers
// (stokaro/ptah#916) -- a table that stores the null-safe comparison takes
// rows on 25.10.7 and refuses every row on 25.9.7, and a sorting key over
// `not` reads back on 26.11.9 and fails SHOW CREATE TABLE on 26.10.23.
func TestResolveServerVersion_ClickHouseLadder(t *testing.T) {
	tests := []struct {
		name    string
		version string
		want    capability.Capabilities
	}{
		{
			name:    "the line below the first step",
			version: "24.10.4.191",
			want:    capability.ClickHouse24(),
		},
		{
			name:    "the first step itself",
			version: "24.11.1.1",
			want:    capability.ClickHouse2411(),
		},
		{
			name:    "the last release line below the second step",
			version: "25.9.1.1",
			want:    capability.ClickHouse2411(),
		},
		{
			name:    "the second step itself",
			version: "25.10.1.1",
			want:    capability.ClickHouse2510(),
		},
		{
			name:    "a line above the second step",
			version: "26.7.3.19",
			want:    capability.ClickHouse266(),
		},
		{
			name:    "MODIFY REFRESH stores a bare dependency",
			version: "26.5.7.64",
			want:    capability.ClickHouse2510(),
		},
		{
			name:    "MODIFY REFRESH resolves an unqualified dependency",
			version: "26.6.8.7",
			want:    capability.ClickHouse266(),
		},
		{
			name:    "a dependency resolves but a quoted not loses its quotes",
			version: "26.10.23.6",
			want:    capability.ClickHouse266(),
		},
		{
			name:    "a stored expression keeps a quoted not",
			version: "26.11.9.22",
			want:    capability.ClickHouse2611(),
		},
		{
			// An unreadable banner takes the LOWER arm, and that direction is
			// the safe one: the upper arms only add claims that CHECK GRANT
			// answers, where the refusal that key guards drops every object in a
			// database, and that a stored null-safe comparison takes rows.
			name:    "a banner with no version in it",
			version: "ClickHouse server (official build)",
			want:    capability.ClickHouse24(),
		},
		{
			// The banner spelling, which is what `clickhouse-client --version`
			// prints and what the probe reads.
			name:    "a banner naming the product and the version",
			version: clickHouseVersionFull,
			want:    capability.ClickHouse266(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(platform.ClickHouse, tt.version)

			c.Assert(resolution.Capabilities, qt.DeepEquals, tt.want)
			c.Assert(resolution.Capabilities.Has(capability.CheckGrantStatement),
				qt.Equals, tt.want.Has(capability.CheckGrantStatement))
			c.Assert(resolution.Capabilities.Has(capability.StoredNullSafeComparison),
				qt.Equals, tt.want.Has(capability.StoredNullSafeComparison))
			c.Assert(resolution.Capabilities.Has(capability.RefreshDependencyDatabase),
				qt.Equals, tt.want.Has(capability.RefreshDependencyDatabase))
			c.Assert(resolution.Capabilities.Has(capability.StoredQuotedNot),
				qt.Equals, tt.want.Has(capability.StoredQuotedNot))
		})
	}
}

// The claim the ClickHouse rows carried in the unladdered test, kept: a banner
// naming ClickHouse answers as ClickHouse even when the caller declared another
// dialect, and it climbs the ladder while doing so.
func TestResolveServerVersion_ClickHouseBannerOverridesTheDeclaredDialect(t *testing.T) {
	c := qt.New(t)

	resolution := capability.ResolveServerVersion(platform.MySQL, clickHouseBinaryBanner)

	c.Assert(resolution.ResolvedDialect, qt.Equals, platform.ClickHouse)
	c.Assert(resolution.Capabilities, qt.DeepEquals, capability.ClickHouse266())
}

func TestResolveServerVersionSQLServerBannersAnswerFromTheProductTheyName(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		version  string
		resolved string
		want     capability.Capabilities
	}{
		{
			name:     "a SQL Server banner on its own dialect",
			dialect:  platform.SQLServer,
			version:  sqlServer2025Banner,
			resolved: platform.SQLServer,
			want:     capability.SQLServer2022(),
		},
		{
			name:     "a SQL Server banner on postgres",
			dialect:  platform.Postgres,
			version:  sqlServer2025Banner,
			resolved: platform.SQLServer,
			want:     capability.SQLServer2022(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(test.dialect, test.version)

			c.Assert(resolution.ResolvedDialect, qt.Equals, test.resolved)
			c.Assert(resolution.Capabilities, qt.DeepEquals, test.want)
			// The banner named a server and carried a product version, so the
			// resolution belongs to the release line that version is on. The
			// number read is 17.0 and not 2025, which is the whole point of
			// claiming the banner by product first.
			c.Assert(resolution.Recognized, qt.IsTrue)
			c.Assert(resolution.VersionSpecific, qt.IsTrue)
			c.Assert(resolution.Saturated, qt.IsFalse)
			c.Assert(resolution.NewestMeasured, qt.Equals, capabilityline.SQLServer2025)
		})
	}
}

// TestResolveServerVersionUnladderedProductsAreNotTheirMismatchedDialects is
// the non-vacuity control for the two "on another dialect" rows above.
//
// If SQLServer2022 happened to equal Postgres17, or ClickHouse24 to equal
// MySQL84, those rows would pass whether or not the banner was claimed and
// would be measuring nothing.
func TestResolveServerVersionUnladderedProductsAreNotTheirMismatchedDialects(t *testing.T) {
	c := qt.New(t)

	c.Assert(capability.SQLServer2022(), qt.Not(qt.DeepEquals), capability.ForDialect(platform.Postgres))
	c.Assert(capability.ClickHouse24(), qt.Not(qt.DeepEquals), capability.ForDialect(platform.MySQL))
}

// TestResolveServerVersionUnreadableStringsAnswerFromTheDialectTheyName pins
// the invariant behind VersionResolution.ResolvedDialect.
//
// When Recognized is false nothing was read out of the string, so the preset
// that came back was chosen without consulting it — a dialect DEFAULT. It has
// to be the default of the dialect the resolution claims, or the field says one
// engine while the capabilities describe another.
//
// The PostgreSQL banner arm broke exactly that pairing. A banner naming
// PostgreSQL with no number in it is claimed for any dialect outside the
// PostgreSQL family, and the fallback returned the DECLARED dialect's preset
// while the dispatch stamped ResolvedDialect as postgres — so
// ResolveServerVersion("mysql", "PostgreSQL server") answered MySQL84() under a
// postgres label, and a caller trusting the field planned with capabilities
// from a different engine.
//
// The table is a cross product rather than a list because the defect was one
// arm out of five, and a hand-written list is how the sixth arm gets missed:
// every dialect this package has a default for is crossed with every shape of
// string that resolves nothing.
func TestResolveServerVersionUnreadableStringsAnswerFromTheDialectTheyName(t *testing.T) {
	unresolvable := []struct {
		name    string
		version string
	}{
		{name: "a PostgreSQL banner carrying no version", version: "PostgreSQL server"},
		{name: "a MariaDB banner carrying no version", version: "MariaDB"},
		{name: "a CockroachDB banner carrying no version", version: "CockroachDB CCL"},
		{name: "a string naming no server at all", version: "not-a-version"},
		{name: "the empty string", version: ""},
	}

	for _, dialect := range capability.DefaultDialects() {
		for _, test := range unresolvable {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				resolution := capability.ResolveServerVersion(dialect, test.version)

				comment := qt.Commentf("dialect=%s version=%q resolved=%s",
					dialect, test.version, resolution.ResolvedDialect)
				c.Assert(resolution.Recognized, qt.IsFalse, comment)
				c.Assert(resolution.VersionSpecific, qt.IsFalse, comment)
				c.Assert(resolution.Capabilities, qt.DeepEquals,
					capability.ForDialect(resolution.ResolvedDialect), comment)
			})
		}
	}
}

// TestResolveServerVersionUnreadablePostgresBannerNamesPostgres is the row the
// test above generalizes, spelled out with the presets named.
//
// The cross product asserts a relation between two of the resolution's own
// fields, which stays true if both move together. This one pins the absolute
// answer for the exact pair the finding named, so a future change that made
// ResolvedDialect follow the declared dialect could not satisfy both.
func TestResolveServerVersionUnreadablePostgresBannerNamesPostgres(t *testing.T) {
	c := qt.New(t)

	resolution := capability.ResolveServerVersion(platform.MySQL, "PostgreSQL server")

	c.Assert(resolution.ResolvedDialect, qt.Equals, platform.Postgres)
	c.Assert(resolution.Capabilities, qt.DeepEquals, capability.Postgres17())
	c.Assert(resolution.Capabilities, qt.Not(qt.DeepEquals), capability.MySQL84())
	c.Assert(resolution.Recognized, qt.IsFalse)
}

// TestResolveServerVersionKeepsAPostgresFamilyDialectOnAGenericBanner is the
// live-connection half of the PostgreSQL banner rule.
//
// CockroachDB and YugabyteDB are both reached over the PostgreSQL wire
// protocol, and a deployment of either may report a banner carrying no token
// of its own. The PostgreSQL-wire connector (internal/connector/pgconnect)
// answers that case by keeping the dialect the operator connected with — the decision
// TestDetectPostgresWireDialect's "explicit cockroach survives generic banner"
// row pins — and then hands this resolver that dialect together with the same
// banner. Claiming the banner as PostgreSQL here overrules that decision at the
// layer that picks what DDL may be emitted.
func TestResolveServerVersionKeepsAPostgresFamilyDialectOnAGenericBanner(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		version string
		want    capability.Capabilities
	}{
		{
			name:    "a generic banner with a version on cockroachdb",
			dialect: "cockroachdb",
			version: "PostgreSQL-compatible server 25.4",
			want:    capability.CockroachDB25(),
		},
		{
			name:    "a generic banner with no version on cockroachdb",
			dialect: "cockroachdb",
			version: "PostgreSQL-compatible server",
			want:    capability.CockroachDB26(),
		},
		{
			// No "-YB-" marker, so the number is PostgreSQL's and not the
			// product's. The ladder refuses to spend it and takes the
			// conservative arm (stokaro/ptah#916).
			name:    "a PostgreSQL engine banner on yugabytedb",
			dialect: "yugabytedb",
			version: "PostgreSQL 11.2 on x86_64-pc-linux-gnu",
			want:    capability.YugabyteDB24(),
		},
		{
			name:    "a PostgreSQL banner on postgres itself",
			dialect: "postgres",
			version: "PostgreSQL 16.3 (Debian 16.3-1.pgdg120+1)",
			want:    capability.Postgres16(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(test.dialect, test.version)

			c.Assert(resolution.ResolvedDialect, qt.Equals, platform.NormalizeDialect(test.dialect))
			c.Assert(resolution.Capabilities, qt.DeepEquals, test.want)
		})
	}
}

// TestResolveServerVersionClaimsAGenericBannerOutsideThePostgresFamily is the
// non-vacuity control for the test above: the rule is scoped to the family that
// speaks this protocol, not a blanket surrender of PostgreSQL detection. A
// dialect outside the family cannot be a less specific spelling of a PostgreSQL
// server, so the banner there is a genuine contradiction and is still claimed —
// "PostgreSQL 16.3 (Debian)" on --dialect mysql read as MySQL 16.3 and answered
// MySQL84 before it was.
func TestResolveServerVersionClaimsAGenericBannerOutsideThePostgresFamily(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "mysql", dialect: "mysql"},
		{name: "mariadb", dialect: "mariadb"},
		{name: "sqlite", dialect: "sqlite"},
		{name: "clickhouse", dialect: "clickhouse"},
		{name: "sqlserver", dialect: "sqlserver"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(test.dialect, "PostgreSQL 16.3 (Debian)")

			c.Assert(resolution.ResolvedDialect, qt.Equals, "postgres")
			c.Assert(resolution.Capabilities, qt.DeepEquals, capability.Postgres16())
		})
	}
}

// TestResolveServerVersionPostgresFamilyPresetsAreNotOnePreset is the
// non-vacuity control for both tests above. If the family shared one preset,
// keeping the declared dialect would be unobservable and neither test would
// measure anything.
func TestResolveServerVersionPostgresFamilyPresetsAreNotOnePreset(t *testing.T) {
	c := qt.New(t)

	c.Assert(capability.YugabyteDB25(), qt.Not(qt.DeepEquals), capability.Postgres16())
	c.Assert(capability.CockroachDB25(), qt.Not(qt.DeepEquals), capability.Postgres16())
}

func TestDDLFeatureBoundaries(t *testing.T) {
	for _, test := range []struct {
		dialect, below, first string
		key                   capability.Capability
	}{
		{"mysql", "5.7.44", "8.0.0", capability.RoleManagement},
		{"mysql", "5.7.44", "8.0.0", capability.RoleMembership},
		{"mysql", "5.7.44", "8.0.0", capability.RoleMembershipAdmin},
		{"mysql", "5.7.44", "8.0.0", capability.RenameColumnClause},
		{"mysql", "8.0.12", "8.0.13", capability.ExpressionDefaults},
		{"mariadb", "10.1.48", "10.2.1", capability.ExpressionDefaults},
		{"mariadb", "10.2.44", "10.3.0", capability.Sequences},
		{"mariadb", "10.5.1", "10.5.2", capability.RenameColumnClause},
		{"mariadb", "10.5.29", "10.6.0", capability.InvisibleIndexes},
		{"sqlite", "3.30.1", "3.31.0", capability.GeneratedColumns},
		{"sqlite", "3.30.1", "3.31.0", capability.VirtualGeneratedColumns},
		{"sqlite", "3.34.1", "3.35.0", capability.ReturningClause},
	} {
		t.Run(test.dialect+"/"+string(test.key), func(t *testing.T) {
			c := qt.New(t)
			c.Assert(capability.ResolveServerVersion(test.dialect, test.below).Capabilities.Has(test.key), qt.IsFalse)
			c.Assert(capability.ResolveServerVersion(test.dialect, test.first).Capabilities.Has(test.key), qt.IsTrue)
		})
	}
}
