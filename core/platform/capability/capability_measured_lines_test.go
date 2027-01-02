package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
)

// answer is what one live server did about one capability, with the statement
// that decided it and the server's verdict.
//
// The from field is not decoration. A capability claim is a claim about what a
// database does, so a row without a statement behind it is a claim nobody
// executed; the test below refuses an empty one. Where several statements ran,
// the one recorded here is the one whose verdict decided the key — the others
// are setup, and the preset doc comments name them.
type answer struct {
	does bool
	from string
}

// measuredLine is a release line whose capability answers were read off a live
// server rather than inherited from the line below it.
//
// These runs cover PostgreSQL 18, MySQL 26.7 and MariaDB 12.3. Each
// capability outside the run carries its own source below.
//
// PostgreSQL 18 is what the table is FOR. It resolved onto Postgres17 until a
// probe asked the question that separates them, and the answer came back
// different: the server keeps a NOT NULL constraint name and 17 does not. It
// has its own preset now, which is a conclusion this table produced rather than
// a premise it rests on (stokaro/ptah#2161).
//
// The only way to keep any of it honest is to hold the resolved set against the
// observations rather than against the preset it resembles.
type measuredLine struct {
	// dialect is what a caller passes to ResolveServerVersion beside the
	// banner, so the row resolves the way a live connection does.
	dialect string
	// banner is what the server reported for SELECT version() / VERSION().
	banner string
	// run and artifact name the capability-matrix run and the per-cell upload
	// within it, so a reader can fetch the full transcript rather than trusting
	// this transcription. internal/capabilityprobe/cells.go names the same run
	// beside each of these three lines.
	run      string
	artifact string
	// control is the statement the server had to refuse for any acceptance in
	// the run to be worth reading.
	control string
	// observed is one entry per registry key the probe decided from a
	// statement the server accepted or refused.
	observed map[capability.Capability]answer
	// carried names the keys no statement decided, with the probe plan's own
	// reason for declining to ask. Their values come from the preset beneath
	// and are NOT a measurement of this line.
	carried map[capability.Capability]string
}

// TestMeasuredLines_ResolveToTheRowsTheServersAnswered holds each measured
// release line against the server it was measured on, key by key, along the
// path an operator actually gets: the banner the server reports goes into
// ResolveServerVersion, and the capability set that call returns is what every
// row below is checked against. The resolver is both the subject and the only
// honest source of the set, and the assertion covers the whole chain from reported version to resolved
// capabilities rather than a preset a caller would never reach.
//
// Without this table, nothing distinguishes "measured and found identical to
// the line below" from "copied and adjusted by reasoning". Every existing
// resolver test compares the resolved set against that lower line's preset,
// and such a comparison passes either way. The observations are the only thing
// that can tell the two apart, so they live here in full.
//
// The coverage assertion is the other half. Every registered key must appear
// in exactly one of the two maps, so a row cannot be dropped from the
// transcription and leave a resolved value nothing checks — the failure mode a
// hand-maintained subset has — and a key added to the registry later cannot
// arrive already presented as measured on these three servers.
func TestMeasuredLines_ResolveToTheRowsTheServersAnswered(t *testing.T) {
	for name, line := range measuredLines() {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)

			resolved := capability.ResolveServerVersion(line.dialect, line.banner).Capabilities
			c.Assert(resolved.Validate(), qt.IsNil)
			c.Assert(line.banner, qt.Not(qt.Equals), "")
			c.Assert(line.run, qt.Not(qt.Equals), "")
			c.Assert(line.artifact, qt.Not(qt.Equals), "")
			c.Assert(line.control, qt.Not(qt.Equals), "")

			c.Assert(len(line.observed)+len(line.carried), qt.Equals, len(capability.All()),
				qt.Commentf("the transcription must account for every registered key exactly once"))
			for _, key := range capability.All() {
				_, wasObserved := line.observed[key]
				_, wasCarried := line.carried[key]
				c.Assert(wasObserved, qt.Not(qt.Equals), wasCarried,
					qt.Commentf("key %q is in neither map or in both; every key is measured or explicitly carried", key))
			}

			for key, observed := range line.observed {
				comment := qt.Commentf("%s on %s (artifact %s of run %s): %s",
					key, line.banner, line.artifact, line.run, observed.from)
				c.Check(observed.from, qt.Not(qt.Equals), "", comment)
				c.Check(resolved.Has(key), qt.Equals, observed.does, comment)
			}
			for key, reason := range line.carried {
				c.Check(reason, qt.Not(qt.Equals), "",
					qt.Commentf("key %q is carried rather than measured and must say why", key))
			}
		})
	}
}

// TestMeasuredLines_AreResolvedAsMeasuredLines ties the transcription to the
// resolver's own report about it: the banner is answered as a recognized
// release line (VersionSpecific) and not by running off the top of a ladder
// (Saturated). Without it the rows above would still pass for a banner the
// resolver had never heard of, because every ladder's open-topped arm hands
// back the topmost preset — so a table
// of real observations could sit beside a resolver that had quietly stopped
// recognizing the line that produced them.
//
// What each half proves differs by dialect, and saying so is the point. The
// MySQL and MariaDB ladders match an exact major/minor line, so
// VersionSpecific here means "26.7 and 12.3 are named as measured". The
// PostgreSQL ladder is major-grained, so its VersionSpecific means only "at or
// below the newest measured major"; the neighbouring-line rows that separate
// each ladder from its siblings live in TestResolveServerVersionReportsSaturation
// and are not repeated here.
func TestMeasuredLines_AreResolvedAsMeasuredLines(t *testing.T) {
	for name, line := range measuredLines() {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)

			resolution := capability.ResolveServerVersion(line.dialect, line.banner)

			comment := qt.Commentf("dialect=%s banner=%q", line.dialect, line.banner)
			c.Assert(resolution.VersionSpecific, qt.IsTrue, comment)
			c.Assert(resolution.Saturated, qt.IsFalse, comment)
		})
	}
}

// measuredLines transcribes the per-cell artifacts of the capability probe run
// that measured the three lines (issues #1339 and #1341). Every from string is
// a statement that run executed and the verdict the server returned; none of
// them is a reading of Ptah's own source.
func measuredLines() map[string]measuredLine {
	const probeRun = "31615442780"

	return map[string]measuredLine{
		"PostgreSQL 18": {
			dialect:  "postgres",
			banner:   "PostgreSQL 18.4 (Debian 18.4-1.pgdg13+1) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit",
			run:      probeRun,
			artifact: "capability-cell-postgres-18",
			control:  `REFUSED CREATE NONSENSE ptah_capability_probe_control -> ERROR: syntax error at or near "NONSENSE" (SQLSTATE 42601)`,
			observed: map[capability.Capability]answer{
				capability.AdvisoryLocks:                      {true, "ACCEPTED SELECT pg_advisory_unlock(1)"},
				capability.AlterGeneratedColumnExpression:     {true, "ACCEPTED ALTER TABLE agc ALTER COLUMN g SET EXPRESSION AS (n + 2)"},
				capability.CheckConstraintsEnforced:           {true, "REFUSED INSERT INTO cce (n) VALUES (-1) -> violates check constraint \"cce_ck\" (SQLSTATE 23514)"},
				capability.CreateIndexConcurrently:            {true, "ACCEPTED CREATE INDEX CONCURRENTLY cic_one ON cic (n), then REFUSED inside a transaction block (SQLSTATE 25001)"},
				capability.CreateOrReplaceTrigger:             {true, "ACCEPTED CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW EXECUTE FUNCTION cort_fn()"},
				capability.DropCheckClause:                    {false, "REFUSED ALTER TABLE dcc DROP CHECK dcc_ck -> syntax error at or near \"CHECK\" (SQLSTATE 42601)"},
				capability.DropConstraintGeneric:              {true, "ACCEPTED ALTER TABLE dcg DROP CONSTRAINT dcg_uq"},
				capability.DropConstraintIfExists:             {true, "ACCEPTED ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent, while the unguarded drop reached SQLSTATE 42704"},
				capability.DropIndexConcurrently:              {true, "ACCEPTED DROP INDEX CONCURRENTLY dic_one, then REFUSED inside a transaction block (SQLSTATE 25001)"},
				capability.DropIndexIfExists:                  {true, "ACCEPTED DROP INDEX IF EXISTS dii_absent, while the unguarded drop reached SQLSTATE 42704"},
				capability.EnumCustomType:                     {true, "ACCEPTED CREATE TYPE ect AS ENUM ('a','b')"},
				capability.EnumInlineColumn:                   {false, "REFUSED CREATE TABLE eic (c ENUM('a','b')) -> type \"enum\" does not exist (SQLSTATE 42704)"},
				capability.ForeignKeys:                        {true, "REFUSED INSERT INTO fk_child (id) VALUES (99) -> violates foreign key constraint (SQLSTATE 23503), with the valid child row ACCEPTED"},
				capability.ForeignKeysCreateBackingIndex:      {false, "REFUSED ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k) -> SQLSTATE 42830"},
				capability.ForeignKeysRequireIndexedReference: {false, "REFUSED ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k) -> SQLSTATE 42830"},
				capability.ForeignKeysRequireUniqueReference:  {true, "ACCEPTED ALTER TABLE fkp_c0 ADD CONSTRAINT fkp_s0 FOREIGN KEY (k) REFERENCES fkp_uni (k) while both nonunique forms were REFUSED"},
				capability.Functions:                          {true, "ACCEPTED CREATE FUNCTION fn() RETURNS int LANGUAGE sql AS 'SELECT 1'"},
				capability.IndexIncludeSPGiST:                 {true, "ACCEPTED CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload), and pg_index reported indnkeyatts 1 with indnatts 2"},
				capability.MaterializedViews:                  {true, "ACCEPTED CREATE MATERIALIZED VIEW mvw AS SELECT COUNT(*) AS c FROM mvs, and SELECT c FROM mvw was unchanged by an INSERT into mvs"},
				capability.NamedNotNullConstraints: {true, "ACCEPTED CREATE TABLE nnn (id int CONSTRAINT nnn_named NOT NULL), then " +
					"ACCEPTED SELECT COUNT(*) FROM pg_constraint WHERE conname = 'nnn_named' returning the row -- " +
					"measured in capability-matrix run 32948628838, later than this line's other rows, because the " +
					"probe that asks it did not exist when they were taken. The catalog read is what decides the key: " +
					"a server that accepts the clause and discards the name accepts the CREATE TABLE just the same, " +
					"which is exactly what PostgreSQL 17 does (stokaro/ptah#2161)"},
				capability.RoleManagement:   {true, "ACCEPTED GRANT SELECT ON rm_t TO ptah_capprobe_role after ACCEPTED CREATE ROLE ptah_capprobe_role"},
				capability.RowLevelSecurity: {true, "ACCEPTED CREATE POLICY rls_p ON rls USING (true) after ACCEPTED ALTER TABLE rls ENABLE ROW LEVEL SECURITY"},
				capability.Sequences:        {true, "ACCEPTED CREATE SEQUENCE sq and CREATE TABLE ser (id SERIAL PRIMARY KEY)"},
				capability.Triggers:         {true, "ACCEPTED CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION trg_fn()"},
				capability.Views:            {true, "ACCEPTED CREATE VIEW vw AS SELECT n FROM vsrc"},
				capability.XMLType:          {true, "ACCEPTED CREATE TABLE xmlt (c XML)"},
			},
			carried: map[capability.Capability]string{
				capability.ForeignKeyNamesPerTable:         "The run did not reuse a foreign key name in one database. Separate InnoDB tests on MariaDB 11.8.10 and 12.3.4 establish the MariaDB namespace change.",
				capability.ImmediateNewEnumValue:           "This run did not use an enum value in the transaction that creates its type. PostgreSQL 16.16 refuses that use and 17.12 accepts it.",
				capability.MaintainPrivilege:               "This run did not grant MAINTAIN on a table.",
				capability.DropStoredGeneratedExpression:   "this run predates the DROP EXPRESSION probe",
				capability.RoutineReplacementResetsDefiner: routineReplacementCarried,
				capability.NoBackslashEscapes:              sessionModeCarried,
				capability.StandardStringSize:              sessionModeCarried,
				capability.OfflineRebuildsOnly:             sessionModeCarried,
				capability.UncheckedFunctionDataAccess:     sessionModeCarried,
				capability.InstantAddColumnAnyPosition: "the experiment that asks it postdates this run. " +
					"Measured separately on PostgreSQL 18: ALTER TABLE iap ADD COLUMN m int FIRST, " +
					"ALGORITHM=INSTANT is refused with a syntax error at FIRST, and the key is false for " +
					"every PostgreSQL-family target because the column position is MySQL's spelling",
				capability.AlterTableAlgorithmLock: "the probe sends no ALTER TABLE ... ALGORITHM= " +
					"clause, and the key is false for every PostgreSQL-family target because the grammar " +
					"is MySQL's alone",
				capability.AddConstraintNotValid: "the probe sends no NOT VALID constraint. Measured " +
					"separately on PostgreSQL 18.6 over a 1,000-row table: ADD CONSTRAINT ... CHECK ... " +
					"NOT VALID leaves relfilenode unchanged and convalidated false, VALIDATE CONSTRAINT " +
					"takes ShareUpdateExclusiveLock and sets it true, and the same ADD CONSTRAINT without " +
					"the clause takes AccessExclusiveLock (stokaro/ptah#3421)",
				capability.SchemaComments: "this run predates the key and sent no COMMENT ON SCHEMA. The key was " +
					"decided from the one target that refuses the statement -- the Spanner emulator behind " +
					"PGAdapter 0.55.2, which takes the CREATE SCHEMA before it and answers `Unknown " +
					"statement` -- and carried elsewhere from PostgreSQL 17, CockroachDB v24.1.33 and " +
					"YugabyteDB 2024.1.3.0, which accept it and read it back (stokaro/ptah#2651)",
				capability.NotEnforcedChecks:           enforcementAndMatchCarried,
				capability.NotEnforcedForeignKeys:      enforcementAndMatchCarried,
				capability.DisabledConstraints:         disabledConstraintsCarried,
				capability.TemporalKeys:                temporalKeysCarried,
				capability.PublicationSchemas:          publicationCarried,
				capability.PublicationGeneratedColumns: publicationCarried,
				capability.ForeignKeyMatchFull:         enforcementAndMatchCarried,
				capability.ForeignKeyMatchPartial:      enforcementAndMatchCarried,
				capability.InvisibleIndexes:            invisibleIndexesCarried,
				capability.PrimaryKeyRequired:          schemaChangeCarried,
				capability.PrimaryKeyAlterable:         schemaChangeCarried,
				capability.AlterColumnType:             schemaChangeCarried,
				capability.IndexedColumnConversion:     columnConversionCarried,
				capability.KeyColumnConversion:         columnConversionCarried,
				capability.AlterColumnSetNotNull:       schemaChangeCarried,
				capability.AlterColumnDropNotNull:      schemaChangeCarried,
				capability.AlterColumnDefault:          schemaChangeCarried,
				capability.AddColumnWithDefault:        schemaChangeCarried,
				capability.ExpressionDefaults:          schemaChangeCarried,
				capability.CheckConstraints:            schemaChangeCarried,
				capability.CreateIndexStatement:        schemaChangeCarried,
				capability.IndexCoveringColumns:        schemaChangeCarried,
				capability.UniqueIndexOnExistingTable:  schemaChangeCarried,
				capability.WideDateTimeTypes:           typeKeyCarried,
				capability.ParameterizedDecimal:        typeKeyCarried,
				capability.AsyncIndexes:                typeKeyCarried,
				capability.IndexRename:                 indexKeyCarried,
				capability.IndexPartitioning:           indexKeyCarried,
				capability.VectorIndexes:               vectorKeyCarried,
				capability.FullTextIndexes:             fullTextKeyCarried,
				capability.ColumnStoreTables:           columnStoreKeyCarried,
				capability.LocalBloomIndexes:           columnStoreKeyCarried,
				capability.LocalNgramIndexes:           columnStoreKeyCarried,
				capability.LocalMinMaxIndexes:          columnStoreKeyCarried,
				capability.TieredTTL:                   columnStoreKeyCarried,

				capability.VectorIndexMaintainedOnWrite:    vectorKeyCarried,
				capability.VectorBitType:                   vectorKeyCarried,
				capability.RoleMembership:                  accessKeyCarried,
				capability.RoleMembershipAdmin:             accessKeyCarried,
				capability.RoleMembershipInheritSet:        accessKeyCarried,
				capability.GroupPrincipals:                 accessKeyCarried,
				capability.DatabaseGrants:                  accessKeyCarried,
				capability.RelativeGrantPaths:              accessKeyCarried,
				capability.ColumnFamilies:                  columnFamilyKeyCarried,
				capability.ColumnFamilyCacheMode:           columnFamilyKeyCarried,
				capability.CoordinationNodes:               coordinationKeyCarried,
				capability.Changefeeds:                     changefeedKeyCarried,
				capability.ChangefeedUserSIDs:              changefeedKeyCarried,
				capability.ChangefeedSchemaChanges:         changefeedKeyCarried,
				capability.ChangefeedTopicAutoPartitioning: changefeedKeyCarried,
				capability.TopicConsumerAvailabilityPeriod: changefeedKeyCarried,
				capability.AsyncReplication:                replicationKeyCarried,
				capability.Transfers:                       replicationKeyCarried,
				capability.ReplicationSecretPaths:          replicationKeyCarried,
				capability.PartitioningOptions:             tableSettingKeyCarried,
				capability.InlinePartitions:                inlinePartitionsKeyCarried,
				capability.SecondaryEngine:                 secondaryEngineKeyCarried,
				capability.UserAggregates:                  userAggregatesKeyCarried,
				capability.IndexReplacement:                indexReplacementKeyCarried,
				capability.ReadReplicas:                    tableSettingKeyCarried,
				capability.KeyBloomFilter:                  tableSettingKeyCarried,
				capability.Secrets:                         secretKeyCarried,
				capability.ExternalDataSources:             externalKeyCarried,
				capability.ExternalDataSourceSecretPaths:   externalKeyCarried,
				capability.ExternalObjectReplace:           externalKeyCarried,
				capability.SerialColumns:                   typeKeyCarried,
				capability.SerialSequenceOptions:           serialKeyCarried,
				capability.SerialSequenceKeepsRange:        serialKeyCarried,
				capability.Topics:                          topicKeyCarried,
				capability.ResourcePools:                   workloadKeyCarried,
				capability.BackupCollections:               workloadKeyCarried,
				capability.StreamingQueries:                workloadKeyCarried,
				capability.WorkloadEntities:                workloadKeyCarried,
				capability.CommentAttributes:               commentAttributesCarried,
				capability.SmallIntegerDefaults:            typeKeyCarried,
				capability.DocumentTypeDefaults:            typeKeyCarried,
				capability.ReturningClause:                 queryKeyCarried,
				capability.CommonTableExpressions:          queryKeyCarried,
				capability.CorrelatedSubqueries:            queryKeyCarried,
				capability.NonEquiJoins:                    queryKeyCarried,
				capability.OffsetWithoutLimit:              queryKeyCarried,
				capability.CreateOrReplaceView:             viewKeyCarried,
				capability.DeferrableKeys: "this run predates the key and sent no deferrable key. It was " +
					"measured on 2026-09-27 against PostgreSQL 18.6, CockroachDB v26.3.2, YugabyteDB 2026.1.2 " +
					"and Oracle Free 23, and carried here from those runs (stokaro/ptah#3824)",
				capability.ForeignKeyDeleteColumnList: "this run predates the key and sent no ON DELETE column " +
					"list. It was measured on 2026-09-25 against PostgreSQL 14.24, 15.19 and 18.6, CockroachDB " +
					"v26.3.1 and YugabyteDB 2024.2 and 2025.2, and carried here from those runs (stokaro/ptah#3562)",
				capability.ViewComments:             objectCommentCarried,
				capability.SequenceComments:         objectCommentCarried,
				capability.TypeComments:             objectCommentCarried,
				capability.DomainComments:           objectCommentCarried,
				capability.ExtensionComments:        objectCommentCarried,
				capability.FunctionComments:         routineCommentCarried,
				capability.ProcedureComments:        routineCommentCarried,
				capability.MaterializedViewComments: routineCommentCarried,
				capability.TriggerComments:          routineCommentCarried,
				capability.PolicyComments:           routineCommentCarried,
				capability.ConstraintComments:       constraintCommentCarried,
				capability.IndexComments:            indexRoleCommentCarried,
				capability.RoleComments:             indexRoleCommentCarried,
				capability.ViewOptions:              viewOptionsCarried,
				capability.MaterializedViewOptions:  viewOptionsCarried,
				capability.UniqueNullsDistinctClause: "this run predates the key and sent no NULLS [NOT] " +
					"DISTINCT clause. It was measured on 2026-09-03 against PostgreSQL 18.6, CockroachDB " +
					"v26.3.1, YugabyteDB 2024.2 and 2025.2, SQLite, SQL Server 2022, Oracle 23 and " +
					"ClickHouse 26.8, and carried here from those runs (stokaro/ptah#2820)",
				capability.UniqueConstraints: "this run predates the key and sent no UNIQUE constraint. The key was " +
					"decided from the two servers that refuse the spelling -- the Spanner emulator and " +
					"ClickHouse -- and carried true elsewhere, so this line inherits a value no statement " +
					"here established (stokaro/ptah#2585)",
				capability.ContinuousAggregates: "this run predates the key and sent no CREATE MATERIALIZED VIEW " +
					"WITH (timescaledb.continuous). The key names a TimescaleDB object for the reason " +
					"Hypertables does: what decides it is `pg_extension` on the connection, not the server " +
					"banner these lines resolve from (stokaro/ptah#1026)",
				capability.Hypertables: "this run predates the key and sent no create_hypertable. " +
					"The key names a TimescaleDB object, and TimescaleDB is an extension rather than a version line -- " +
					"what decides it is `pg_extension` on the connection, not the server banner these lines resolve from (stokaro/ptah#1026)",
				capability.ObjectExistenceGuards: "this run predates the key and sent no guarded CREATE or DROP of a table, view or sequence. " +
					"The key exists because Oracle is the first engine here whose ladder crosses that step -- 21.3 refuses every guard while 23.26 accepts every one -- " +
					"and an engine that has had them throughout its ladder cannot tell this line apart from the preset below (stokaro/ptah#1875)",
				capability.SequenceStartCounterOnly:  "this run predates the key and sent no CREATE SEQUENCE with an option clause. The key is a restriction only Spanner carries, and what decides it there is `INCREMENT BY` answering `Optional clause <increment> is not supported in <CREATE SEQUENCE> statement` while a bare CREATE SEQUENCE is accepted (stokaro/ptah#1856)",
				capability.DDLInsideTransaction:      "the key names whether the server takes a schema statement inside an explicit transaction, which is a property of the wrapper the migrator opens rather than of any statement this probe sends (stokaro/ptah#1793)",
				capability.MigrationLockTimeout:      "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL lock_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL statement_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.TransactionalDDL:          "the key names whether a failed migration rolls back as a unit, which one accepted statement cannot show; it is decided by the engine's DDL semantics rather than by a statement (stokaro/ptah#1713)",
				capability.RenameTable:               "this run predates the key and sent no ALTER TABLE ... RENAME TO. The value here comes from the preset beneath and is not a measurement of this line",
				capability.Procedures:                "this run predates the key and sent no CREATE PROCEDURE. The probe plan asks nothing about procedures yet, so the value here comes from the preset beneath and is not a measurement of this line (stokaro/ptah#1722)",
				capability.DomainTypes: "this run predates the key and sent no CREATE DOMAIN. PostgreSQL is the engine the key is true FOR, so an acceptance here would restate the premise rather than measure this line; " +
					"what decides it is CockroachDB v26.2.5 answering \"not yet implemented\" and Spanner's PostgreSQL interface answering \"Statement is not supported\" (stokaro/ptah#1717)",
				capability.CompositeTypes: "this run predates the key and sent no CREATE TYPE ... AS (...). It is the one user-type key CockroachDB accepts, so what decides it is Spanner refusing it while CockroachDB takes it -- a split a PostgreSQL acceptance cannot show (stokaro/ptah#1717)",
				capability.RangeTypes: "this run predates the key and sent no CREATE TYPE ... AS RANGE. PostgreSQL is the engine the key is true FOR; " +
					"what decides it is CockroachDB v26.2.5 answering \"not yet implemented\" (cockroachdb/cockroach#27791) and Spanner refusing the statement (stokaro/ptah#1717)",
				capability.PostgresCatalogFunctions:  "the key exists for the Spanner PostgreSQL interface, whose catalog refuses obj_description with `The Postgres Type is not supported: name`; this run did not probe it, and a PostgreSQL server answering the function would not tell this line apart from the preset below",
				capability.CatalogRowStatistics:      "the key exists for the Spanner PostgreSQL interface, whose catalog carries the pg_class columns beside it and not pg_stat_all_tables; this run did not probe the statistics views, and a PostgreSQL server having them would not tell this line apart from the preset below",
				capability.CatalogVectorInfo:         "ALL_TAB_COLS.VECTOR_INFO is an Oracle catalog column no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogSchemaPrivileges:   "DBA_SCHEMA_PRIVS is an Oracle catalog view no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogKeepSequenceGrants: "KEEP SEQUENCE is an Oracle object privilege read back from ALL_TAB_PRIVS, which no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogDependencies:       "the key exists for the Spanner PostgreSQL interface, whose catalog has no pg_depend to join; this run did not create a domain, and a PostgreSQL server having them would not tell this line apart from the preset below",
				capability.CatalogDefaultPrivileges:  "the key names pg_default_acl, which this run never read: the artifact records no ALTER DEFAULT PRIVILEGES, and a server having the relation would not tell this line apart from the preset below",
				capability.CatalogTriggerDefinitions: "the key names pg_get_triggerdef, which this run never called: the key was registered after the run, so its artifact cannot decide it",
				capability.RowLevelTTL: "this run predates the key and sent no TTL statement. PostgreSQL is the engine the key is false FOR, so a refusal here would restate the premise rather than measure this line; " +
					"what decides the key is CockroachDB accepting the parameter, which internal/capabilityprobe asks on the CockroachDB cells (stokaro/ptah#1027)",
				capability.RowDeletionPolicy: "the key names a table clause only Spanner and YDB have, and PostgreSQL 18 answers `syntax error` to a construct that is not in its grammar -- which measures the grammar, not this line. " +
					"What decides the key is Spanner STORING the clause and reading it back from information_schema.tables.row_deletion_policy_expression, which is asked on the Spanner cells (stokaro/ptah#2236)",
				capability.RowDeletionPolicyEpochColumn: "this run predates the key and sent no TTL statement. The key presupposes row_deletion_policy, which PostgreSQL does not have, " +
					"so what decides it is YDB taking `TTL = Interval(...) ON col AS SECONDS` on an integer column, which the YDB provider measures on its own lines",
				capability.CheckGrantStatement: "the key names ClickHouse's CHECK GRANT, which this server has no spelling of; its answer would be to a different question. What decides the key is ClickHouse accepting the statement on one declared line and refusing it as a syntax error on another, which internal/capabilityprobe asks on the ClickHouse cells (stokaro/ptah#916)",
				capability.StoredNullSafeComparison: "this run predates the key and stored no null-safe comparison. What decides the key is a server that accepts " +
					"a table storing <=> and then refuses its row, which ClickHouse before 25.10 does and internal/capabilityprobe asks on every cell with a CHECK or a sorting key holding the comparison",
				capability.RefreshDependencyDatabase:       "this run predates the key. The engine schedules no materialized view and refuses MODIFY REFRESH as a syntax error, which the probe asks (internal/capabilityprobe/plans_refresh_keys.go)",
				capability.StoredQuotedNot:                 "this run predates the key and stored no expression naming a quoted not. What decides the key is a server that writes such a name back as the bare operator, which ClickHouse before 26.11 does and internal/capabilityprobe asks on the ClickHouse cells; PostgreSQL keeps a quoted name as it is written",
				capability.CatalogViewDependencies:         "the key names information_schema.VIEW_TABLE_USAGE, a MySQL catalog view. PostgreSQL answers view dependencies through pg_depend and pg_rewrite instead, which is a different catalog and a different question",
				capability.CatalogRecursiveCTE:             "this run asked no recursive-CTE question. What decides the key is whether the server accepts a WITH RECURSIVE query that also reads the pg catalogs, which every real PostgreSQL-family server does; only Cloud Spanner's PostgreSQL interface refuses, and for a reason in the interface rather than the engine",
				capability.CatalogPartitions:               "this run asked no partition-catalog question. What decides the key is whether pg_inherits resolves, which every real PostgreSQL has and only a catalog emulation lacks",
				capability.ShowRoutinePrivilege:            "the key names MySQL's global SHOW_ROUTINE privilege. PostgreSQL has no such privilege, so this server has nothing to demand or to do without",
				capability.ExternalRoutineLanguages:        "this run predates the key. It gates the external languages of the MySQL routine grammar, and PostgreSQL's dialect lists none; a PostgreSQL routine names its language through its own grammar",
				capability.RenameColumnClause:              "this run predates the key and sent no rename. Measured separately on PostgreSQL 18.4: `ALTER TABLE rn RENAME COLUMN a TO b` is accepted",
				capability.SQLiteRenameUpdatesForeignKeys:  "this key describes a SQLite rename with its foreign key enforcement disabled",
				capability.CatalogCheckConstraintTableName: "this run predates the key. Measured separately on PostgreSQL 18.4: `information_schema.check_constraints` is constraint_catalog, constraint_schema, constraint_name, check_clause -- no table_name",
				capability.GeneratedColumns:                "this run predates the key. Measured separately on PostgreSQL 18.4: `CREATE TABLE gcx (n int, g int GENERATED ALWAYS AS (n + 1) STORED)` is accepted",
				capability.VirtualGeneratedColumns:         "this run predates the key. Measured separately on PostgreSQL 18.6: `CREATE TABLE gvx (n int, g int GENERATED ALWAYS AS (n + 1) VIRTUAL)` is accepted and pg_attribute.attgenerated reads 'v'",
				capability.DeferrableConstraints:           "this run predates the key. Measured separately on PostgreSQL 18.4: `CONSTRAINT fk FOREIGN KEY (id) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED` is accepted and pg_constraint reports condeferrable and condeferred true",
			},
		},

		"MySQL 26": {
			dialect:  "mysql",
			banner:   "26.7.0",
			run:      probeRun,
			artifact: "capability-cell-mysql-26-7",
			control:  "REFUSED CREATE NONSENSE ptah_capability_probe_control -> Error 1064 (42000)",
			observed: map[capability.Capability]answer{
				capability.AdvisoryLocks:                      {false, "REFUSED SELECT pg_advisory_lock(1) -> Error 1305 (42000): FUNCTION pg_advisory_lock does not exist"},
				capability.AlterGeneratedColumnExpression:     {false, "REFUSED ALTER TABLE agc ALTER COLUMN g SET EXPRESSION AS (n + 2) -> Error 1064 (42000)"},
				capability.CheckConstraintsEnforced:           {true, "REFUSED INSERT INTO cce (n) VALUES (-1) -> Error 3819 (HY000): Check constraint 'cce_ck' is violated"},
				capability.CreateIndexConcurrently:            {false, "REFUSED CREATE INDEX CONCURRENTLY cic_one ON cic (n) -> Error 1064 (42000)"},
				capability.CreateOrReplaceTrigger:             {false, "REFUSED CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW SET NEW.n = NEW.n -> Error 1064 (42000)"},
				capability.DropCheckClause:                    {true, "ACCEPTED ALTER TABLE dcc DROP CHECK dcc_ck"},
				capability.DropConstraintGeneric:              {true, "ACCEPTED ALTER TABLE dcg DROP CONSTRAINT dcg_uq"},
				capability.DropConstraintIfExists:             {false, "REFUSED ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent -> Error 1064 (42000), while the unguarded drop reached Error 3940 (HY000)"},
				capability.DropIndexConcurrently:              {false, "REFUSED DROP INDEX CONCURRENTLY dic_one ON dic -> Error 1064 (42000)"},
				capability.DropIndexIfExists:                  {false, "REFUSED DROP INDEX IF EXISTS dii_absent ON dii -> Error 1064 (42000), while the unguarded drop reached Error 1091 (42000)"},
				capability.EnumCustomType:                     {false, "REFUSED CREATE TYPE ect AS ENUM ('a','b') -> Error 1064 (42000)"},
				capability.EnumInlineColumn:                   {true, "ACCEPTED CREATE TABLE eic (c ENUM('a','b'))"},
				capability.ForeignKeys:                        {true, "REFUSED INSERT INTO fk_child (id) VALUES (99) -> Error 1452 (23000), with the valid child row ACCEPTED"},
				capability.ForeignKeysCreateBackingIndex:      {false, "REFUSED ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k) -> Error 6125 (HY000)"},
				capability.ForeignKeysRequireIndexedReference: {false, "REFUSED ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k) -> Error 6125 (HY000): Missing unique key"},
				capability.ForeignKeysRequireUniqueReference:  {true, "ACCEPTED ALTER TABLE fkp_c0 ADD CONSTRAINT fkp_s0 FOREIGN KEY (k) REFERENCES fkp_uni (k) while both nonunique forms were REFUSED"},
				capability.Functions:                          {true, "ACCEPTED CREATE FUNCTION fn() RETURNS INT DETERMINISTIC RETURN 1"},
				capability.IndexIncludeSPGiST:                 {false, "REFUSED CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload) -> Error 1064 (42000)"},
				capability.MaterializedViews:                  {false, "ACCEPTED CREATE MATERIALIZED VIEW mvw AS SELECT COUNT(*) AS c FROM mvs, but SELECT c FROM mvw reported 0 before an INSERT into mvs and 1 after, so the result is recomputed rather than stored"},
				capability.RowLevelSecurity:                   {false, "REFUSED ALTER TABLE rls ENABLE ROW LEVEL SECURITY -> Error 1064 (42000)"},
				capability.Sequences:                          {false, "REFUSED CREATE SEQUENCE sq -> Error 1064 (42000)"},
				capability.Triggers:                           {true, "ACCEPTED CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW SET NEW.n = NEW.n"},
				capability.Views:                              {true, "ACCEPTED CREATE VIEW vw AS SELECT n FROM vsrc"},
				capability.XMLType:                            {false, "REFUSED CREATE TABLE xmlt (c XML) -> Error 1064 (42000)"},
			},
			carried: map[capability.Capability]string{
				capability.ForeignKeyNamesPerTable:         "The run did not reuse a foreign key name in one database. Separate InnoDB tests on MariaDB 11.8.10 and 12.3.4 establish the MariaDB namespace change.",
				capability.ImmediateNewEnumValue:           "This run did not use an enum value in the transaction that creates its type. PostgreSQL 16.16 refuses that use and 17.12 accepts it.",
				capability.MaintainPrivilege:               "This run did not grant MAINTAIN on a table.",
				capability.DropStoredGeneratedExpression:   "this run predates the DROP EXPRESSION probe",
				capability.RoutineReplacementResetsDefiner: routineReplacementCarried,
				capability.NoBackslashEscapes:              sessionModeCarried,
				capability.StandardStringSize:              sessionModeCarried,
				capability.OfflineRebuildsOnly:             sessionModeCarried,
				capability.UncheckedFunctionDataAccess:     sessionModeCarried,
				capability.InstantAddColumnAnyPosition: "the experiment that asks it postdates this run. " +
					"Measured separately on MySQL 26.7.0 and MariaDB 12.3.3: ALTER TABLE ... ADD COLUMN " +
					"FIRST and ADD COLUMN ... AFTER id are both accepted with ALGORITHM=INSTANT, as they " +
					"are on MySQL 8.0.29 and MariaDB 10.4.34, while 8.0.28 and 10.3.39 refuse both with 1845",
				capability.AlterTableAlgorithmLock: "the probe sends no ALGORITHM= clause. Measured " +
					"separately on MySQL 8.4.6 and MariaDB 12.3.3 over eighteen ALTER TABLE forms: both " +
					"accept ALGORITHM=INSTANT, ALGORITHM=INPLACE with LOCK=NONE and ALGORITHM=COPY, and " +
					"both refuse the clause with 1845 or 1846 where the form cannot be applied that way " +
					"(stokaro/ptah#3421)",
				capability.AddConstraintNotValid: "the probe sends no NOT VALID constraint, and the key is " +
					"false for the MySQL family because neither engine has the spelling",
				capability.SchemaComments: "this run predates the key and sent no COMMENT ON SCHEMA. The key was " +
					"decided from the one target that refuses the statement -- the Spanner emulator behind " +
					"PGAdapter 0.55.2, which takes the CREATE SCHEMA before it and answers `Unknown " +
					"statement` -- and carried elsewhere from PostgreSQL 17, CockroachDB v24.1.33 and " +
					"YugabyteDB 2024.1.3.0, which accept it and read it back (stokaro/ptah#2651)",
				capability.NotEnforcedChecks:           enforcementAndMatchCarried,
				capability.NotEnforcedForeignKeys:      enforcementAndMatchCarried,
				capability.DisabledConstraints:         disabledConstraintsCarried,
				capability.TemporalKeys:                temporalKeysCarried,
				capability.PublicationSchemas:          publicationCarried,
				capability.PublicationGeneratedColumns: publicationCarried,
				capability.ForeignKeyMatchFull:         enforcementAndMatchCarried,
				capability.ForeignKeyMatchPartial:      enforcementAndMatchCarried,
				capability.InvisibleIndexes:            invisibleIndexesCarried,
				capability.PrimaryKeyRequired:          schemaChangeCarried,
				capability.PrimaryKeyAlterable:         schemaChangeCarried,
				capability.AlterColumnType:             schemaChangeCarried,
				capability.IndexedColumnConversion:     columnConversionCarried,
				capability.KeyColumnConversion:         columnConversionCarried,
				capability.AlterColumnSetNotNull:       schemaChangeCarried,
				capability.AlterColumnDropNotNull:      schemaChangeCarried,
				capability.AlterColumnDefault:          schemaChangeCarried,
				capability.AddColumnWithDefault:        schemaChangeCarried,
				capability.ExpressionDefaults:          schemaChangeCarried,
				capability.CheckConstraints:            schemaChangeCarried,
				capability.CreateIndexStatement:        schemaChangeCarried,
				capability.IndexCoveringColumns:        schemaChangeCarried,
				capability.UniqueIndexOnExistingTable:  schemaChangeCarried,
				capability.WideDateTimeTypes:           typeKeyCarried,
				capability.ParameterizedDecimal:        typeKeyCarried,
				capability.AsyncIndexes:                typeKeyCarried,
				capability.IndexRename:                 indexKeyCarried,
				capability.IndexPartitioning:           indexKeyCarried,
				capability.VectorIndexes:               vectorKeyCarried,
				capability.FullTextIndexes:             fullTextKeyCarried,
				capability.ColumnStoreTables:           columnStoreKeyCarried,
				capability.LocalBloomIndexes:           columnStoreKeyCarried,
				capability.LocalNgramIndexes:           columnStoreKeyCarried,
				capability.LocalMinMaxIndexes:          columnStoreKeyCarried,
				capability.TieredTTL:                   columnStoreKeyCarried,

				capability.VectorIndexMaintainedOnWrite:    vectorKeyCarried,
				capability.VectorBitType:                   vectorKeyCarried,
				capability.RoleMembership:                  accessKeyCarried,
				capability.RoleMembershipAdmin:             accessKeyCarried,
				capability.RoleMembershipInheritSet:        accessKeyCarried,
				capability.GroupPrincipals:                 accessKeyCarried,
				capability.DatabaseGrants:                  accessKeyCarried,
				capability.RelativeGrantPaths:              accessKeyCarried,
				capability.ColumnFamilies:                  columnFamilyKeyCarried,
				capability.ColumnFamilyCacheMode:           columnFamilyKeyCarried,
				capability.CoordinationNodes:               coordinationKeyCarried,
				capability.Changefeeds:                     changefeedKeyCarried,
				capability.ChangefeedUserSIDs:              changefeedKeyCarried,
				capability.ChangefeedSchemaChanges:         changefeedKeyCarried,
				capability.ChangefeedTopicAutoPartitioning: changefeedKeyCarried,
				capability.TopicConsumerAvailabilityPeriod: changefeedKeyCarried,
				capability.AsyncReplication:                replicationKeyCarried,
				capability.Transfers:                       replicationKeyCarried,
				capability.ReplicationSecretPaths:          replicationKeyCarried,
				capability.PartitioningOptions:             tableSettingKeyCarried,
				capability.InlinePartitions:                inlinePartitionsKeyCarried,
				capability.SecondaryEngine:                 secondaryEngineKeyCarried,
				capability.UserAggregates:                  userAggregatesKeyCarried,
				capability.IndexReplacement:                indexReplacementKeyCarried,
				capability.ReadReplicas:                    tableSettingKeyCarried,
				capability.KeyBloomFilter:                  tableSettingKeyCarried,
				capability.Secrets:                         secretKeyCarried,
				capability.ExternalDataSources:             externalKeyCarried,
				capability.ExternalDataSourceSecretPaths:   externalKeyCarried,
				capability.ExternalObjectReplace:           externalKeyCarried,
				capability.SerialColumns:                   typeKeyCarried,
				capability.SerialSequenceOptions:           serialKeyCarried,
				capability.SerialSequenceKeepsRange:        serialKeyCarried,
				capability.Topics:                          topicKeyCarried,
				capability.ResourcePools:                   workloadKeyCarried,
				capability.BackupCollections:               workloadKeyCarried,
				capability.StreamingQueries:                workloadKeyCarried,
				capability.WorkloadEntities:                workloadKeyCarried,
				capability.CommentAttributes:               commentAttributesCarried,
				capability.SmallIntegerDefaults:            typeKeyCarried,
				capability.DocumentTypeDefaults:            typeKeyCarried,
				capability.ReturningClause:                 queryKeyCarried,
				capability.CommonTableExpressions:          queryKeyCarried,
				capability.CorrelatedSubqueries:            queryKeyCarried,
				capability.NonEquiJoins:                    queryKeyCarried,
				capability.OffsetWithoutLimit:              queryKeyCarried,
				capability.CreateOrReplaceView:             viewKeyCarried,
				capability.DeferrableKeys: "this run predates the key and sent no deferrable key. It was " +
					"measured on 2026-09-27 against PostgreSQL 18.6, CockroachDB v26.3.2, YugabyteDB 2026.1.2 " +
					"and Oracle Free 23, and carried here from those runs (stokaro/ptah#3824)",
				capability.ForeignKeyDeleteColumnList: "this run predates the key and sent no ON DELETE column " +
					"list. It was measured on 2026-09-25 against PostgreSQL 14.24, 15.19 and 18.6, CockroachDB " +
					"v26.3.1 and YugabyteDB 2024.2 and 2025.2, and carried here from those runs (stokaro/ptah#3562)",
				capability.ViewComments:             objectCommentCarried,
				capability.SequenceComments:         objectCommentCarried,
				capability.TypeComments:             objectCommentCarried,
				capability.DomainComments:           objectCommentCarried,
				capability.ExtensionComments:        objectCommentCarried,
				capability.FunctionComments:         routineCommentCarried,
				capability.ProcedureComments:        routineCommentCarried,
				capability.MaterializedViewComments: routineCommentCarried,
				capability.TriggerComments:          routineCommentCarried,
				capability.PolicyComments:           routineCommentCarried,
				capability.ConstraintComments:       mysqlConstraintCommentCarried,
				capability.IndexComments:            mysqlIndexRoleCommentCarried,
				capability.RoleComments:             mysqlIndexRoleCommentCarried,
				capability.ViewOptions:              viewOptionsCarried,
				capability.MaterializedViewOptions:  viewOptionsCarried,
				capability.UniqueNullsDistinctClause: "this run predates the key and sent no NULLS [NOT] " +
					"DISTINCT clause. It was measured on 2026-09-03 against PostgreSQL 18.6, CockroachDB " +
					"v26.3.1, YugabyteDB 2024.2 and 2025.2, SQLite, SQL Server 2022, Oracle 23 and " +
					"ClickHouse 26.8, and carried here from those runs (stokaro/ptah#2820)",
				capability.UniqueConstraints: "this run predates the key and sent no UNIQUE constraint. The key was " +
					"decided from the two servers that refuse the spelling -- the Spanner emulator and " +
					"ClickHouse -- and carried true elsewhere, so this line inherits a value no statement " +
					"here established (stokaro/ptah#2585)",
				capability.ContinuousAggregates: "this run predates the key and sent no CREATE MATERIALIZED VIEW " +
					"WITH (timescaledb.continuous). The key names a TimescaleDB object for the reason " +
					"Hypertables does: what decides it is `pg_extension` on the connection, not the server " +
					"banner these lines resolve from (stokaro/ptah#1026)",
				capability.Hypertables: "this run predates the key and sent no create_hypertable. " +
					"The key names a TimescaleDB object, and TimescaleDB is an extension rather than a version line -- " +
					"what decides it is `pg_extension` on the connection, not the server banner these lines resolve from (stokaro/ptah#1026)",
				capability.ObjectExistenceGuards: "this run predates the key and sent no guarded CREATE or DROP of a table, view or sequence. " +
					"The key exists because Oracle is the first engine here whose ladder crosses that step -- 21.3 refuses every guard while 23.26 accepts every one -- " +
					"and an engine that has had them throughout its ladder cannot tell this line apart from the preset below (stokaro/ptah#1875)",
				capability.SequenceStartCounterOnly:  "this run predates the key and sent no CREATE SEQUENCE with an option clause. The key is a restriction only Spanner carries, and what decides it there is `INCREMENT BY` answering `Optional clause <increment> is not supported in <CREATE SEQUENCE> statement` while a bare CREATE SEQUENCE is accepted (stokaro/ptah#1856)",
				capability.DDLInsideTransaction:      "the key names whether the server takes a schema statement inside an explicit transaction, which is a property of the wrapper the migrator opens rather than of any statement this probe sends (stokaro/ptah#1793)",
				capability.MigrationLockTimeout:      "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL lock_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL statement_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.TransactionalDDL:          "the key names whether a failed migration rolls back as a unit, which one accepted statement cannot show; it is decided by the engine's DDL semantics rather than by a statement (stokaro/ptah#1713)",
				capability.RenameTable:               "this run predates the key and sent no ALTER TABLE ... RENAME TO. The value here comes from the preset beneath and is not a measurement of this line",
				capability.Procedures:                "this run predates the key and sent no CREATE PROCEDURE. The probe plan asks nothing about procedures yet, so the value here comes from the preset beneath and is not a measurement of this line (stokaro/ptah#1722)",
				capability.DomainTypes:               "CREATE DOMAIN is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.CompositeTypes:            "CREATE TYPE ... AS (...) is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.RangeTypes:                "CREATE TYPE ... AS RANGE is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.PostgresCatalogFunctions:  "obj_description is a PostgreSQL catalog function no MySQL-family code path consults; this server has no such function, so neither answering nor refusing it would decide the key",
				capability.CatalogRowStatistics:      "pg_stat_all_tables is a PostgreSQL statistics view no MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogVectorInfo:         "ALL_TAB_COLS.VECTOR_INFO is an Oracle catalog column no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogSchemaPrivileges:   "DBA_SCHEMA_PRIVS is an Oracle catalog view no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogKeepSequenceGrants: "KEEP SEQUENCE is an Oracle object privilege read back from ALL_TAB_PRIVS, which no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogDependencies:       "domains are a PostgreSQL type-system feature no MySQL-family code path consults; this server has no CREATE DOMAIN at all, so neither accepting nor refusing one would decide the key",
				capability.CatalogDefaultPrivileges:  "pg_default_acl is a PostgreSQL catalog relation no MySQL-family code path consults, so nothing this server answered could decide the key",
				capability.CatalogTriggerDefinitions: "pg_get_triggerdef is a PostgreSQL catalog function no MySQL-family code path calls, so nothing this server answered could decide the key",
				capability.RoleManagement: "the key names the role and privilege surface no MySQL-family code path consults; " +
					"this server's own CREATE ROLE and GRANT are a different surface, so accepting them would not decide the key",
				capability.RowLevelTTL: "the key names a table storage parameter no MySQL-family renderer, reader or planner emits; " +
					"this server has no such parameter to accept or refuse, so its answer would be to a different question",
				capability.NamedNotNullConstraints: "the key names a PostgreSQL 18 catalog behavior; this server names no NOT NULL constraint at all, " +
					"so its answer would be to a different question (stokaro/ptah#2161)",
				capability.RowDeletionPolicy: "the key names a table clause only Spanner and YDB have, and no MySQL-family renderer, reader or planner emits it; " +
					"this server has nothing to accept or refuse, so its answer would be to a different question (stokaro/ptah#2236)",
				capability.RowDeletionPolicyEpochColumn: "the key names YDB's TTL on an integer column, and no MySQL-family renderer, reader or planner emits a row deletion policy; " +
					"this server has nothing to accept or refuse, so its answer would be to a different question",
				capability.CheckGrantStatement: "the key names ClickHouse's CHECK GRANT, which this server has no spelling of; its answer would be to a different question. What decides the key is ClickHouse accepting the statement on one declared line and refusing it as a syntax error on another, which internal/capabilityprobe asks on the ClickHouse cells (stokaro/ptah#916)",
				capability.StoredNullSafeComparison: "this run predates the key and stored no null-safe comparison. What decides the key is a server that accepts " +
					"a table storing <=> and then refuses its row, which ClickHouse before 25.10 does and internal/capabilityprobe asks on every cell with a CHECK or a sorting key holding the comparison",
				capability.RefreshDependencyDatabase:       "this run predates the key. The engine schedules no materialized view and refuses MODIFY REFRESH as a syntax error, which the probe asks (internal/capabilityprobe/plans_refresh_keys.go)",
				capability.StoredQuotedNot:                 "this run predates the key and stored no expression naming a quoted not. What decides the key is a server that writes such a name back as the bare operator, which ClickHouse before 26.11 does and internal/capabilityprobe asks on the ClickHouse cells; MySQL keeps a quoted name as it is written",
				capability.CatalogViewDependencies:         "this run predates the key and asked no catalog question for it. What decides it is whether information_schema.VIEW_TABLE_USAGE resolves, which MySQL added in 8.0.13 and every measured MySQL line has",
				capability.CatalogRecursiveCTE:             "this run sent no recursive read of a pg catalog. Measured separately on MySQL 26.10.0: `WITH RECURSIVE m AS (SELECT relname FROM pg_class) ...` is error 1146",
				capability.CatalogPartitions:               "this run sent no read of pg_inherits. Measured separately on MySQL 26.10.0: it is error 1146",
				capability.ShowRoutinePrivilege:            "this run predates the key. What decides it is whether the server grants SHOW_ROUTINE, which MySQL added in 8.0.20 and every measured MySQL line has",
				capability.ExternalRoutineLanguages:        "this run predates the key. CREATE FUNCTION ... LANGUAGE JAVASCRIPT was run by hand on 26.10.0, 8.4.13, 8.4.11 and 8.4.0, which store it, and on 8.0.46, which refuses it with Error 1064",
				capability.RenameColumnClause:              "this run predates the key. Measured separately on MySQL 8.4.11: the clause is accepted",
				capability.SQLiteRenameUpdatesForeignKeys:  "this key describes a SQLite rename with its foreign key enforcement disabled",
				capability.CatalogCheckConstraintTableName: "this run predates the key. Measured separately on MySQL 8.4.11: `information_schema.CHECK_CONSTRAINTS` has no TABLE_NAME column; selecting it is error 1054",
				capability.GeneratedColumns:                "this run predates the key. Measured separately on MySQL 8.4.11: `CREATE TABLE gcx (n int, g int GENERATED ALWAYS AS (n + 1) STORED)` is accepted",
				capability.VirtualGeneratedColumns:         "this run predates the key. Measured separately on MySQL 8.4.13: `CREATE TABLE gvx (n int, g int GENERATED ALWAYS AS (n + 1) VIRTUAL)` is accepted and information_schema.columns.EXTRA reads VIRTUAL GENERATED",
				capability.DeferrableConstraints:           "this run predates the key. Measured separately on MySQL 8.4.11: the same constraint is error 1064",
			},
		},

		"MariaDB 12": {
			dialect:  "mariadb",
			banner:   "12.3.2-MariaDB-ubu2404",
			run:      probeRun,
			artifact: "capability-cell-mariadb-12-3",
			control:  "REFUSED CREATE NONSENSE ptah_capability_probe_control -> Error 1064 (42000)",
			observed: map[capability.Capability]answer{
				capability.AdvisoryLocks:                      {false, "REFUSED SELECT pg_advisory_lock(1) -> Error 1305 (42000): FUNCTION pg_advisory_lock does not exist"},
				capability.AlterGeneratedColumnExpression:     {false, "REFUSED ALTER TABLE agc ALTER COLUMN g SET EXPRESSION AS (n + 2) -> Error 1064 (42000)"},
				capability.CheckConstraintsEnforced:           {true, "REFUSED INSERT INTO cce (n) VALUES (-1) -> Error 4025 (23000): CONSTRAINT `cce_ck` failed"},
				capability.CreateIndexConcurrently:            {false, "REFUSED CREATE INDEX CONCURRENTLY cic_one ON cic (n) -> Error 1064 (42000)"},
				capability.CreateOrReplaceTrigger:             {true, "ACCEPTED CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW SET NEW.n = NEW.n"},
				capability.DropCheckClause:                    {false, "REFUSED ALTER TABLE dcc DROP CHECK dcc_ck -> Error 1064 (42000)"},
				capability.DropConstraintGeneric:              {true, "ACCEPTED ALTER TABLE dcg DROP CONSTRAINT dcg_uq"},
				capability.DropConstraintIfExists:             {true, "ACCEPTED ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent and ALTER TABLE dcie DROP FOREIGN KEY IF EXISTS dcie_absent_fk, while the unguarded drop reached Error 1091 (42000)"},
				capability.DropIndexConcurrently:              {false, "REFUSED DROP INDEX CONCURRENTLY dic_one ON dic -> Error 1064 (42000)"},
				capability.DropIndexIfExists:                  {true, "ACCEPTED DROP INDEX IF EXISTS dii_absent ON dii, while the unguarded drop reached Error 1091 (42000)"},
				capability.EnumCustomType:                     {false, "REFUSED CREATE TYPE ect AS ENUM ('a','b') -> Error 1064 (42000)"},
				capability.EnumInlineColumn:                   {true, "ACCEPTED CREATE TABLE eic (c ENUM('a','b'))"},
				capability.ForeignKeys:                        {true, "REFUSED INSERT INTO fk_child (id) VALUES (99) -> Error 1452 (23000), with the valid child row ACCEPTED"},
				capability.ForeignKeysCreateBackingIndex:      {false, "REFUSED ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k) -> Error 1005 (HY000) errno 150"},
				capability.ForeignKeysRequireIndexedReference: {true, "ACCEPTED ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k) while the bare-column form was REFUSED"},
				capability.ForeignKeysRequireUniqueReference:  {false, "ACCEPTED ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k), so a declared unique key is not required"},
				capability.Functions:                          {true, "ACCEPTED CREATE FUNCTION fn() RETURNS INT DETERMINISTIC RETURN 1"},
				capability.IndexIncludeSPGiST:                 {false, "REFUSED CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload) -> Error 1064 (42000)"},
				capability.MaterializedViews:                  {false, "REFUSED CREATE MATERIALIZED VIEW mvw AS SELECT COUNT(*) AS c FROM mvs -> Error 1064 (42000)"},
				capability.RowLevelSecurity:                   {false, "REFUSED ALTER TABLE rls ENABLE ROW LEVEL SECURITY -> Error 1064 (42000)"},
				capability.Triggers:                           {true, "ACCEPTED CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW SET NEW.n = NEW.n"},
				capability.Views:                              {true, "ACCEPTED CREATE VIEW vw AS SELECT n FROM vsrc"},
				capability.XMLType:                            {false, "REFUSED CREATE TABLE xmlt (c XML) -> Error 4161 (HY000): Unknown data type: 'XML'"},
			},
			carried: map[capability.Capability]string{
				capability.ForeignKeyNamesPerTable:         "The run did not reuse a foreign key name in one database. Separate InnoDB tests on MariaDB 11.8.10 and 12.3.4 establish the MariaDB namespace change.",
				capability.ImmediateNewEnumValue:           "This run did not use an enum value in the transaction that creates its type. PostgreSQL 16.16 refuses that use and 17.12 accepts it.",
				capability.MaintainPrivilege:               "This run did not grant MAINTAIN on a table.",
				capability.DropStoredGeneratedExpression:   "this run predates the DROP EXPRESSION probe",
				capability.RoutineReplacementResetsDefiner: routineReplacementCarried,
				capability.NoBackslashEscapes:              sessionModeCarried,
				capability.StandardStringSize:              sessionModeCarried,
				capability.OfflineRebuildsOnly:             sessionModeCarried,
				capability.UncheckedFunctionDataAccess:     sessionModeCarried,
				capability.InstantAddColumnAnyPosition: "the experiment that asks it postdates this run. " +
					"Measured separately on MySQL 26.7.0 and MariaDB 12.3.3: ALTER TABLE ... ADD COLUMN " +
					"FIRST and ADD COLUMN ... AFTER id are both accepted with ALGORITHM=INSTANT, as they " +
					"are on MySQL 8.0.29 and MariaDB 10.4.34, while 8.0.28 and 10.3.39 refuse both with 1845",
				capability.AlterTableAlgorithmLock: "the probe sends no ALGORITHM= clause. Measured " +
					"separately on MySQL 8.4.6 and MariaDB 12.3.3 over eighteen ALTER TABLE forms: both " +
					"accept ALGORITHM=INSTANT, ALGORITHM=INPLACE with LOCK=NONE and ALGORITHM=COPY, and " +
					"both refuse the clause with 1845 or 1846 where the form cannot be applied that way " +
					"(stokaro/ptah#3421)",
				capability.AddConstraintNotValid: "the probe sends no NOT VALID constraint, and the key is " +
					"false for the MySQL family because neither engine has the spelling",
				capability.SchemaComments: "this run predates the key and sent no COMMENT ON SCHEMA. The key was " +
					"decided from the one target that refuses the statement -- the Spanner emulator behind " +
					"PGAdapter 0.55.2, which takes the CREATE SCHEMA before it and answers `Unknown " +
					"statement` -- and carried elsewhere from PostgreSQL 17, CockroachDB v24.1.33 and " +
					"YugabyteDB 2024.1.3.0, which accept it and read it back (stokaro/ptah#2651)",
				capability.NotEnforcedChecks:           enforcementAndMatchCarried,
				capability.NotEnforcedForeignKeys:      enforcementAndMatchCarried,
				capability.DisabledConstraints:         disabledConstraintsCarried,
				capability.TemporalKeys:                temporalKeysCarried,
				capability.PublicationSchemas:          publicationCarried,
				capability.PublicationGeneratedColumns: publicationCarried,
				capability.ForeignKeyMatchFull:         enforcementAndMatchCarried,
				capability.ForeignKeyMatchPartial:      enforcementAndMatchCarried,
				capability.InvisibleIndexes:            invisibleIndexesCarried,
				capability.PrimaryKeyRequired:          schemaChangeCarried,
				capability.PrimaryKeyAlterable:         schemaChangeCarried,
				capability.AlterColumnType:             schemaChangeCarried,
				capability.IndexedColumnConversion:     columnConversionCarried,
				capability.KeyColumnConversion:         columnConversionCarried,
				capability.AlterColumnSetNotNull:       schemaChangeCarried,
				capability.AlterColumnDropNotNull:      schemaChangeCarried,
				capability.AlterColumnDefault:          schemaChangeCarried,
				capability.AddColumnWithDefault:        schemaChangeCarried,
				capability.ExpressionDefaults:          schemaChangeCarried,
				capability.CheckConstraints:            schemaChangeCarried,
				capability.CreateIndexStatement:        schemaChangeCarried,
				capability.IndexCoveringColumns:        schemaChangeCarried,
				capability.UniqueIndexOnExistingTable:  schemaChangeCarried,
				capability.WideDateTimeTypes:           typeKeyCarried,
				capability.ParameterizedDecimal:        typeKeyCarried,
				capability.AsyncIndexes:                typeKeyCarried,
				capability.IndexRename:                 indexKeyCarried,
				capability.IndexPartitioning:           indexKeyCarried,
				capability.VectorIndexes:               vectorKeyCarried,
				capability.FullTextIndexes:             fullTextKeyCarried,
				capability.ColumnStoreTables:           columnStoreKeyCarried,
				capability.LocalBloomIndexes:           columnStoreKeyCarried,
				capability.LocalNgramIndexes:           columnStoreKeyCarried,
				capability.LocalMinMaxIndexes:          columnStoreKeyCarried,
				capability.TieredTTL:                   columnStoreKeyCarried,

				capability.VectorIndexMaintainedOnWrite:    vectorKeyCarried,
				capability.VectorBitType:                   vectorKeyCarried,
				capability.RoleMembership:                  accessKeyCarried,
				capability.RoleMembershipAdmin:             accessKeyCarried,
				capability.RoleMembershipInheritSet:        accessKeyCarried,
				capability.GroupPrincipals:                 accessKeyCarried,
				capability.DatabaseGrants:                  accessKeyCarried,
				capability.RelativeGrantPaths:              accessKeyCarried,
				capability.ColumnFamilies:                  columnFamilyKeyCarried,
				capability.ColumnFamilyCacheMode:           columnFamilyKeyCarried,
				capability.CoordinationNodes:               coordinationKeyCarried,
				capability.Changefeeds:                     changefeedKeyCarried,
				capability.ChangefeedUserSIDs:              changefeedKeyCarried,
				capability.ChangefeedSchemaChanges:         changefeedKeyCarried,
				capability.ChangefeedTopicAutoPartitioning: changefeedKeyCarried,
				capability.TopicConsumerAvailabilityPeriod: changefeedKeyCarried,
				capability.AsyncReplication:                replicationKeyCarried,
				capability.Transfers:                       replicationKeyCarried,
				capability.ReplicationSecretPaths:          replicationKeyCarried,
				capability.PartitioningOptions:             tableSettingKeyCarried,
				capability.InlinePartitions:                inlinePartitionsKeyCarried,
				capability.SecondaryEngine:                 secondaryEngineKeyCarried,
				capability.UserAggregates:                  userAggregatesKeyCarried,
				capability.IndexReplacement:                indexReplacementKeyCarried,
				capability.ReadReplicas:                    tableSettingKeyCarried,
				capability.KeyBloomFilter:                  tableSettingKeyCarried,
				capability.Secrets:                         secretKeyCarried,
				capability.ExternalDataSources:             externalKeyCarried,
				capability.ExternalDataSourceSecretPaths:   externalKeyCarried,
				capability.ExternalObjectReplace:           externalKeyCarried,
				capability.SerialColumns:                   typeKeyCarried,
				capability.SerialSequenceOptions:           serialKeyCarried,
				capability.SerialSequenceKeepsRange:        serialKeyCarried,
				capability.Topics:                          topicKeyCarried,
				capability.ResourcePools:                   workloadKeyCarried,
				capability.BackupCollections:               workloadKeyCarried,
				capability.StreamingQueries:                workloadKeyCarried,
				capability.WorkloadEntities:                workloadKeyCarried,
				capability.CommentAttributes:               commentAttributesCarried,
				capability.SmallIntegerDefaults:            typeKeyCarried,
				capability.DocumentTypeDefaults:            typeKeyCarried,
				capability.ReturningClause:                 queryKeyCarried,
				capability.CommonTableExpressions:          queryKeyCarried,
				capability.CorrelatedSubqueries:            queryKeyCarried,
				capability.NonEquiJoins:                    queryKeyCarried,
				capability.OffsetWithoutLimit:              queryKeyCarried,
				capability.CreateOrReplaceView:             viewKeyCarried,
				capability.DeferrableKeys: "this run predates the key and sent no deferrable key. It was " +
					"measured on 2026-09-27 against PostgreSQL 18.6, CockroachDB v26.3.2, YugabyteDB 2026.1.2 " +
					"and Oracle Free 23, and carried here from those runs (stokaro/ptah#3824)",
				capability.ForeignKeyDeleteColumnList: "this run predates the key and sent no ON DELETE column " +
					"list. It was measured on 2026-09-25 against PostgreSQL 14.24, 15.19 and 18.6, CockroachDB " +
					"v26.3.1 and YugabyteDB 2024.2 and 2025.2, and carried here from those runs (stokaro/ptah#3562)",
				capability.ViewComments:             objectCommentCarried,
				capability.SequenceComments:         objectCommentCarried,
				capability.TypeComments:             objectCommentCarried,
				capability.DomainComments:           objectCommentCarried,
				capability.ExtensionComments:        objectCommentCarried,
				capability.FunctionComments:         routineCommentCarried,
				capability.ProcedureComments:        routineCommentCarried,
				capability.MaterializedViewComments: routineCommentCarried,
				capability.TriggerComments:          routineCommentCarried,
				capability.PolicyComments:           routineCommentCarried,
				capability.ConstraintComments:       mysqlConstraintCommentCarried,
				capability.IndexComments:            mysqlIndexRoleCommentCarried,
				capability.RoleComments:             mysqlIndexRoleCommentCarried,
				capability.ViewOptions:              viewOptionsCarried,
				capability.MaterializedViewOptions:  viewOptionsCarried,
				capability.UniqueNullsDistinctClause: "this run predates the key and sent no NULLS [NOT] " +
					"DISTINCT clause. It was measured on 2026-09-03 against PostgreSQL 18.6, CockroachDB " +
					"v26.3.1, YugabyteDB 2024.2 and 2025.2, SQLite, SQL Server 2022, Oracle 23 and " +
					"ClickHouse 26.8, and carried here from those runs (stokaro/ptah#2820)",
				capability.UniqueConstraints: "this run predates the key and sent no UNIQUE constraint. The key was " +
					"decided from the two servers that refuse the spelling -- the Spanner emulator and " +
					"ClickHouse -- and carried true elsewhere, so this line inherits a value no statement " +
					"here established (stokaro/ptah#2585)",
				capability.ContinuousAggregates: "this run predates the key and sent no CREATE MATERIALIZED VIEW " +
					"WITH (timescaledb.continuous). The key names a TimescaleDB object for the reason " +
					"Hypertables does: what decides it is `pg_extension` on the connection, not the server " +
					"banner these lines resolve from (stokaro/ptah#1026)",
				capability.Hypertables: "this run predates the key and sent no create_hypertable. " +
					"The key names a TimescaleDB object, and TimescaleDB is an extension rather than a version line -- " +
					"what decides it is `pg_extension` on the connection, not the server banner these lines resolve from (stokaro/ptah#1026)",
				capability.ObjectExistenceGuards: "this run predates the key and sent no guarded CREATE or DROP of a table, view or sequence. " +
					"The key exists because Oracle is the first engine here whose ladder crosses that step -- 21.3 refuses every guard while 23.26 accepts every one -- " +
					"and an engine that has had them throughout its ladder cannot tell this line apart from the preset below (stokaro/ptah#1875)",
				capability.SequenceStartCounterOnly:  "this run predates the key and sent no CREATE SEQUENCE with an option clause. The key is a restriction only Spanner carries, and what decides it there is `INCREMENT BY` answering `Optional clause <increment> is not supported in <CREATE SEQUENCE> statement` while a bare CREATE SEQUENCE is accepted (stokaro/ptah#1856)",
				capability.DDLInsideTransaction:      "the key names whether the server takes a schema statement inside an explicit transaction, which is a property of the wrapper the migrator opens rather than of any statement this probe sends (stokaro/ptah#1793)",
				capability.MigrationLockTimeout:      "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL lock_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration, not a statement this probe can send; the server accepting SET LOCAL statement_timeout says nothing about whether Ptah sets and restores it here (stokaro/ptah#1713)",
				capability.TransactionalDDL:          "the key names whether a failed migration rolls back as a unit, which one accepted statement cannot show; it is decided by the engine's DDL semantics rather than by a statement (stokaro/ptah#1713)",
				capability.RenameTable:               "this run predates the key and sent no ALTER TABLE ... RENAME TO. The value here comes from the preset beneath and is not a measurement of this line",
				capability.Procedures:                "this run predates the key and sent no CREATE PROCEDURE. The probe plan asks nothing about procedures yet, so the value here comes from the preset beneath and is not a measurement of this line (stokaro/ptah#1722)",
				capability.DomainTypes:               "CREATE DOMAIN is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.CompositeTypes:            "CREATE TYPE ... AS (...) is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.RangeTypes:                "CREATE TYPE ... AS RANGE is a PostgreSQL type-system statement this server has no spelling of, so neither accepting nor refusing one would decide the key",
				capability.PostgresCatalogFunctions:  "obj_description is a PostgreSQL catalog function no MySQL-family code path consults; this server has no such function, so neither answering nor refusing it would decide the key",
				capability.CatalogRowStatistics:      "pg_stat_all_tables is a PostgreSQL statistics view no MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogVectorInfo:         "ALL_TAB_COLS.VECTOR_INFO is an Oracle catalog column no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogSchemaPrivileges:   "DBA_SCHEMA_PRIVS is an Oracle catalog view no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogKeepSequenceGrants: "KEEP SEQUENCE is an Oracle object privilege read back from ALL_TAB_PRIVS, which no PostgreSQL-family or MySQL-family code path consults; this server has no such relation, so neither having nor lacking it would decide the key",
				capability.CatalogDependencies:       "domains are a PostgreSQL type-system feature no MySQL-family code path consults; this server has no CREATE DOMAIN at all, so neither accepting nor refusing one would decide the key",
				capability.CatalogDefaultPrivileges:  "pg_default_acl is a PostgreSQL catalog relation no MySQL-family code path consults, so nothing this server answered could decide the key",
				capability.CatalogTriggerDefinitions: "pg_get_triggerdef is a PostgreSQL catalog function no MySQL-family code path calls, so nothing this server answered could decide the key",
				capability.RoleManagement: "the key names the role and privilege surface no MySQL-family code path consults; " +
					"this server's own CREATE ROLE and GRANT are a different surface, so accepting them would not decide the key",
				capability.Sequences: "the key describes Ptah's generator rather than the engine (stokaro/ptah#931 item 8): " +
					"MariaDB has had SEQUENCE since 10.3 while no MySQL-family renderer or planner emits, reads or plans one, " +
					"so the server's answer is to a different question",
				capability.RowLevelTTL: "the key names a table storage parameter no MySQL-family renderer, reader or planner emits; " +
					"this server has no such parameter to accept or refuse, so its answer would be to a different question",
				capability.NamedNotNullConstraints: "the key names a PostgreSQL 18 catalog behavior; this server names no NOT NULL constraint at all, " +
					"so its answer would be to a different question (stokaro/ptah#2161)",
				capability.RowDeletionPolicy: "the key names a table clause only Spanner and YDB have, and no MySQL-family renderer, reader or planner emits it; " +
					"this server has nothing to accept or refuse, so its answer would be to a different question (stokaro/ptah#2236)",
				capability.RowDeletionPolicyEpochColumn: "the key names YDB's TTL on an integer column, and no MySQL-family renderer, reader or planner emits a row deletion policy; " +
					"this server has nothing to accept or refuse, so its answer would be to a different question",
				capability.CheckGrantStatement: "the key names ClickHouse's CHECK GRANT, which this server has no spelling of; its answer would be to a different question. What decides the key is ClickHouse accepting the statement on one declared line and refusing it as a syntax error on another, which internal/capabilityprobe asks on the ClickHouse cells (stokaro/ptah#916)",
				capability.StoredNullSafeComparison: "this run predates the key and stored no null-safe comparison. What decides the key is a server that accepts " +
					"a table storing <=> and then refuses its row, which ClickHouse before 25.10 does and internal/capabilityprobe asks on every cell with a CHECK or a sorting key holding the comparison",
				capability.RefreshDependencyDatabase:       "this run predates the key. The engine schedules no materialized view and refuses MODIFY REFRESH as a syntax error, which the probe asks (internal/capabilityprobe/plans_refresh_keys.go)",
				capability.StoredQuotedNot:                 "this run predates the key and stored no expression naming a quoted not. What decides the key is a server that writes such a name back as the bare operator, which ClickHouse before 26.11 does and internal/capabilityprobe asks on the ClickHouse cells; MariaDB keeps a quoted name as it is written",
				capability.CatalogViewDependencies:         "MariaDB has no information_schema.VIEW_TABLE_USAGE at any version, so the key is false for the dialect rather than for this line",
				capability.CatalogRecursiveCTE:             "this run sent no recursive read of a pg catalog. Measured separately on MariaDB 12.3.3: `WITH RECURSIVE m AS (SELECT relname FROM pg_class) ...` is error 1146",
				capability.CatalogPartitions:               "this run sent no read of pg_inherits. Measured separately on MariaDB 12.3.3: it is error 1146",
				capability.ShowRoutinePrivilege:            "MariaDB has no SHOW_ROUTINE privilege; its routine metadata is reached under the privileges the MariaDB branch of the visibility check already names",
				capability.ExternalRoutineLanguages:        "this run predates the key. MariaDB's routine grammar lists no external language, so no routine reaches the gate",
				capability.RenameColumnClause:              "this run predates the key. Measured separately on MariaDB 11.8.8: the clause is accepted",
				capability.SQLiteRenameUpdatesForeignKeys:  "this key describes a SQLite rename with its foreign key enforcement disabled",
				capability.CatalogCheckConstraintTableName: "this run predates the key. Measured separately on MariaDB 11.8.8: `information_schema.CHECK_CONSTRAINTS` carries TABLE_NAME between CONSTRAINT_SCHEMA and CONSTRAINT_NAME",
				capability.GeneratedColumns:                "this run predates the key. Measured separately on MariaDB 11.8.8: `CREATE TABLE gcx (n int, g int GENERATED ALWAYS AS (n + 1) STORED)` is accepted",
				capability.VirtualGeneratedColumns:         "this run predates the key. Measured separately on MariaDB 11.8.9: `CREATE TABLE gvx (n int, g int GENERATED ALWAYS AS (n + 1) VIRTUAL)` is accepted and information_schema.columns.EXTRA reads VIRTUAL GENERATED",
				capability.DeferrableConstraints:           "this run predates the key. Measured separately on MariaDB 11.8.8: the same constraint is error 1064",
			},
		},
	}
}

// constraintCommentCarried is why a line measured before the constraint
// comment key existed carries it rather than observing it.
const constraintCommentCarried = "this run predates the key and sent no COMMENT ON CONSTRAINT. The key " +
	"was measured on 2026-09-26 against PostgreSQL 14 and 18, YugabyteDB 2024.2, 2025.2 and 2026.1, " +
	"CockroachDB v25.4.16, v26.2.7 and v26.3.1 and the Spanner emulator behind PGAdapter 0.55.3, and " +
	"carried here from those runs (stokaro/ptah#3678)"

// mysqlConstraintCommentCarried is the same for a MySQL-family line, where the
// key is false because the grammar is absent rather than because a server
// refused it in a run.
const mysqlConstraintCommentCarried = "this run predates the key and sent no COMMENT ON CONSTRAINT. " +
	"MySQL and MariaDB have no statement that comments a constraint, so the key is false for the " +
	"family (stokaro/ptah#3678)"

// indexRoleCommentCarried is the reason a PostgreSQL line carries the index
// and the role comment keys: its run predates them.
const indexRoleCommentCarried = "this run predates the keys and sent no COMMENT ON INDEX or COMMENT ON ROLE. " +
	"The keys were measured on 2026-10-12 against PostgreSQL 18.6, YugabyteDB 2026.1.2, CockroachDB v26.3.2 " +
	"and the Spanner emulator behind PGAdapter 0.56.1, and carried here from those runs"

// mysqlIndexRoleCommentCarried is the same for a MySQL-family line, where the
// keys are false because the grammar is absent.
const mysqlIndexRoleCommentCarried = "this run predates the keys and sent no COMMENT ON INDEX or COMMENT ON " +
	"ROLE. MySQL and MariaDB write an index's comment into its definition and have no statement that " +
	"comments a role, so the keys are false for the family"

// enforcementAndMatchCarried is the reason a line carries the NOT ENFORCED
// and MATCH keys: its run predates them.
// routineReplacementCarried explains the routine replacement key, which no
// probe statement decides: it describes how Ptah's own plan replaces a
// routine, read off the planners, rather than anything a server answers.
const routineReplacementCarried = "no statement decides it: the key states how Ptah's plan replaces a modified " +
	"routine, by DROP and CREATE on MySQL and MariaDB and by CREATE OR REPLACE on the PostgreSQL family, " +
	"which is the planner's choice rather than the server's answer"

// sessionModeCarried explains the keys no probe statement decides because the
// connector reads them off the server when it connects: the session sql_mode
// and Oracle's MAX_STRING_SIZE. The probe's servers run the defaults, which
// every preset already describes.
const sessionModeCarried = "no statement decides it: the connector sets the key from the session's sql_mode, " +
	"the server's binary-log settings or the database's MAX_STRING_SIZE, and the probe's servers run the defaults, " +
	"which no preset marks"

const enforcementAndMatchCarried = "this run predates the key and sent no NOT ENFORCED or MATCH clause. " +
	"It was measured on 2026-09-27 against PostgreSQL 17.11 and 18.6, MySQL 8.4.11 and 9.7.2, " +
	"MariaDB 11.8.9, CockroachDB v26.3.2, YugabyteDB 2026.1.2 and SQLite 3.51, and carried here " +
	"from those runs (stokaro/ptah#3853)"

// disabledConstraintsCarried is the reason a line carries the disabled
// constraints key: its run predates the key and disabled no constraint.
const disabledConstraintsCarried = "this run predates the key and sent no NOCHECK CONSTRAINT. " +
	"It was measured on 2026-12-10: ALTER TABLE nc NOCHECK CONSTRAINT ck answers a syntax error " +
	"at or near \"NOCHECK\" on PostgreSQL 18.7 and ERROR 1064 on MySQL 26.10.0 and MariaDB 12.3.4, " +
	"and SQL Server 2025 records it in is_disabled (stokaro/ptah#7359)"

// publicationCarried is the reason a line carries the publication keys: its
// run predates them and created no publication.
const publicationCarried = "this run predates the key and created no publication. " +
	"It was measured on 2026-11-17 against PostgreSQL 16 and 18, where CREATE PUBLICATION ... " +
	"FOR TABLES IN SCHEMA is accepted and publish_generated_columns only on 18 (stokaro/ptah#5974)"

// columnConversionCarried is the reason a line carries the two keys of ALTER
// COLUMN ... TYPE ... USING: its run predates them and converted no column.
const columnConversionCarried = "this run predates the key and converted no column. It was measured on 2026-12-26 " +
	"against PostgreSQL 18 and YugabyteDB 2026.1, which convert an index key, a stored column and a primary key column, and against " +
	"CockroachDB 25.4.0, 26.2.15, 26.3.8 and 26.4.3, where only the last converts a column of a secondary index " +
	"and none a column of the primary key"

// invisibleIndexesCarried is the reason a line carries the invisible-index key:
// its run predates it.
const invisibleIndexesCarried = "this run predates the key and sent no invisible index. It was measured " +
	"on 2026-09-28 against MySQL 8.4.11, 9.7.2 and 26.7.0, which record `CREATE INDEX ... INVISIBLE` " +
	"as IS_VISIBLE NO, MariaDB 11.8.9, which records `CREATE INDEX ... IGNORED` as IGNORED YES, and " +
	"PostgreSQL 18.6, which answers a syntax error, and carried here from those runs (stokaro/ptah#3853)"

// viewOptionsCarried is why the two view option keys are carried on every
// measured line: the run named there predates them.
const viewOptionsCarried = "this run predates the keys and sent no view or materialized view WITH clause. " +
	"They were measured on 2026-11-05 against PostgreSQL 14.24, 15.19 and 18.6, YugabyteDB 2024.2.11 and " +
	"2026.1.2, CockroachDB v25.4.20, v26.2.11 and v26.3.2 and the Spanner emulator behind PGAdapter 0.56.1, " +
	"and carried here from those runs (stokaro/ptah#5017)"

// objectCommentCarried is why the five object-comment keys are carried on every
// measured line: the run named there predates them.
const objectCommentCarried = "this run predates the key and sent no COMMENT ON for a view, sequence, " +
	"type, domain or extension. The keys were measured on 2026-09-25 against PostgreSQL 14 and 18.6, " +
	"YugabyteDB 2024.2, 2025.2 and 2026.1, CockroachDB v25.4.16, v26.2.7 and v26.3.1 and the Spanner " +
	"emulator behind PGAdapter 0.55.3, and carried here from those runs (stokaro/ptah#3627)"

// routineCommentCarried is why the routine and relation comment keys are
// carried on every measured line: the run named there predates them.
const routineCommentCarried = "this run predates the key and sent no COMMENT ON for a function, procedure, " +
	"materialized view, trigger or policy. The keys were measured on 2026-09-26 against PostgreSQL 14 and 18, " +
	"YugabyteDB 2024.2, 2025.2 and 2026.1, CockroachDB v25.4.16, v26.2.7 and v26.3.1 and the Spanner emulator " +
	"behind PGAdapter 0.55.3, and carried here from those runs (stokaro/ptah#3646)"

// schemaChangeCarried is why the keys about holding and changing a table are
// carried on every measured line: the run named there predates them. The probe
// asks them on every run through its schema-change experiments, each of which
// proves an accepted change by using it, and the value here is the preset's.
const schemaChangeCarried = "this run predates the key and sent no schema-change experiment; the probe " +
	"asks it on every run through those experiments, and the value here is the preset's"

// typeKeyCarried is why the keys about YDB's column types and asynchronous
// indexes are carried on every measured line: the run named there predates them. The probe
// asks them on every run through its type experiments, and the value here is
// the preset's.
const typeKeyCarried = "this run predates the key and sent no type experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// queryKeyCarried is why the keys the query builder reads are carried on every
// measured line: the run named there predates them. The probe asks them on
// every run through its query experiments, each of which reads back what the
// statement returned, and the value here is the preset's.
const queryKeyCarried = "this run predates the key and sent no query experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// indexKeyCarried is why the keys about planning a renamed index and an index's
// partitioning are carried on every measured line: the run named there
// predates them. The probe asks them on every run through its index
// experiments, and the value here is the preset's.
const indexKeyCarried = "this run predates the key and sent no index experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// vectorKeyCarried is why the keys about YDB's vector index are carried on
// every measured line: the run named there predates them. The probe asks them
// on every run through its vector experiments, whose statements every engine
// but YDB refuses, and the value here is the preset's.
const vectorKeyCarried = "this run predates the key and sent no vector index experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// viewKeyCarried is why the key about replacing a view in one statement is
// carried on every measured line: the run named there predates it. The probe
// asks it on every run through its view experiment, which reads the replaced
// view back, and the value here is the preset's.
const viewKeyCarried = "this run predates the key and sent no view-replacement experiment; the probe asks it " +
	"on every run through that experiment, and the value here is the preset's"

// topicKeyCarried is why the key about standalone YDB topics is carried on
// every measured line: the run named there predates it. The probe asks it on
// every run through its topic experiment, and the value here is the preset's.
const topicKeyCarried = "this run predates the key and sent no topic experiment; the probe asks it " +
	"on every run through that experiment, and the value here is the preset's"

// commentAttributesCarried is why the key that keeps comments as YDB table
// attributes is carried on every measured line: the run named there predates
// it. The probe asks it on every run, and the value here is the preset's.
const commentAttributesCarried = "this run predates the key and sent no comment-attribute experiment; the " +
	"probe asks it on every run, and the value here is the preset's"

// serialKeyCarried is why the keys about a Serial column's sequence are
// carried on every measured line: the run named there predates them. The
// probe asks them on every run through its serial experiments, and the value
// here is the preset's.
const serialKeyCarried = "this run predates the key and sent no serial sequence experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// workloadKeyCarried is why the keys about YDB's resource pools, backup
// collections and streaming queries, and ClickHouse's workload entities, are
// carried on every measured line: the run named there predates them. Each
// names an object family only one engine has, the probe asks each on every
// run, and the value here is the preset's.
const workloadKeyCarried = "this run predates the key and sent no experiment for its object family; the " +
	"probe asks it on every run, and the value here is the preset's"

// columnFamilyKeyCarried is why the keys about a YDB row table's column
// families are carried on these lines: the run predates them. The probe asks
// them on every run, and the value here is the preset's.
const columnFamilyKeyCarried = "this run predates the key and sent no column family experiment; the probe asks " +
	"it on every run, and the value here is the preset's"

// changefeedKeyCarried is why the keys about a YDB changefeed and the
// consumers of its topic are carried on these lines: the run predates them.
const changefeedKeyCarried = "this run predates the key and sent no changefeed experiment; the probe asks " +
	"it on every run, and the value here is the preset's"

// accessKeyCarried is why the keys about role membership, its admin and
// inherit-and-set options, groups, grants on the database and relative grant
// paths are carried on every measured line: the run named there predates them.
// Each describes what Ptah's planner plans, so the probe declares them
// undecided on these engines, and the value here is the preset's.
const accessKeyCarried = "this run predates the key; the probe declares it undecided on this engine, " +
	"because what it names is a property of Ptah's planner, and the value here is the preset's"

// replicationKeyCarried is why the keys about a YDB async replication and a
// transfer are carried on these lines: the run predates them. The probe asks
// them on every run through its replication and transfer experiments, and the
// value here is the preset's.
const replicationKeyCarried = "this run predates the key and sent no replication or transfer experiment; the " +
	"probe asks it on every run, and the value here is the preset's"

// coordinationKeyCarried is why the key about YDB coordination nodes is
// carried on every measured line: the run named there predates it, and no
// statement can ask an engine other than YDB about an object only YDB has.
const coordinationKeyCarried = "this run predates the key; it names whether Ptah manages YDB coordination " +
	"nodes, which only YDB has, and the value here is the preset's"

// tableSettingKeyCarried is why the keys about a row table's partitioning, read
// replicas and key bloom filter are carried on every measured line: the run
// named there predates them. The probe asks them on every run through its
// table-setting experiments, and the value here is the preset's.
const tableSettingKeyCarried = "this run predates the key and sent no table-setting experiment; the probe asks it " +
	"on every run through those experiments, and the value here is the preset's"

// inlinePartitionsKeyCarried is why the inline partitions key is carried on
// every measured line. It names what the dialect's model holds, which no
// statement to the server decides, so the probe leaves it undecided and the
// value here is the preset's.
const inlinePartitionsKeyCarried = "the key names what Ptah's model holds, which the probe leaves undecided; " +
	"the value here is the preset's"

// secondaryEngineKeyCarried is why the secondary engine key is carried on
// every measured line: the run named there predates it.
const secondaryEngineKeyCarried = "this run predates the key. Measured separately: `CREATE TABLE t (id int NOT NULL PRIMARY KEY, " +
	"n int NOT SECONDARY) SECONDARY_ENGINE=RAPID` is accepted on MySQL 8.0.16, 8.4.13 and 26.10.0, and is error 1064 on " +
	"MySQL 8.0.15, MariaDB 10.11.20 and MariaDB 12.3.3; no other engine has either clause"

// userAggregatesKeyCarried is why the user aggregates key is carried on every
// measured line: the run named there predates it.
const indexReplacementKeyCarried = "this run predates the key. Measured separately: MySQL 8.4.13 and 26.10.0 and MariaDB 10.11.20 and " +
	"12.3.3 drop and add an index of one name in one ALTER TABLE, and no other engine has the statement"

const userAggregatesKeyCarried = "this run predates the key. Measured separately: CREATE AGGREGATE and CREATE OR REPLACE AGGREGATE are accepted on " +
	"PostgreSQL 12.22, 13 and 19 and on YugabyteDB 2026.1, PostgreSQL 11.16 refuses the replacement, CockroachDB 25.4.24 and 26.4.3 answer " +
	"`unimplemented: this syntax`, and no other engine has the statement"

// secretKeyCarried is why the secrets key is carried on every measured line:
// the run named there predates it, and the value here is the preset's.
// externalKeyCarried is why the external object keys are carried on every
// measured line: the run named there predates them, and the value here is
// the preset's.
const externalKeyCarried = "this run predates the key and sent no external object experiment; the probe asks " +
	"it on every run, and the value here is the preset's"

const secretKeyCarried = "this run predates the key and sent no secret experiment; the probe asks it on " +
	"every run, and the value here is the preset's"

// fullTextKeyCarried records that the historical runs predate this key.
const fullTextKeyCarried = "this run predates the YDB full-text key; the current probe asks its own DDL on every engine"

// columnStoreKeyCarried distinguishes new probes from the historical transcripts.
const columnStoreKeyCarried = "this run predates the YDB column-store keys; the current probe asks the YDB DDL on every engine"

// temporalKeysCarried is the reason a line carries the temporal keys key. The
// capability-matrix runs these lines come from predate it and sent no WITHOUT
// OVERLAPS or PERIOD clause; the key is measured by the probe plan of
// internal/capabilityprobe and by integration/temporal_keys_e2e_test.go
// (stokaro/ptah#6330).
const temporalKeysCarried = "these runs predate the key and sent no WITHOUT OVERLAPS or PERIOD clause; " +
	"the probe plan decides it on the next matrix run"
