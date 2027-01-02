package capabilityprobe

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// planFor returns the experiment table for a dialect, or false when the probe
// has none.
//
// A dialect with no plan is not a dialect that agrees with its preset. Every
// one of its rows is undecidable with that stated, which is the honest reading
// of "nobody wrote a decider for this yet".
func planFor(dialect string) (plan, bool) {
	normalized := platform.NormalizeDialect(dialect)
	family, ok := familyPlan(normalized)
	if !ok {
		return plan{}, false
	}
	withComments := withCommentAttributes(withConstraintComments(withObjectComments(family, normalized), normalized))
	withKeys := withInvisibleIndexes(withEnforcementAndMatch(withDeferrableKeys(withComments, normalized), normalized), normalized)
	withKeys = withTemporalKeys(withKeys, normalized)
	withKeys = withVirtualGeneratedColumns(withKeys, normalized)
	withKeys = withDropStoredGeneratedExpression(withKeys, normalized)
	withKeys = withMaintainPrivilege(withKeys, normalized)
	withKeys = withImmediateNewEnumValue(withKeys, normalized)
	withKeys = withStoredNullSafeComparison(withKeys, normalized)
	withKeys = withForeignKeyNameScope(withKeys, normalized)
	withKeys = withStoredQuotedNot(withKeys, normalized)
	withKeys = withRefreshDependency(withKeys, normalized)
	withKeys = withExternalRoutineLanguages(withKeys, normalized)
	withKeys = withSQLiteRenameUpdatesForeignKeys(withKeys, normalized)
	withTypes := withTypeKeys(withColumnConversionKeys(withSchemaChanges(withKeys, normalized), normalized), normalized)
	withFamilies := withViewOptionKeys(withViewKeys(withSerialKeys(withIndexKeys(withQueryKeys(withTypes, normalized), normalized)), normalized), normalized)
	withColumnFamilies := withPublicationKeys(withColumnFamilyKeys(withFamilies, normalized))
	withChangefeeds := withTopicKeys(withAccessKeys(withChangefeedKeys(withColumnFamilies, normalized)), normalized)
	withObjects := withCoordinationNodes(withReplicationKeys(withChangefeeds, normalized))
	withTableSettings := withTableSettingKeys(withObjects, normalized)
	withWorkloads := withWorkloadEntities(withWorkloadKeys(withFullTextKeys(withVectorKeys(withTableSettings, normalized), normalized)), normalized)
	withWorkloads = withIndexReplacement(withUserAggregates(withSecondaryEngine(withWorkloads)), normalized)
	return withSessionModeKeys(withRoutineReplacement(withColumnStoreKeys(withExternalKeys(withSecretKeys(withWorkloads)), normalized))), true
}

// A DO block runs all three commands in one transaction. Reading the
// label distinguishes a successful ADD VALUE from permission to use it.
func withImmediateNewEnumValue(p plan, dialect string) plan {
	key := capability.ImmediateNewEnumValue
	if dialect != platform.Postgres {
		p.undecided[key] = "Ptah applies the immediate enum label exception only to native PostgreSQL"
		return p
	}
	p.experiments = append(p.experiments, acceptance(key, nil,
		`DO $$ BEGIN CREATE TYPE p_ine AS ENUM ('a'); ALTER TYPE p_ine ADD VALUE 'b'; PERFORM 'b'::p_ine; END $$`))
	return p
}

func withDropStoredGeneratedExpression(p plan, dialect string) plan {
	key := capability.DropStoredGeneratedExpression
	if dialect != platform.Postgres {
		p.undecided[key] = "Ptah uses this DROP EXPRESSION spelling only for native PostgreSQL stored generated columns"
		return p
	}
	p.experiments = append(p.experiments, experiment{
		decides:  []capability.Capability{key},
		requires: []capability.Capability{capability.GeneratedColumns},
		setup: []string{
			"CREATE TABLE dge (n int, g int GENERATED ALWAYS AS (n + 1) STORED)",
			"INSERT INTO dge (n) VALUES (2)",
		},
		decide: recordedExperiment(key, nil, "ALTER TABLE dge ALTER COLUMN g DROP EXPRESSION",
			"SELECT COUNT(*) FROM dge WHERE n = 2 AND g = 3").decide,
	})
	return p
}

// familyPlan returns the experiments a dialect's family answers, before the
// comment keys every dialect answers the same way for its kind are added.
func familyPlan(dialect string) (plan, bool) {
	switch dialect {
	case platform.Postgres, platform.CockroachDB, platform.YugabyteDB:
		return postgresFamilyPlan(dialect), true
	case platform.MySQL, platform.MariaDB:
		return mysqlFamilyPlan(dialect), true
	case platform.ClickHouse:
		return clickHousePlan(), true
	case platform.Oracle:
		return oraclePlan(), true
	case platform.SQLServer:
		return sqlServerPlan(), true
	case platform.SQLite:
		return sqlitePlan(), true
	default:
		return plan{}, false
	}
}

// tableSpelling writes throwaway tables for one dialect. The zero value is the
// PostgreSQL spelling, which is what Postgres, CockroachDB and YugabyteDB have
// always been measured with.
type tableSpelling struct {
	// engine is the storage clause a dialect requires after the column list,
	// with %s standing for the key column. ClickHouse has no default engine for
	// a CREATE TABLE and refuses one without it.
	engine string
}

// table spells a throwaway table. key names the column the storage clause of a
// dialect that requires one orders by, and is unused where it does not.
func (t tableSpelling) table(name, columns, key string) string {
	if t.engine != "" {
		return fmt.Sprintf("CREATE TABLE %s (%s) %s", name, columns, fmt.Sprintf(t.engine, key))
	}
	return fmt.Sprintf("CREATE TABLE %s (%s)", name, columns)
}

// droppableConstraint spells a table carrying one named UNIQUE constraint, and
// the statement that drops it. What the experiment decides is whether a named
// constraint can be dropped generically.
func (t tableSpelling) droppableConstraint(table, constraint string) (setup []string, drop string) {
	clause := fmt.Sprintf("CONSTRAINT %s UNIQUE (n)", constraint)
	return []string{t.table(table, "n int, "+clause, "n")},
		fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT %s", table, constraint)
}

// uniquelyReferenced spells a table whose column can be the target of a foreign
// key through a UNIQUE table constraint.
func (t tableSpelling) uniquelyReferenced(table, constraint, column string) []string {
	return []string{t.table(table, fmt.Sprintf("%s int NOT NULL, CONSTRAINT %s UNIQUE (%s)", column, constraint, column), column)}
}

// deleteColumnListExperiment asks for the column list on ON DELETE SET NULL,
// which PostgreSQL grew in 15. A single-column key naming its own column is the
// smallest statement that carries the list, and the older lines refuse it at
// the "(" (stokaro/ptah#3562).
func deleteColumnListExperiment(t tableSpelling) experiment {
	return acceptance(capability.ForeignKeyDeleteColumnList,
		append(t.uniquelyReferenced("fdp", "fdp_uq", "id"), t.table("fdc", "n int, id int", "n")),
		"ALTER TABLE fdc ADD CONSTRAINT fdc_fk FOREIGN KEY (id) REFERENCES fdp (id) ON DELETE SET NULL (id)",
	)
}

// notNullNameProbe asks whether the target reports back the name written on a
// NOT NULL constraint.
//
// It lives outside postgresFamilyPlan because that function is at its length
// budget. The inspection names the constraint the CREATE wrote rather than
// counting rows: PostgreSQL 18 invents a name for every unnamed NOT NULL, so a
// count answers a different question (stokaro/ptah#2161).
func notNullNameProbe() experiment {
	return storedNotNullName(nil,
		"CREATE TABLE nnn (id int CONSTRAINT nnn_named NOT NULL)",
		"SELECT COUNT(*) FROM pg_constraint WHERE conrelid = 'nnn'::regclass AND conname = 'nnn_named'",
	)
}

// rowDeletionPolicyProbe asks whether the target STORES a row deletion policy.
//
// It lives outside postgresFamilyPlan because that function is at its length
// budget, and because the statement and the projection belong together: the
// inspection is the one internal/dbschema/postgres reads, so a server that
// cannot answer it is one whose policy Ptah could never read back
// (stokaro/ptah#2236).
func rowDeletionPolicyProbe() experiment {
	return storedRowDeletionPolicy(nil,
		"CREATE TABLE rdp (id bigint PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL) "+
			"TTL INTERVAL '30 days' ON created_at",
		"SELECT COUNT(*) FROM information_schema.tables "+
			"WHERE table_name = 'rdp' AND COALESCE(row_deletion_policy_expression, '') <> ''",
	)
}

// postgresFamilyPlan shares experiments across the PostgreSQL wire family.
// Each experiment creates its own objects in the session's throwaway schema.
// Only the table spelling depends on the dialect.
func postgresFamilyPlan(dialect string) plan {
	t := tableSpelling{}
	dcgSetup, dcgDrop := t.droppableConstraint("dcg", "dcg_uq")
	experiments := []experiment{
		acceptance(capability.DropConstraintGeneric, dcgSetup, dcgDrop),
		{
			decides:  []capability.Capability{capability.DropConstraintIfExists},
			requires: []capability.Capability{capability.DropConstraintGeneric},
			setup:    []string{t.table("dcie", "n int", "n")},
			decide: guarded(capability.DropConstraintIfExists, nil,
				[]string{"ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent"},
				"ALTER TABLE dcie DROP CONSTRAINT dcie_absent",
			).decide,
		},
		guarded(capability.DropIndexIfExists, nil,
			[]string{"DROP INDEX IF EXISTS dii_absent"},
			"DROP INDEX dii_absent",
		),
		// The guard on an object rather than on a constraint or an index. The
		// unguarded control is what makes the acceptance readable: a server
		// that also drops an absent table without complaint has not shown a
		// guard, and `guarded` refuses to decide there.
		guarded(capability.ObjectExistenceGuards, nil,
			[]string{"DROP TABLE IF EXISTS oeg_absent"},
			"DROP TABLE oeg_absent",
		),
		enforced(capability.CheckConstraintsEnforced,
			[]string{t.table("cce", "n int, CONSTRAINT cce_ck CHECK (n > 0)", "n")},
			"INSERT INTO cce (n) VALUES (1)",
			"INSERT INTO cce (n) VALUES (-1)",
		),
		acceptance(capability.DropCheckClause,
			[]string{t.table("dcc", "n int, CONSTRAINT dcc_ck CHECK (n > 0)", "n")},
			"ALTER TABLE dcc DROP CHECK dcc_ck",
		),
		acceptance(capability.EnumInlineColumn, nil,
			"CREATE TABLE eic (c ENUM('a','b'))",
		),
		acceptance(capability.EnumCustomType, nil,
			"CREATE TYPE ect AS ENUM ('a','b')",
		),
		concurrentIndex(capability.CreateIndexConcurrently,
			[]string{t.table("cic", "n int", "n")},
			"CREATE INDEX CONCURRENTLY cic_one ON cic (n)",
			"CREATE INDEX CONCURRENTLY cic_two ON cic (n)",
		),
		concurrentIndex(capability.DropIndexConcurrently,
			[]string{
				t.table("dic", "n int", "n"),
				"CREATE INDEX dic_one ON dic (n)",
				"CREATE INDEX dic_two ON dic (n)",
			},
			"DROP INDEX CONCURRENTLY dic_one",
			"DROP INDEX CONCURRENTLY dic_two",
		),
		indexIncludeSPGiST(
			[]string{t.table("iis", "k text, payload int", "k")},
			"CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload)",
			`SELECT COUNT(*)
			 FROM pg_catalog.pg_index AS i
			 JOIN pg_catalog.pg_class AS idx ON idx.oid = i.indexrelid
			 JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
			 JOIN pg_catalog.pg_namespace AS ns ON ns.oid = idx.relnamespace
			 WHERE ns.nspname = current_schema()
			   AND idx.relname = 'iis_idx'
			   AND am.amname = 'spgist'
			   AND i.indnkeyatts = 1
			   AND i.indnatts = 2`,
		),
		acceptance(capability.Views,
			[]string{t.table("vsrc", "n int", "n")},
			"CREATE VIEW vw AS SELECT n FROM vsrc",
		),
		storedResult(capability.MaterializedViews,
			[]string{t.table("mvs", "n int", "n")},
			"CREATE MATERIALIZED VIEW mvw AS SELECT COUNT(*) AS c FROM mvs",
			"SELECT c FROM mvw",
			"INSERT INTO mvs (n) VALUES (1)",
		),
		acceptance(capability.Functions, nil,
			"CREATE FUNCTION fn() RETURNS int LANGUAGE sql AS 'SELECT 1'",
		),
		// A procedure is the same routine object with its return type removed,
		// and the statement is the one thing that separates the two keys. It is
		// asked rather than declared because the answers differ across this
		// family: PostgreSQL and CockroachDB take it, Spanner's PostgreSQL
		// interface does not (stokaro/ptah#1722).
		acceptance(capability.Procedures, nil,
			"CREATE PROCEDURE pr() LANGUAGE sql AS 'SELECT 1'",
		),
		all(capability.Triggers,
			[]string{t.table("trg_t", "n int", "n")},
			"CREATE FUNCTION trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
			"CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION trg_fn()",
		),
		{
			decides:  []capability.Capability{capability.CreateOrReplaceTrigger},
			requires: []capability.Capability{capability.Triggers},
			setup: []string{
				t.table("cort_t", "n int", "n"),
				"CREATE FUNCTION cort_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
			},
			decide: acceptance(capability.CreateOrReplaceTrigger, nil,
				"CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW EXECUTE FUNCTION cort_fn()",
			).decide,
		},
		// The three catalog keys below are decided by asking the catalog the
		// question Ptah's reader asks it. Measured on the Cloud Spanner
		// emulator through PGAdapter 0.55.2, which refuses all three while
		// PostgreSQL accepts them (stokaro/ptah#942).
		acceptanceNote(capability.PostgresCatalogFunctions, nil,
			"SELECT obj_description(2200, 'pg_namespace')",
			"pg_catalog's introspection helpers; Spanner answers "+
				"`The Postgres Type is not supported: name`",
		),
		acceptanceNote(capability.CatalogRowStatistics, nil,
			"SELECT 1 FROM pg_stat_all_tables LIMIT 1",
			"the planner statistics view; Spanner answers "+
				"`relation \"pg_stat_all_tables\" does not exist`",
		),
		acceptanceNote(capability.CatalogDependencies, nil,
			"SELECT 1 FROM pg_depend LIMIT 1",
			"the dependency table the user-defined-type read joins; naming the "+
				"type system instead was refuted by CockroachDB, which refuses "+
				"CREATE DOMAIN and accepts a composite type",
		),
		acceptanceNote(capability.CatalogDefaultPrivileges, nil,
			"SELECT 1 FROM pg_default_acl LIMIT 1",
			"the relation the cleanup reads ALTER DEFAULT PRIVILEGES grants "+
				"from; Spanner answers `relation \"pg_default_acl\" does not exist`",
		),
		catalogTriggerDefinitions(),
		acceptance(capability.GeneratedColumns, nil,
			t.table("gcx", "n int, g int GENERATED ALWAYS AS (n + 1) STORED", "n"),
		),
		{
			// The setup IS the generated-column clause, so a target without it
			// cannot be asked this question at all -- YugabyteDB 2024.2 is the
			// declared line where that happens (stokaro/ptah#916).
			decides:  []capability.Capability{capability.AlterGeneratedColumnExpression},
			requires: []capability.Capability{capability.GeneratedColumns},
			setup:    []string{t.table("agc", "n int, g int GENERATED ALWAYS AS (n + 1) STORED", "n")},
			decide: acceptance(capability.AlterGeneratedColumnExpression, nil,
				"ALTER TABLE agc ALTER COLUMN g SET EXPRESSION AS (n + 2)",
			).decide,
		},
		all(capability.RowLevelSecurity,
			[]string{t.table("rls", "n int", "n")},
			"ALTER TABLE rls ENABLE ROW LEVEL SECURITY",
			"CREATE POLICY rls_p ON rls USING (true)",
		),
		roleManagement(t.table("rm_t", "n int", "n")),
		foreignKeys(
			[]string{
				"CREATE TABLE fk_parent (id int PRIMARY KEY)",
				t.table("fk_child", "id int", "id"),
			},
			"ALTER TABLE fk_child ADD CONSTRAINT fk_child_fk FOREIGN KEY (id) REFERENCES fk_parent (id)",
			"INSERT INTO fk_parent (id) VALUES (1)",
			"INSERT INTO fk_child (id) VALUES (1)",
			"INSERT INTO fk_child (id) VALUES (99)",
		),
		referencePolicy(referencePolicyStatements{
			setup: append(t.uniquelyReferenced("fkp_uni", "fkp_uni_uq", "k"),
				t.table("fkp_idx", "k int NOT NULL", "k"),
				"CREATE INDEX fkp_idx_k ON fkp_idx (k)",
				t.table("fkp_none", "k int NOT NULL", "k"),
				t.table("fkp_c0", "k int", "k"),
				t.table("fkp_c1", "k int", "k"),
				t.table("fkp_c2", "k int", "k"),
			),
			unique:  "ALTER TABLE fkp_c0 ADD CONSTRAINT fkp_s0 FOREIGN KEY (k) REFERENCES fkp_uni (k)",
			indexed: "ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k)",
			bare:    "ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k)",
		}),
		all(capability.Sequences, nil,
			"CREATE SEQUENCE sq",
			"CREATE TABLE ser (id SERIAL PRIMARY KEY)",
		),
		// The restriction beside the key above. Acceptance of a bare
		// CREATE SEQUENCE says nothing about the option clauses, and Spanner's
		// PostgreSQL interface takes the first and refuses the second:
		// `Optional clause <increment> is not supported in <CREATE SEQUENCE>
		// statement`. The bare form is the control, so a server that refuses
		// every CREATE SEQUENCE reads as undecidable rather than as restricted
		// (stokaro/ptah#1856).
		enforced(capability.SequenceStartCounterOnly, nil,
			"CREATE SEQUENCE sso_ok",
			"CREATE SEQUENCE sso_no INCREMENT BY 2",
		),
		// The three user-type kinds are asked separately because they do not
		// travel together: CockroachDB v26.2.5 takes a composite and answers
		// "not yet implemented" to a domain and to a range
		// (stokaro/ptah#1717).
		all(capability.DomainTypes, nil,
			"CREATE DOMAIN utp_dom AS TEXT",
		),
		all(capability.CompositeTypes, nil,
			"CREATE TYPE utp_comp AS (a bigint, b TEXT)",
		),
		all(capability.RangeTypes, nil,
			"CREATE TYPE utp_range AS RANGE (SUBTYPE = bigint)",
		),
		schemaComments(),
		acceptance(capability.XMLType, nil,
			t.table("xmlt", "c XML", "c"),
		),
		advisoryLocks(),
		// The one key in this plan whose expected answer is FALSE on
		// ClickHouse's statement, asked here because the registry answers for
		// every dialect and a key nobody asks about is a key nobody measured.
		// A server without it answers with a syntax error, which is the same
		// answer this experiment records anywhere else.
		acceptanceNote(capability.CheckGrantStatement, nil,
			"CHECK GRANT SELECT ON *.*",
			"the statement is ClickHouse's; a server without it refuses the syntax",
		),
		// The catalog view MySQL added in 8.0.13, asked as a catalog question
		// rather than a version comparison. PostgreSQL, CockroachDB and SQL
		// Server have the SQL-standard view too; MariaDB, ClickHouse and
		// Spanner answer `Unknown table` or `does not exist`, all measured
		// (stokaro/ptah#916 item 3).
		// The recursive form of a catalog read, asked as its own question
		// because the PostgreSQL family splits on it for a reason outside SQL.
		// Cloud Spanner's PostgreSQL interface answers a catalog reference by
		// prepending its own `WITH pg_class AS (...)`, which merges with a
		// plain WITH and collides with a RECURSIVE one; measured on the
		// emulator through PGAdapter 0.55.2, this statement answers `syntax
		// error at or near "m"` while the same query without RECURSIVE
		// succeeds (stokaro/ptah#1811).
		// The relation that records partition parentage, asked as a catalog
		// question. Every real PostgreSQL-family engine has it; Cloud Spanner's
		// PostgreSQL interface answers `relation "pg_inherits" does not exist`
		// (stokaro/ptah#1811).
		acceptanceNote(capability.CatalogPartitions, nil,
			"SELECT 1 FROM pg_inherits LIMIT 1",
			"the catalog recording which table is a partition of which",
		),
		acceptanceNote(capability.CatalogRecursiveCTE, nil,
			"WITH RECURSIVE m AS (SELECT relname FROM pg_class) SELECT relname FROM m LIMIT 1",
			"a recursive CTE that also reads the catalogs",
		),
		acceptanceNote(capability.CatalogViewDependencies, nil,
			"SELECT 1 FROM information_schema.view_table_usage LIMIT 1",
			"the catalog naming the tables a view reads",
		),
		// The deferral clause on a foreign key, asked as its own question
		// because the PostgreSQL family splits on it: CockroachDB refuses every
		// form while PostgreSQL and YugabyteDB accept them (stokaro/ptah#1624).
		// UNIQUE as a CONSTRAINT rather than only as a unique index, which the
		// Spanner interface in this family refuses. capability.UniqueConstraints
		// carries the measurement (stokaro/ptah#2585).
		acceptance(capability.UniqueConstraints, nil, t.table("uqc", "n int NOT NULL, CONSTRAINT uqc_uq UNIQUE (n)", "n")),
		// The NULLS [NOT] DISTINCT clause, asked as a unique INDEX rather than
		// a unique constraint because this family splits on the constraint
		// spelling and not on the clause: the Spanner interface refuses
		// CONSTRAINT ... UNIQUE outright, so asking through it would answer a
		// question about capability.UniqueConstraints instead of this one.
		// PostgreSQL grew the clause in 15, so the older line answers no here
		// rather than being told so (stokaro/ptah#2820).
		acceptance(capability.UniqueNullsDistinctClause,
			[]string{t.table("ndc", "n int", "n")},
			"CREATE UNIQUE INDEX ndc_uq ON ndc (n) NULLS NOT DISTINCT",
		),
		// The two halves of the online constraint, asked as one experiment
		// because either half alone is useless: a constraint added NOT VALID
		// that nothing can validate stays unenforced over the rows that were
		// already there.
		all(capability.AddConstraintNotValid,
			[]string{t.table("nvc", "n int", "n")},
			"ALTER TABLE nvc ADD CONSTRAINT nvc_ck CHECK (n > 0) NOT VALID",
			"ALTER TABLE nvc VALIDATE CONSTRAINT nvc_ck",
		),
		// Asked rather than declared: the clause is MySQL's, and a server that
		// took it would mean Ptah could write it here too.
		acceptance(capability.AlterTableAlgorithmLock,
			[]string{t.table("aal", "n int", "n")},
			"ALTER TABLE aal ADD COLUMN m int, ALGORITHM=INPLACE, LOCK=NONE",
		),
		instantColumnPosition(t.table("iap", "n int, v int", "n")),
		deleteColumnListExperiment(t),
		acceptance(capability.DeferrableConstraints,
			append(t.uniquelyReferenced("dfp", "dfp_uq", "id"), t.table("dfc", "n int, id int", "n")),
			"ALTER TABLE dfc ADD CONSTRAINT dfc_fk FOREIGN KEY (id) REFERENCES dfp (id) DEFERRABLE INITIALLY DEFERRED",
		),
		// The MariaDB extension to the standard CHECK_CONSTRAINTS view, asked
		// as a catalog question. Selecting the column IS the question: a
		// server without it answers `Unknown column` and one with it returns
		// rows, so no version comparison is involved (stokaro/ptah#916 item 3).
		acceptanceNote(capability.CatalogCheckConstraintTableName, nil,
			"SELECT table_name FROM information_schema.check_constraints LIMIT 1",
			"the CHECK_CONSTRAINTS column that names the declaring table",
		),
		// Renaming a column in place. The statement is the one SQLite's
		// renderer emits, asked here because the registry answers for every
		// dialect (stokaro/ptah#916 item 3).
		acceptance(capability.RenameColumnClause,
			[]string{t.table("rnc", "a int", "a"), t.table("rnc_t", "n int, b int", "n")},
			"ALTER TABLE rnc_t RENAME COLUMN b TO c",
		),
		renameTable(t.table("rnt", "n int", "n")),
		// The one key in this plan whose expected answer is FALSE on
		// PostgreSQL itself, so the usual reading of a verdict is inverted:
		// a refusal here is PostgreSQL behaving as its preset says, and an
		// ACCEPTANCE is what marks a CockroachDB line.
		//
		// The statement is the reproducer stokaro/ptah#1027 was filed with. It
		// names ttl_expiration_expression rather than ttl_expire_after because
		// the server rewrites an interval on the way in, so the expression is
		// the enabler whose stored value reads back exactly as sent.
		rowDeletionPolicyProbe(),
		notNullNameProbe(),
		storedRowTTL(nil,
			"CREATE TABLE ttlp (id int PRIMARY KEY, expires_at TIMESTAMPTZ) "+
				"WITH (ttl_expiration_expression = 'expires_at')",
			// This is the projection internal/dbschema/postgres reads, on
			// purpose: the probe should ask the question the reader asks, so a
			// server the reader could not read is one this key reports false
			// for. The Spanner PostgreSQL interface serves pg_class from a
			// shim over information_schema and refuses both `current_schema()`
			// and a text[] cast, so it lands in exactly that branch.
			//
			`SELECT COUNT(*)
			 FROM pg_catalog.pg_class
			 WHERE relname = 'ttlp' AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())
			   AND COALESCE(array_to_json(reloptions)::text, '[]') LIKE '%ttl_expiration_expression%'`,
		),
	}
	return plan{experiments: append(experiments, noCheck(t.table("dsc", "n int, CONSTRAINT dsc_ck CHECK (n > 0)", "n"))), undecided: postgresFamilyUndecided()}
}

// postgresFamilyUndecided names the keys this family's probe cannot answer,
// and why each one is a question no statement it sends can settle. It is
// separate from postgresFamilyPlan because it is a different kind of statement
// -- what the probe declines to measure, rather than what it measures.
func postgresFamilyUndecided() map[capability.Capability]string {
	return withoutOracleCatalog(map[capability.Capability]string{
		// The probe connects as ONE account and cannot ask whether a privilege
		// EXISTS without being able to grant it: a server that refuses
		// `GRANT SHOW_ROUTINE` because the privilege is unknown and one that
		// refuses it because the grantee is not there answer the same way to an
		// acceptance test, and this harness reads acceptance rather than error
		// text. The threshold is MySQL 8.0.20 and the ladder carries it
		// (stokaro/ptah#916 item 3).
		capability.DDLInsideTransaction: "the key names whether the server takes a schema statement inside an explicit transaction, " +
			"which is a property of the wrapper the migrator opens rather than of any statement this probe sends",
		capability.MigrationLockTimeout: "the key names a runtime policy the migrator applies around a migration; " +
			"this server accepting a lock timeout statement says nothing about whether Ptah sets and restores it",
		capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration; " +
			"this server accepting a statement timeout statement says nothing about whether Ptah sets and restores it",
		capability.TransactionalDDL: "the key names whether a failed migration rolls back as a unit, which is the engine's DDL semantics rather than one statement's answer",
		capability.ShowRoutinePrivilege: "the probe cannot ask whether a privilege exists without granting it, " +
			"and an acceptance test cannot separate an unknown privilege from an absent grantee",
		capability.RowDeletionPolicyEpochColumn: "the key names YDB's TTL on an integer column counting a unit since " +
			"the Unix epoch; Spanner's TTL clause has no unit and reads a timestamp column, and the other engines of " +
			"this family have no such clause, so no statement in this dialect's spelling asks the question",
		// The key is decided by an EXTENSION on the connection rather than by a
		// version line. Every PostgreSQL image on this ladder answers
		// `function create_hypertable(unknown, unknown) does not exist`, and
		// that is the absence of TimescaleDB rather than anything about the
		// server's version or about Ptah's support -- so an acceptance test
		// here would record a refusal that means something else.
		capability.Hypertables: "the key names TimescaleDB hypertables, and TimescaleDB is an extension " +
			"rather than a version line; a PostgreSQL image without it refuses create_hypertable for the " +
			"extension's absence, which is a different question from the one the key asks",
		capability.ContinuousAggregates: "the key names TimescaleDB continuous aggregates, for the same " +
			"reason: a PostgreSQL image without the extension refuses CREATE MATERIALIZED VIEW WITH " +
			"(timescaledb.continuous) for the extension's absence",
	})
}

// mysqlFamilyPlan is the statement table for MySQL and MariaDB.
func mysqlFamilyPlan(dialect string) plan {
	experiments := []experiment{
		acceptance(capability.DropConstraintGeneric,
			[]string{"CREATE TABLE dcg (n int, CONSTRAINT dcg_uq UNIQUE (n))"},
			"ALTER TABLE dcg DROP CONSTRAINT dcg_uq",
		),
		{
			decides:  []capability.Capability{capability.DropConstraintIfExists},
			requires: []capability.Capability{capability.DropConstraintGeneric},
			setup:    []string{"CREATE TABLE dcie (n int)"},
			// The key names two spellings, and a probe that tests only the
			// first reports the row as agreeing while half of what the flag
			// gates went unmeasured: the MySQL-family renderer puts the same
			// guard on the FOREIGN KEY branch.
			decide: guarded(capability.DropConstraintIfExists, nil,
				[]string{
					"ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent",
					"ALTER TABLE dcie DROP FOREIGN KEY IF EXISTS dcie_absent_fk",
				},
				"ALTER TABLE dcie DROP CONSTRAINT dcie_absent",
			).decide,
		},
		guarded(capability.DropIndexIfExists,
			[]string{"CREATE TABLE dii (n int)"},
			[]string{"DROP INDEX IF EXISTS dii_absent ON dii"},
			"DROP INDEX dii_absent ON dii",
		),
		// The guard on an object rather than on a constraint or an index. The
		// unguarded control is what makes the acceptance readable: a server
		// that also drops an absent table without complaint has not shown a
		// guard, and `guarded` refuses to decide there.
		guarded(capability.ObjectExistenceGuards, nil,
			[]string{"DROP TABLE IF EXISTS oeg_absent"},
			"DROP TABLE oeg_absent",
		),
		enforced(capability.CheckConstraintsEnforced,
			[]string{"CREATE TABLE cce (n int, CONSTRAINT cce_ck CHECK (n > 0))"},
			"INSERT INTO cce (n) VALUES (1)",
			"INSERT INTO cce (n) VALUES (-1)",
		),
		acceptance(capability.DropCheckClause,
			[]string{"CREATE TABLE dcc (n int, CONSTRAINT dcc_ck CHECK (n > 0))"},
			"ALTER TABLE dcc DROP CHECK dcc_ck",
		),
		acceptance(capability.EnumInlineColumn, nil,
			"CREATE TABLE eic (c ENUM('a','b'))",
		),
		acceptance(capability.EnumCustomType, nil,
			"CREATE TYPE ect AS ENUM ('a','b')",
		),
		concurrentIndex(capability.CreateIndexConcurrently,
			[]string{"CREATE TABLE cic (n int)"},
			"CREATE INDEX CONCURRENTLY cic_one ON cic (n)",
			"CREATE INDEX CONCURRENTLY cic_two ON cic (n)",
		),
		concurrentIndex(capability.DropIndexConcurrently,
			[]string{
				"CREATE TABLE dic (n int)",
				"CREATE INDEX dic_one ON dic (n)",
				"CREATE INDEX dic_two ON dic (n)",
			},
			"DROP INDEX CONCURRENTLY dic_one ON dic",
			"DROP INDEX CONCURRENTLY dic_two ON dic",
		),
		uninspectableIndexIncludeSPGiST(
			[]string{"CREATE TABLE iis (k VARCHAR(255), payload INT)"},
			"CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload)",
		),
		acceptance(capability.Views,
			[]string{"CREATE TABLE vsrc (n int)"},
			"CREATE VIEW vw AS SELECT n FROM vsrc",
		),
		storedResult(capability.MaterializedViews,
			[]string{"CREATE TABLE mvs (n int)"},
			"CREATE MATERIALIZED VIEW mvw AS SELECT COUNT(*) AS c FROM mvs",
			"SELECT c FROM mvw",
			"INSERT INTO mvs (n) VALUES (1)",
		),
		acceptance(capability.Functions, nil,
			"CREATE FUNCTION fn() RETURNS INT DETERMINISTIC RETURN 1",
		),
		// No RETURNS clause: that is the grammar difference the key names, and
		// the catalog agrees -- a procedure's DTD_IDENTIFIER is NULL where a
		// function's carries the type (stokaro/ptah#1722).
		acceptance(capability.Procedures, nil,
			"CREATE PROCEDURE pr() SELECT 1",
		),
		acceptance(capability.Triggers,
			[]string{"CREATE TABLE trg_t (n int)"},
			"CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW SET NEW.n = NEW.n",
		),
		{
			decides:  []capability.Capability{capability.CreateOrReplaceTrigger},
			requires: []capability.Capability{capability.Triggers},
			setup:    []string{"CREATE TABLE cort_t (n int)"},
			decide: acceptance(capability.CreateOrReplaceTrigger, nil,
				"CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW SET NEW.n = NEW.n",
			).decide,
		},
		acceptance(capability.GeneratedColumns, nil,
			"CREATE TABLE gcx (n int, g int GENERATED ALWAYS AS (n + 1) STORED)",
		),
		{
			decides:  []capability.Capability{capability.AlterGeneratedColumnExpression},
			requires: []capability.Capability{capability.GeneratedColumns},
			setup:    []string{"CREATE TABLE agc (n int, g int GENERATED ALWAYS AS (n + 1) STORED)"},
			decide: acceptanceNote(capability.AlterGeneratedColumnExpression, nil,
				"ALTER TABLE agc ALTER COLUMN g SET EXPRESSION AS (n + 2)",
				"this key names PostgreSQL 17's SET EXPRESSION spelling, which is what was probed; "+
					"the MySQL family can change a generated column expression under its own "+
					"MODIFY COLUMN spelling, so a false row here means \"not this statement\", not \"not this ability\"",
			).decide,
		},
		all(capability.RowLevelSecurity,
			[]string{"CREATE TABLE rls (n int)"},
			"ALTER TABLE rls ENABLE ROW LEVEL SECURITY",
			"CREATE POLICY rls_p ON rls USING (true)",
		),
		foreignKeys(
			[]string{
				"CREATE TABLE fk_parent (id int PRIMARY KEY)",
				"CREATE TABLE fk_child (id int)",
			},
			"ALTER TABLE fk_child ADD CONSTRAINT fk_child_fk FOREIGN KEY (id) REFERENCES fk_parent (id)",
			"INSERT INTO fk_parent (id) VALUES (1)",
			"INSERT INTO fk_child (id) VALUES (1)",
			"INSERT INTO fk_child (id) VALUES (99)",
		),
		referencePolicy(referencePolicyStatements{
			setup: []string{
				"CREATE TABLE fkp_uni (k int NOT NULL, CONSTRAINT fkp_uni_uq UNIQUE (k))",
				"CREATE TABLE fkp_idx (k int NOT NULL)",
				"CREATE INDEX fkp_idx_k ON fkp_idx (k)",
				"CREATE TABLE fkp_none (k int NOT NULL)",
				"CREATE TABLE fkp_c0 (k int)",
				"CREATE TABLE fkp_c1 (k int)",
				"CREATE TABLE fkp_c2 (k int)",
			},
			unique:  "ALTER TABLE fkp_c0 ADD CONSTRAINT fkp_s0 FOREIGN KEY (k) REFERENCES fkp_uni (k)",
			indexed: "ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k)",
			bare:    "ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k)",
		}),
		acceptance(capability.XMLType, nil,
			"CREATE TABLE xmlt (c XML)",
		),
		all(capability.AdvisoryLocks, nil,
			"SELECT pg_advisory_lock(1)",
			"SELECT pg_advisory_unlock(1)",
		),
		// ClickHouse's statement, asked here because the registry answers for
		// every dialect and a key nobody asks about is a key nobody measured.
		// A server without it answers with a syntax error, which is the same
		// answer this experiment records anywhere else.
		acceptanceNote(capability.CheckGrantStatement, nil,
			"CHECK GRANT SELECT ON *.*",
			"the statement is ClickHouse's; a server without it refuses the syntax",
		),
		acceptanceNote(capability.CatalogViewDependencies, nil,
			"SELECT 1 FROM information_schema.view_table_usage LIMIT 1",
			"the catalog naming the tables a view reads",
		),
		// UNIQUE as a CONSTRAINT rather than only as a unique index. The MySQL
		// family spells it the standard way (stokaro/ptah#2585).
		acceptance(capability.UniqueConstraints, nil,
			"CREATE TABLE uqc (n int NOT NULL, CONSTRAINT uqc_uq UNIQUE (n))",
		),
		// The NULLS [NOT] DISTINCT clause. Asked rather than assumed because
		// the refusal Ptah renders rests on it (stokaro/ptah#2820).
		acceptance(capability.UniqueNullsDistinctClause,
			[]string{"CREATE TABLE ndc (n int)"},
			"CREATE UNIQUE INDEX ndc_uq ON ndc (n) NULLS NOT DISTINCT",
		),
		// The MySQL family spells the table the same way, so the statement is
		// the same question.
		// The PostgreSQL column list on ON DELETE SET NULL (stokaro/ptah#3562).
		acceptance(capability.ForeignKeyDeleteColumnList,
			[]string{
				"CREATE TABLE fdp (id int NOT NULL, CONSTRAINT fdp_uq UNIQUE (id))",
				"CREATE TABLE fdc (n int, id int)",
			},
			"ALTER TABLE fdc ADD CONSTRAINT fdc_fk FOREIGN KEY (id) REFERENCES fdp (id) ON DELETE SET NULL (id)",
		),
		acceptance(capability.DeferrableConstraints,
			[]string{
				"CREATE TABLE dfp (id int NOT NULL, CONSTRAINT dfp_uq UNIQUE (id))",
				"CREATE TABLE dfc (n int, id int)",
			},
			"ALTER TABLE dfc ADD CONSTRAINT dfc_fk FOREIGN KEY (id) REFERENCES dfp (id) DEFERRABLE INITIALLY DEFERRED",
		),
		// The MariaDB extension to the standard CHECK_CONSTRAINTS view, asked
		// as a catalog question. Selecting the column IS the question: a
		// server without it answers `Unknown column` and one with it returns
		// rows, so no version comparison is involved (stokaro/ptah#916 item 3).
		acceptanceNote(capability.CatalogCheckConstraintTableName, nil,
			"SELECT table_name FROM information_schema.check_constraints LIMIT 1",
			"the CHECK_CONSTRAINTS column that names the declaring table",
		),
		// The family reads a recursive common table expression and has no
		// PostgreSQL catalog, so each statement is refused for the relation it
		// names.
		acceptance(capability.CatalogPartitions, nil,
			"SELECT 1 FROM pg_inherits LIMIT 1",
		),
		acceptance(capability.CatalogRecursiveCTE, nil,
			"WITH RECURSIVE m AS (SELECT relname FROM pg_class) SELECT relname FROM m LIMIT 1",
		),
		// Renaming a column in place. The MySQL family spells the table the
		// same way, so the statement is the same question.
		acceptance(capability.RenameColumnClause,
			[]string{"CREATE TABLE rnc_t (n int, b int)"},
			"ALTER TABLE rnc_t RENAME COLUMN b TO c",
		),
		renameTable("CREATE TABLE rnt (n int)"),
	}

	undecided := mysqlFamilyUndecided()
	if dialect == platform.MariaDB {
		undecided[capability.SequenceStartCounterOnly] = "MariaDB supports CREATE SEQUENCE. The probe checks sequence creation without testing which counter options the server permits"
	}
	// Both dialects are asked. Declaring MariaDB undecided here would rest on
	// the engine having SEQUENCE while Ptah's generator does not, which makes
	// the server's answer an answer to a different question. Ptah renders,
	// reads and plans a MariaDB sequence, so the two answers agree and the
	// experiment decides the key on both engines.
	experiments = append(experiments, all(capability.Sequences, nil,
		"CREATE SEQUENCE sq",
		"CREATE TABLE ser (id SERIAL PRIMARY KEY)",
	))
	// The ALGORITHM and LOCK pair, asked on a change both engines apply in
	// place. A server that refuses the clause refuses the statement, so
	// acceptance is the whole answer.
	experiments = append(experiments, acceptance(capability.AlterTableAlgorithmLock,
		[]string{"CREATE TABLE aal (n int PRIMARY KEY)"},
		"ALTER TABLE aal ADD COLUMN m int, ALGORITHM=INPLACE, LOCK=NONE",
	))
	experiments = append(experiments, instantColumnPosition("CREATE TABLE iap (n int PRIMARY KEY, v int)"))
	// Asked rather than declared for the same reason its twin above is: the
	// clause is PostgreSQL's, and a server that took it would mean Ptah could
	// write it here too.
	experiments = append(experiments, acceptance(capability.AddConstraintNotValid,
		[]string{"CREATE TABLE nvc (n int PRIMARY KEY)"},
		"ALTER TABLE nvc ADD CONSTRAINT nvc_ck CHECK (n > 0) NOT VALID",
	))
	experiments = append(experiments, noCheck("CREATE TABLE dsc (n int PRIMARY KEY, CONSTRAINT dsc_ck CHECK (n > 0))"))
	return plan{experiments: experiments, undecided: undecided}
}

// mysqlFamilyUndecided is each key the MySQL-family plan declares rather than
// asks, with the reason no statement this server takes would decide it.
func mysqlFamilyUndecided() map[capability.Capability]string {
	return withoutOracleCatalog(map[capability.Capability]string{
		capability.SchemaComments: "MySQL and MariaDB carry a comment on the table and on the column and " +
			"have no COMMENT ON SCHEMA to accept or refuse, so there is no statement to send. Their " +
			"renderer emits none either (stokaro/ptah#2651)",
		capability.SequenceStartCounterOnly: "MySQL has no CREATE SEQUENCE for the bare statement control",
		// The three PostgreSQL user-type kinds. This server has no spelling of
		// any of the statements, so neither accepting nor refusing one would
		// decide the key -- its answer would be to a different question
		// (stokaro/ptah#1717).
		capability.DomainTypes:    "CREATE DOMAIN is a PostgreSQL type-system statement this server has no spelling of",
		capability.CompositeTypes: "CREATE TYPE ... AS (...) is a PostgreSQL type-system statement this server has no spelling of",
		capability.RangeTypes:     "CREATE TYPE ... AS RANGE is a PostgreSQL type-system statement this server has no spelling of",
		// The probe connects as ONE account and cannot ask whether a privilege
		// EXISTS without being able to grant it: a server that refuses
		// `GRANT SHOW_ROUTINE` because the privilege is unknown and one that
		// refuses it because the grantee is not there answer the same way to an
		// acceptance test, and this harness reads acceptance rather than error
		// text. The threshold is MySQL 8.0.20 and the ladder carries it
		// (stokaro/ptah#916 item 3).
		capability.DDLInsideTransaction: "the key names whether the server takes a schema statement inside an explicit transaction, " +
			"which is a property of the wrapper the migrator opens rather than of any statement this probe sends",
		capability.MigrationLockTimeout: "the key names a runtime policy the migrator applies around a migration; " +
			"this server accepting a lock timeout statement says nothing about whether Ptah sets and restores it",
		capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration; " +
			"this server accepting a statement timeout statement says nothing about whether Ptah sets and restores it",
		capability.TransactionalDDL: "the key names whether a failed migration rolls back as a unit, which is the engine's DDL semantics rather than one statement's answer",
		capability.ShowRoutinePrivilege: "the probe cannot ask whether a privilege exists without granting it, " +
			"and an acceptance test cannot separate an unknown privilege from an absent grantee",
		// Measured live on MySQL 9.7.1: CREATE ROLE and GRANT SELECT are both
		// accepted at exit 0 while MySQL84 records this key false. The two are
		// not in conflict. The key does not name a SERVER's role syntax — it is
		// engine-neutral, and PostgreSQL and ClickHouse both carry it — it names
		// whether PTAH plans, renders, introspects and compares a declared role
		// and grant for this target, and no MySQL-family code path does any of
		// those. An acceptance probe here would manufacture exactly the false
		// disagreement this harness exists to avoid.
		capability.RoleManagement: "the key names whether Ptah plans, renders, reads and compares a declared " +
			"role and grant for this target, which no MySQL-family code path does; this server accepting " +
			"its own CREATE ROLE and GRANT is a different question, so it would not decide the key",
		capability.PostgresCatalogFunctions: "the key names pg_catalog's introspection helpers, which this " +
			"server does not have and no MySQL-family reader asks for; its absence here says nothing " +
			"about the PostgreSQL-family reader the key gates",
		capability.CatalogRowStatistics: "pg_stat_all_tables is a PostgreSQL statistics view this server " +
			"does not have and no MySQL-family reader consults; its own statistics live elsewhere and " +
			"answer a different question",
		capability.CatalogDependencies: "pg_depend is a PostgreSQL catalog relation this server does not " +
			"have and no MySQL-family reader joins; its absence here says nothing about the " +
			"PostgreSQL-family read the key gates",
		capability.CatalogDefaultPrivileges: "pg_default_acl is a PostgreSQL catalog relation this server " +
			"does not have and no MySQL-family cleanup reads; its absence here says nothing about the " +
			"PostgreSQL-family cleanup the key gates",
		capability.CatalogTriggerDefinitions: "pg_get_triggerdef is a PostgreSQL catalog function this " +
			"server does not have and no MySQL-family reader calls; its absence here says nothing about the " +
			"PostgreSQL-family trigger read the key gates",
		capability.RowDeletionPolicy: "the key names a table clause Ptah renders, reads and plans only " +
			"for Spanner and YDB, whose servers store it; this server has no such clause, so its " +
			"refusal would answer a different question",
		capability.RowDeletionPolicyEpochColumn: "the key names YDB's TTL on an integer column counting a unit " +
			"since the Unix epoch; this server has no such clause, so a refusal would answer a different question",
		capability.NamedNotNullConstraints: "the key names a PostgreSQL 18 catalog behavior; this " +
			"server names no NOT NULL constraint at all, so its answer would be to a different question",
		capability.RowLevelTTL: "the key names a table storage parameter Ptah renders, reads and plans " +
			"only on the PostgreSQL wire; this server's CREATE TABLE takes its own table options and " +
			"none of them is the one the key names, so refusing it would answer a different question",
		capability.Hypertables: "the key names a TimescaleDB object, which is a PostgreSQL extension; " +
			"this server has no such function and no MySQL-family code path emits one, so its refusal " +
			"would answer a different question",
		capability.ContinuousAggregates: "the key names a TimescaleDB object for the same reason; this " +
			"server has no such statement and no MySQL-family code path emits one",
	})
}

// catalogTriggerDefinitions decides CatalogTriggerDefinitions by asking for
// the function the trigger read takes a WHEN condition from. A missing
// function fails the statement before any row is read, so an empty pg_trigger
// still answers. CockroachDB 25.4.16 answers `unknown function:
// pg_get_triggerdef()`, and 26.2.7 and 26.3.1 accept it (stokaro/ptah#3707).
func catalogTriggerDefinitions() experiment {
	return acceptanceNote(capability.CatalogTriggerDefinitions, nil,
		"SELECT pg_get_triggerdef(oid) FROM pg_trigger LIMIT 1",
		"the function the trigger read takes a WHEN condition from; CockroachDB 25.4 answers "+
			"`unknown function: pg_get_triggerdef()`",
	)
}

// schemaComments decides SchemaComments by commenting the probe's OWN schema.
//
// Its own rather than a schema of its making, because a sibling schema is not
// inside the namespace the run drops with CASCADE at the end: an experiment
// whose CREATE succeeds and whose COMMENT fails would leave one behind on a
// server the probe does not own. The namespace is session state, which is why
// this is a `decide` closure rather than a static statement -- there is nothing
// to interpolate the name into until the session exists.
//
// Measured on the Cloud Spanner emulator behind PGAdapter 0.55.2: `CREATE
// SCHEMA app` is accepted and `COMMENT ON SCHEMA app IS 'x'` immediately after
// it answers `Unknown statement`, so the two are separate questions and only
// the second one is this key (stokaro/ptah#2651).
func schemaComments() experiment {
	return experiment{
		decides: []capability.Capability{capability.SchemaComments},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			commented := s.exec(ctx, "COMMENT ON SCHEMA "+s.namespace+" IS 'ptah capability probe'")
			return verdicts{capability.SchemaComments: decided(commented.Accepted)}, []Attempt{commented}
		},
	}
}

// roleManagement registers the role for cleanup because dropping the probe
// namespace leaves a cluster or database role in place.
func roleManagement(create string) experiment {
	return experiment{
		decides: []capability.Capability{capability.RoleManagement},
		setup:   []string{create},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			role := s.namespace + "_role"
			created := s.exec(ctx, "CREATE ROLE "+role)
			attempts := []Attempt{created}
			if !created.Accepted {
				return verdicts{capability.RoleManagement: decided(false)}, attempts
			}
			s.roles = append(s.roles, role)
			granted := s.exec(ctx, "GRANT SELECT ON rm_t TO "+role)
			attempts = append(attempts, granted)
			return verdicts{capability.RoleManagement: decided(granted.Accepted)}, attempts
		},
	}
}

// foreignKeys decides ForeignKeys.
//
// DDL acceptance is not enough: SQLite parses a foreign key clause and does not
// enforce it unless PRAGMA foreign_keys is on for the connection, and a MySQL
// table on a non-InnoDB engine has the same parse-and-ignore shape. So the
// constraint has to bite — an orphan row must be refused — and a row that
// satisfies it must be accepted, or a table refusing every insert would read
// as an enforced foreign key.
func foreignKeys(setup []string, add, seedParent, validChild, orphanChild string) experiment {
	return experiment{
		decides: []capability.Capability{capability.ForeignKeys},
		setup:   setup,
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			added := s.exec(ctx, add)
			attempts := []Attempt{added}
			if !added.Accepted {
				return verdicts{capability.ForeignKeys: decided(false)}, attempts
			}
			seeded := s.exec(ctx, seedParent)
			valid := s.exec(ctx, validChild)
			orphan := s.exec(ctx, orphanChild)
			attempts = append(attempts, seeded, valid, orphan)
			if !seeded.Accepted || !valid.Accepted {
				return verdicts{capability.ForeignKeys: cannotDecide(
					"the constraint was accepted but the control rows were refused (%s), "+
						"so refusing the orphan row would not show the constraint is enforced",
					collapse(firstError(seeded, valid)),
				)}, attempts
			}
			return verdicts{capability.ForeignKeys: decided(!orphan.Accepted)}, attempts
		},
	}
}

func firstError(attempts ...Attempt) string {
	for _, attempt := range attempts {
		if !attempt.Accepted {
			return attempt.ServerErr
		}
	}
	return ""
}

// referencePolicyStatements is the two-statement experiment that decides the
// whole foreign-key reference policy group.
type referencePolicyStatements struct {
	setup []string
	// unique adds a foreign key to a declared unique key. It is the control:
	// a server that refuses even this one is refusing foreign keys, not
	// choosing a reference policy.
	unique string
	// indexed adds a foreign key to a nonunique but indexed key.
	indexed string
	// bare adds a foreign key to a column with no index at all.
	bare string
}

// referencePolicy decides ForeignKeysRequireUniqueReference,
// ForeignKeysRequireIndexedReference and ForeignKeysCreateBackingIndex.
//
// These are one mutual-exclusion group and Validate accepts exactly one of them
// enabled. Three independent experiments could therefore produce a combination
// no preset is allowed to hold; two statements produce all three answers
// consistently:
//
//	indexed refused                  -> the target requires a unique key
//	indexed accepted, bare refused   -> the target requires an indexed key
//	indexed accepted, bare accepted  -> the target builds the backing index
func referencePolicy(stmts referencePolicyStatements) experiment {
	keys := []capability.Capability{
		capability.ForeignKeysRequireUniqueReference,
		capability.ForeignKeysRequireIndexedReference,
		capability.ForeignKeysCreateBackingIndex,
	}
	return experiment{
		decides:  keys,
		requires: []capability.Capability{capability.ForeignKeys},
		setup:    stmts.setup,
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			control := s.exec(ctx, stmts.unique)
			attempts := []Attempt{control}
			if !control.Accepted {
				reason := cannotDecide(
					"the server refused a foreign key to a declared unique key as well (%s), "+
						"so refusing the other two says nothing about which reference policy it uses",
					collapse(control.ServerErr),
				)
				return verdicts{keys[0]: reason, keys[1]: reason, keys[2]: reason}, attempts
			}
			indexed := s.exec(ctx, stmts.indexed)
			bare := s.exec(ctx, stmts.bare)
			attempts = append(attempts, indexed, bare)
			return verdicts{
				keys[0]: decided(!indexed.Accepted),
				keys[1]: decided(indexed.Accepted && !bare.Accepted),
				keys[2]: decided(indexed.Accepted && bare.Accepted),
			}, attempts
		},
	}
}

// runtimePolicyReason is why a probe leaves a migration timeout key
// undecided on an engine where the migrator applies no timeout at all.
const runtimePolicyReason = "the key names a runtime policy the migrator applies around a migration, not a " +
	"statement this probe can send"

// renameTableStatement renames the table renameTable's setup creates.
const renameTableStatement = "ALTER TABLE rnt RENAME TO rnt2"

// renameTable asks whether ALTER TABLE ... RENAME TO renames a table setup
// creates: the swap a planned table rebuild ends with, asked of every dialect
// because the registry answers for every one.
func renameTable(setup string) experiment {
	return acceptance(capability.RenameTable, []string{setup}, renameTableStatement)
}

// instantColumnPosition asks for a column placed first with
// ALGORITHM=INSTANT on the table setup creates. A MySQL-family server refuses
// the statement where it would have to rebuild the table, so acceptance is the
// whole answer, as it is for the ALGORITHM and LOCK pair. The PostgreSQL
// family is asked too, because the column position is MySQL's spelling and a
// server that took it would mean Ptah could rely on it there.
func instantColumnPosition(setup string) experiment {
	return acceptance(capability.InstantAddColumnAnyPosition, []string{setup},
		"ALTER TABLE iap ADD COLUMN m int FIRST, ALGORITHM=INSTANT",
	)
}

// noColumnPositionReason is why an engine with no column position declares
// [capability.InstantAddColumnAnyPosition] undecidable rather than asking it.
const noColumnPositionReason = "the key names an instant MySQL-family column placed before existing ones; " +
	"this server has no column position, so a refusal would answer a different question"

// oracleCatalogReason is why a key that gates a read of an Oracle catalog
// relation is undecidable on any other engine.
const oracleCatalogReason = "this server has no such relation, and the reader the key gates runs " +
	"only against Oracle, so neither having nor lacking it here would decide the key"

// withoutOracleCatalog adds the keys that gate a read of an Oracle catalog
// relation to an engine's undecided keys, each with [oracleCatalogReason], and
// returns them.
func withoutOracleCatalog(undecided map[capability.Capability]string) map[capability.Capability]string {
	undecided[capability.CatalogVectorInfo] = "ALL_TAB_COLS.VECTOR_INFO is an Oracle catalog column; " + oracleCatalogReason
	undecided[capability.CatalogSchemaPrivileges] = "DBA_SCHEMA_PRIVS is an Oracle catalog view; " + oracleCatalogReason
	undecided[capability.CatalogKeepSequenceGrants] = "KEEP SEQUENCE is an Oracle object privilege, read back from " +
		"ALL_TAB_PRIVS; " + oracleCatalogReason
	return undecided
}

// noCheck asks [capability.DisabledConstraints] with NOCHECK CONSTRAINT on the
// CHECK dsc_ck of the table dsc that setup creates. It is asked rather than
// declared on an engine whose statement it is not: a server that took it
// would keep a constraint it does not check, which a declaration could then
// state there too.
func noCheck(setup string) experiment {
	return acceptance(capability.DisabledConstraints, []string{setup}, "ALTER TABLE dsc NOCHECK CONSTRAINT dsc_ck")
}

// withoutNoCheck adds the declaration of [capability.DisabledConstraints] to
// an engine's undecided keys, with reason saying why no statement the engine
// takes would decide it, and returns them.
func withoutNoCheck(undecided map[capability.Capability]string, reason string) map[capability.Capability]string {
	undecided[capability.DisabledConstraints] = reason
	return undecided
}

// withoutColumnPosition adds the [noColumnPositionReason] declaration to an
// engine's undecided keys and returns them.
func withoutColumnPosition(undecided map[capability.Capability]string) map[capability.Capability]string {
	undecided[capability.InstantAddColumnAnyPosition] = noColumnPositionReason
	return undecided
}

func withForeignKeyNameScope(p plan, dialect string) plan {
	key := capability.ForeignKeyNamesPerTable
	if dialect != platform.MySQL && dialect != platform.MariaDB {
		p.undecided[key] = "Ptah applies this version-dependent foreign key namespace only to InnoDB."
		return p
	}
	p.experiments = append(p.experiments, acceptance(key, []string{
		"CREATE TABLE fkn_parent (id INT PRIMARY KEY) ENGINE=InnoDB",
		"CREATE TABLE fkn_first (id INT, CONSTRAINT fkn_shared FOREIGN KEY (id) REFERENCES fkn_parent(id)) ENGINE=InnoDB",
	}, "CREATE TABLE fkn_second (id INT, CONSTRAINT fkn_shared FOREIGN KEY (id) REFERENCES fkn_parent(id)) ENGINE=InnoDB"))
	return p
}

func withMaintainPrivilege(p plan, dialect string) plan {
	key := capability.MaintainPrivilege
	if dialect != platform.Postgres {
		p.undecided[key] = "Ptah includes MAINTAIN in table default privileges only on native PostgreSQL"
		return p
	}
	p.experiments = append(p.experiments, acceptance(key, []string{"CREATE TABLE p_maintain (id int)"}, "GRANT MAINTAIN ON TABLE p_maintain TO CURRENT_USER"))
	return p
}

// advisoryLocks must not wait on another session. The first 15 hex digits
// fit in a positive bigint on every member of the PostgreSQL family.
func advisoryLocks() experiment {
	const key = capability.AdvisoryLocks
	return experiment{
		decides: []capability.Capability{key},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			suffix := strings.TrimPrefix(s.namespace, "ptah_capprobe_")
			value, err := strconv.ParseInt(suffix[:min(len(suffix), 15)], 16, 64)
			if err != nil {
				return verdicts{key: cannotDecide("invalid probe namespace %q", s.namespace)}, nil
			}
			lock := strconv.FormatInt(value, 10)
			held, tried := s.query(ctx, "SELECT CASE WHEN pg_try_advisory_lock("+lock+") THEN 1 ELSE 0 END")
			attempts := []Attempt{tried}
			if !tried.Accepted {
				return verdicts{key: decided(false)}, attempts
			}
			if held != 1 {
				return verdicts{key: cannotDecide("advisory lock %s is already held", lock)}, attempts
			}
			supported, ran := checkHeldAdvisoryLock(ctx, s, lock)
			return verdicts{key: decided(supported)}, append(attempts, ran...)
		},
	}
}

// CockroachDB accepts both pg_try_advisory_lock and pg_advisory_unlock
// without providing pg_advisory_lock. Exercise that function on the key
// the pinned session already holds. Bound the wait even if a server reports
// a successful reservation without taking the lock.
func checkHeldAdvisoryLock(ctx context.Context, s *session, lock string) (bool, []Attempt) {
	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	acquired := s.exec(limited, "SELECT pg_advisory_lock("+lock+")")
	attempts := []Attempt{acquired}

	// Release the reservation even on refusal. PostgreSQL counts each
	// successful acquisition on the same session separately.
	releases := 1
	if acquired.Accepted {
		releases++
	}
	supported := acquired.Accepted
	for range releases {
		ok, released := s.query(ctx, "SELECT CASE WHEN pg_advisory_unlock("+lock+") THEN 1 ELSE 0 END")
		attempts = append(attempts, released)
		supported = supported && released.Accepted && ok == 1
	}
	return supported, attempts
}
