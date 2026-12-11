package capabilityprobe

import (
	"context"

	"ptah.run/core/platform/capability"
)

// clickHouseSpelling writes the throwaway tables the ClickHouse experiments
// need. ClickHouse has no default engine, so a CREATE TABLE without one is
// refused and every experiment would report the missing engine rather than the
// capability it asked about.
var clickHouseSpelling = tableSpelling{engine: "ENGINE=MergeTree ORDER BY %s"}

// clickHouseFunctionShapeStatement and clickHouseTTLShapeStatement are named
// rather than inlined because each is the statement a test has to be able to
// read back.
//
// Both keys have a ClickHouse statement that LOOKS like them and is accepted --
// the lambda alias `CREATE FUNCTION fn AS (x) -> x + 1`, and the MergeTree
// `TTL <expr>` clause -- and asking either would record support for an object
// the key does not name and no Ptah path can carry. Nothing offline can catch
// that substitution: both spellings compile, and only a live server tells them
// apart. So the shapes are pinned here and asserted (stokaro/ptah#916).
const clickHouseFunctionShapeStatement = "CREATE FUNCTION fn() RETURNS Int64 LANGUAGE SQL AS 'SELECT 1'"

func clickHouseTTLShapeStatement(t tableSpelling) string {
	return t.table("ttl_t", "n Int64, expires_at DateTime", "n") +
		" WITH (ttl_expiration_expression = 'expires_at')"
}

// clickHousePlan is the statement table for ClickHouse.
//
// It exists because the dialect had none, and a dialect with no plan is not a
// dialect that agrees with its preset: every row was undecidable with that
// stated, so four declared ClickHouse lines were carried by a preset nothing
// executed. stokaro/ptah#916 asks for a version ladder here, and a ladder needs
// something to measure the arms with.
//
// Written against a live 26.7.3.19 server, and it disagreed with the shipped
// preset on seven keys -- every one in the direction of ClickHouse doing MORE
// than Ptah claimed, so nothing was emitting DDL the server refuses; the cost
// was capability, not correctness.
//
// Two shapes the PostgreSQL plan needs are deliberately not used here.
//
// CONCURRENTLY is decided by plain acceptance rather than by the
// transaction-block discriminator: that discriminator exists because CockroachDB
// parses the keyword as a compatibility no-op, and ClickHouse answers
// `Syntax error` instead, which is not a thing a no-op does.
//
// The foreign-key experiment stays the enforcement one, and here it earns its
// keep twice over: ClickHouse ACCEPTS `FOREIGN KEY ... REFERENCES` in a CREATE
// TABLE and enforces nothing, so an acceptance probe would have recorded
// support for a constraint the engine ignores.
func clickHousePlan() plan {
	t := clickHouseSpelling
	experiments := []experiment{
		acceptance(capability.DropConstraintGeneric,
			[]string{t.table("dcg", "n Int64, CONSTRAINT dcg_ck CHECK n > 0", "n")},
			"ALTER TABLE dcg DROP CONSTRAINT dcg_ck",
		),
		{
			decides:  []capability.Capability{capability.DropConstraintIfExists},
			requires: []capability.Capability{capability.DropConstraintGeneric},
			setup:    []string{t.table("dcie", "n Int64", "n")},
			decide: guarded(capability.DropConstraintIfExists, nil,
				[]string{"ALTER TABLE dcie DROP CONSTRAINT IF EXISTS dcie_absent"},
				"ALTER TABLE dcie DROP CONSTRAINT dcie_absent",
			).decide,
		},
		guarded(capability.DropIndexIfExists,
			[]string{t.table("dii", "n Int64, s String, INDEX dii_idx s TYPE bloom_filter GRANULARITY 1", "n")},
			[]string{"ALTER TABLE dii DROP INDEX IF EXISTS dii_absent"},
			"ALTER TABLE dii DROP INDEX dii_absent",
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
			[]string{t.table("cce", "n Int64, CONSTRAINT cce_ck CHECK n > 0", "n")},
			"INSERT INTO cce VALUES (1)",
			"INSERT INTO cce VALUES (-1)",
		),
		acceptance(capability.DropCheckClause,
			[]string{t.table("dcc", "n Int64, CONSTRAINT dcc_ck CHECK n > 0", "n")},
			"ALTER TABLE dcc DROP CHECK dcc_ck",
		),
		acceptance(capability.EnumInlineColumn, nil,
			t.table("eic", "c Enum8('a' = 1, 'b' = 2)", "c"),
		),
		acceptance(capability.EnumCustomType, nil,
			"CREATE TYPE ect AS ENUM ('a', 'b')",
		),
		acceptanceNote(capability.CreateIndexConcurrently,
			[]string{t.table("cic", "n Int64, s String", "n")},
			"CREATE INDEX CONCURRENTLY cic_one ON cic (s) TYPE bloom_filter GRANULARITY 1",
			"acceptance decides it here: ClickHouse answers Syntax error rather than "+
				"parsing CONCURRENTLY as a no-op, which is what the transaction-block "+
				"discriminator exists to catch elsewhere",
		),
		acceptance(capability.DropIndexConcurrently,
			[]string{t.table("dic", "n Int64, s String, INDEX dic_idx s TYPE bloom_filter GRANULARITY 1", "n")},
			"ALTER TABLE dic DROP INDEX CONCURRENTLY dic_idx",
		),
		acceptance(capability.IndexIncludeSPGiST,
			[]string{t.table("iis", "k String, payload Int64", "k")},
			"CREATE INDEX iis_idx ON iis USING SPGIST (k) INCLUDE (payload)",
		),
		acceptance(capability.Views,
			[]string{t.table("vsrc", "n Int64", "n")},
			"CREATE VIEW vw AS SELECT n FROM vsrc",
		),
		acceptance(capability.MaterializedViews,
			[]string{t.table("mvs", "n Int64", "n")},
			"CREATE MATERIALIZED VIEW mvw ENGINE=MergeTree ORDER BY n AS SELECT n FROM mvs",
		),
		// The shape ast.CreateFunctionNode describes -- a return type, a
		// language and a body -- and NOT ClickHouse's lambda alias
		// `CREATE FUNCTION fn AS (x) -> x + 1`, which the server accepts and
		// the node cannot carry. Asking the accepted statement would have
		// recorded support for an object no Ptah path can emit or read.
		acceptanceNote(capability.Functions, nil,
			clickHouseFunctionShapeStatement,
			"the key names the standalone function object with a return type, a "+
				"language and a body; ClickHouse's lambda alias is a different object "+
				"and is accepted",
		),
		acceptance(capability.Triggers,
			[]string{t.table("trg_t", "n Int64", "n")},
			"CREATE TRIGGER trg BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION trg_fn()",
		),
		{
			decides:  []capability.Capability{capability.CreateOrReplaceTrigger},
			requires: []capability.Capability{capability.Triggers},
			setup:    []string{t.table("cort_t", "n Int64", "n")},
			decide: acceptance(capability.CreateOrReplaceTrigger, nil,
				"CREATE OR REPLACE TRIGGER cort BEFORE INSERT ON cort_t FOR EACH ROW EXECUTE FUNCTION cort_fn()",
			).decide,
		},
		// The SQL-standard spelling, which ClickHouse does not parse. It has
		// generated columns as `MATERIALIZED <expr>` -- the very setup the next
		// experiment uses -- so this pair of answers is the reason the registry
		// carries no implication edge between the two keys.
		acceptance(capability.GeneratedColumns, nil,
			t.table("gcx", "n Int64, g Int64 GENERATED ALWAYS AS (n + 1) STORED", "n"),
		),
		acceptance(capability.AlterGeneratedColumnExpression,
			[]string{t.table("agc", "n Int64, g Int64 MATERIALIZED n + 1", "n")},
			"ALTER TABLE agc MODIFY COLUMN g Int64 MATERIALIZED n + 2",
		),
		clickHouseRowPolicy(t),
		acceptanceNote(capability.PostgresCatalogFunctions, nil,
			"SELECT obj_description(2200, 'pg_namespace')",
			"pg_catalog's introspection helpers; ClickHouse answers "+
				"`Unknown function obj_description`",
		),
		acceptanceNote(capability.CatalogRowStatistics, nil,
			"SELECT 1 FROM pg_stat_all_tables LIMIT 1",
			"the planner statistics view; ClickHouse answers "+
				"`Unknown table expression identifier`",
		),
		acceptanceNote(capability.CatalogDependencies, nil,
			"SELECT 1 FROM pg_depend LIMIT 1",
			"the dependency table the user-defined-type read joins; ClickHouse "+
				"answers `Unknown table expression identifier`",
		),
		acceptanceNote(capability.CatalogDefaultPrivileges, nil,
			"SELECT 1 FROM pg_default_acl LIMIT 1",
			"the relation the PostgreSQL-family cleanup reads default-privilege "+
				"grants from; ClickHouse answers `Unknown table expression identifier`",
		),
		acceptanceNote(capability.CatalogTriggerDefinitions, nil,
			"SELECT pg_get_triggerdef(oid) FROM pg_trigger LIMIT 1",
			"the function the PostgreSQL-family trigger read takes a WHEN "+
				"condition from; ClickHouse has neither it nor pg_trigger",
		),
		roleManagement(t),
		foreignKeys(
			[]string{
				t.table("fk_parent", "id Int64", "id"),
				t.table("fk_child", "id Int64", "id"),
			},
			t.table("fk_child_fk", "id Int64, FOREIGN KEY (id) REFERENCES fk_parent (id)", "id"),
			"INSERT INTO fk_parent VALUES (1)",
			"INSERT INTO fk_child_fk VALUES (1)",
			"INSERT INTO fk_child_fk VALUES (99)",
		),
		referencePolicy(referencePolicyStatements{
			setup: []string{
				t.table("fkp_uni", "k Int64", "k"),
				t.table("fkp_idx", "k Int64", "k"),
				t.table("fkp_none", "k Int64", "k"),
				t.table("fkp_c0", "k Int64", "k"),
				t.table("fkp_c1", "k Int64", "k"),
				t.table("fkp_c2", "k Int64", "k"),
			},
			unique:  "ALTER TABLE fkp_c0 ADD CONSTRAINT fkp_s0 FOREIGN KEY (k) REFERENCES fkp_uni (k)",
			indexed: "ALTER TABLE fkp_c1 ADD CONSTRAINT fkp_s1 FOREIGN KEY (k) REFERENCES fkp_idx (k)",
			bare:    "ALTER TABLE fkp_c2 ADD CONSTRAINT fkp_s2 FOREIGN KEY (k) REFERENCES fkp_none (k)",
		}),
		all(capability.Sequences, nil,
			"CREATE SEQUENCE sq",
		),
		acceptance(capability.XMLType, nil,
			t.table("xmlt", "c XML", "c"),
		),
		all(capability.AdvisoryLocks, nil,
			"SELECT pg_advisory_lock(1)",
			"SELECT pg_advisory_unlock(1)",
		),
		// The storage-parameter shape, and NOT the MergeTree `TTL <expr>`
		// clause the server accepts. This key names a policy declared as
		// storage parameters, which is the form CockroachDB answers and the
		// PostgreSQL-family probe reads back out of pg_class.reloptions.
		acceptanceNote(capability.RowLevelTTL, nil,
			clickHouseTTLShapeStatement(t),
			"the key names a row-expiry policy declared as storage parameters; "+
				"ClickHouse's MergeTree TTL clause is a different declaration and is "+
				"accepted",
		),
		// The key ClickHouse's own ladder turns on, asked of the server rather
		// than compared against 24.11. `CHECK GRANT` is a ClickHouse statement
		// with no counterpart elsewhere, so this is the one plan where it is a
		// real question rather than a refusal (stokaro/ptah#916).
		acceptanceNote(capability.CheckGrantStatement, nil,
			"CHECK GRANT SHOW DATABASES, SHOW TABLES ON *.*",
			"the statement that answers whether this account may see a catalog entry",
		),
		acceptanceNote(capability.CatalogViewDependencies, nil,
			"SELECT 1 FROM information_schema.view_table_usage LIMIT 1",
			"the catalog naming the tables a view reads",
		),
		// ClickHouse parses no FOREIGN KEY clause at all, so the whole statement
		// is refused rather than just the deferral (stokaro/ptah#1624).
		//
		// The referenced table carries no unique constraint, which every other
		// family's version of this experiment does need. ClickHouse accepts
		// only CHECK and ASSUME after ADD CONSTRAINT, so asking for UNIQUE
		// refuses the PRECONDITION -- and a refused precondition means the
		// deciding statement never runs, so the row reads UNDECIDABLE. That is
		// a hole in coverage wearing the shape of an answer, and it is what the
		// decided-versus-floor check exists to catch: measured on ClickHouse
		// 24.10, 25.8, 26.3 and 26.7, the run decided 30 of 31 promised rows.
		// UNIQUE as a CONSTRAINT. Measured on ClickHouse 26.7.5.10, both the
		// table-level and the column-level spelling: `Syntax error ... failed
		// at position N (UNIQUE)`. A CHECK constraint on the same table
		// creates, so what it refuses is this constraint KIND rather than
		// constraints (stokaro/ptah#2585).
		acceptance(capability.UniqueConstraints, nil,
			t.table("uqc", "n Int64, CONSTRAINT uqc_uq UNIQUE (n)", "n"),
		),
		// The NULLS [NOT] DISTINCT clause, asked as a unique index because the
		// constraint spelling is refused here for its own reason above
		// (stokaro/ptah#2820).
		acceptance(capability.UniqueNullsDistinctClause,
			[]string{t.table("ndc", "n Int64", "n")},
			"CREATE UNIQUE INDEX ndc_uq ON ndc (n) NULLS NOT DISTINCT",
		),
		acceptance(capability.ForeignKeyDeleteColumnList,
			[]string{t.table("fdp", "id Int64", "id"), t.table("fdc", "n Int64, id Int64", "n")},
			"ALTER TABLE fdc ADD CONSTRAINT fdc_fk FOREIGN KEY (id) REFERENCES fdp (id) ON DELETE SET NULL (id)",
		),
		acceptance(capability.DeferrableConstraints,
			[]string{t.table("dfp", "id Int64", "id"), t.table("dfc", "n Int64, id Int64", "n")},
			"ALTER TABLE dfc ADD CONSTRAINT dfc_fk FOREIGN KEY (id) REFERENCES dfp (id) DEFERRABLE INITIALLY DEFERRED",
		),
		acceptanceNote(capability.CatalogCheckConstraintTableName, nil,
			"SELECT table_name FROM information_schema.check_constraints LIMIT 1",
			"the CHECK_CONSTRAINTS column that names the declaring table",
		),
		// The renamed column is deliberately NOT the sorting key: renaming that
		// one is refused for a reason that has nothing to do with the clause,
		// and asking it there would answer a different question.
		acceptance(capability.RenameColumnClause,
			[]string{t.table("rnc_t", "n Int64, b Int64", "n")},
			"ALTER TABLE rnc_t RENAME COLUMN b TO c",
		),
		acceptanceNote(capability.RenameTable, []string{t.table("rnt", "n Int64", "n")}, renameTableStatement,
			"ClickHouse renames a table through RENAME TABLE, a different statement from the ALTER clause this key names"),
	}
	return plan{experiments: experiments, undecided: withoutOracleCatalog(map[capability.Capability]string{
		capability.AlterTableAlgorithmLock: "the key names the MySQL-family ALGORITHM and LOCK clauses; " +
			"this server's ALTER TABLE takes neither and its mutations are asynchronous by design, so " +
			"a refusal would answer a different question",
		capability.InstantAddColumnAnyPosition: "the key names a MySQL-family column placed before existing " +
			"ones with ALGORITHM=INSTANT; this server places a column with FIRST or AFTER as a metadata change " +
			"and takes no ALGORITHM clause, so a refusal would answer a different question",
		capability.DisabledConstraints: "the key names SQL Server's NOCHECK CONSTRAINT on a CHECK or a " +
			"foreign key; this server has no foreign key and only adds or drops a CHECK, so a refusal would " +
			"answer a different question",
		capability.AddConstraintNotValid: "the key names PostgreSQL's NOT VALID constraint and the " +
			"statement that validates it; this server has neither spelling, so a refusal would answer " +
			"a different question",
		capability.SchemaComments: "ClickHouse comments a database in CREATE DATABASE and has no COMMENT ON SCHEMA to accept or refuse, so there is " +
			"no statement to send. Its renderer emits none either (stokaro/ptah#2651)",
		capability.RowDeletionPolicy: "the key names a table clause Ptah renders, reads and plans only " +
			"for Spanner and YDB, whose servers store it; this server has no such clause, so its " +
			"refusal would answer a different question",
		capability.RowDeletionPolicyEpochColumn: "the key names YDB's TTL on an integer column counting a unit " +
			"since the Unix epoch; this server has no such clause, so a refusal would answer a different question",
		capability.NamedNotNullConstraints: "the key names a PostgreSQL 18 catalog behavior; this " +
			"server names no NOT NULL constraint at all, so its answer would be to a different question",
		capability.SequenceStartCounterOnly: "the key is a restriction on the CREATE SEQUENCE grammar, decided by a " +
			"server that takes the bare statement and refuses an option clause beside it. This dialect has no " +
			"CREATE SEQUENCE for the control to run, so its answer would be to a different question",
		// The key asks whether a recursive CTE may also read the pg catalogs.
		// ClickHouse has no pg catalogs, so the statement cannot be put to it
		// and an answer would be to a different question.
		capability.CatalogPartitions:   "pg_inherits is a PostgreSQL catalog ClickHouse has no spelling of",
		capability.CatalogRecursiveCTE: "pg_class is a PostgreSQL catalog ClickHouse has no spelling of",
		// The three PostgreSQL user-type kinds, none of which ClickHouse has a
		// statement for; its answer would be to a different question
		// (stokaro/ptah#1717).
		capability.DomainTypes:    "CREATE DOMAIN is a PostgreSQL type-system statement ClickHouse has no spelling of",
		capability.CompositeTypes: "CREATE TYPE ... AS (...) is a PostgreSQL type-system statement ClickHouse has no spelling of",
		capability.RangeTypes:     "CREATE TYPE ... AS RANGE is a PostgreSQL type-system statement ClickHouse has no spelling of",
		// ClickHouse's CREATE FUNCTION takes a lambda rather than a body, and
		// there is no CREATE PROCEDURE at all, so neither accepting nor
		// refusing one would decide the key (stokaro/ptah#1722).
		capability.Procedures: "CREATE PROCEDURE is a statement ClickHouse has no spelling of",
		capability.Hypertables: "create_hypertable is a TimescaleDB function, and TimescaleDB is a PostgreSQL " +
			"extension ClickHouse has no spelling of",
		capability.ContinuousAggregates: "a TimescaleDB continuous aggregate is a PostgreSQL materialized " +
			"view with an extension option, which ClickHouse has no spelling of",
		// See the same declaration in the PostgreSQL-family plan: the probe
		// connects as one account and cannot ask whether a privilege exists
		// without granting it. ClickHouse has no SHOW_ROUTINE at all, which is
		// a fact the preset carries rather than one this run can establish.
		capability.DDLInsideTransaction:      "ClickHouse has no cross-statement transaction for a schema statement to be inside of, so neither answer would decide the key",
		capability.MigrationLockTimeout:      "the key names a runtime policy the migrator applies around a migration rather than a statement this probe can send",
		capability.MigrationStatementTimeout: "the key names a runtime policy the migrator applies around a migration rather than a statement this probe can send",
		capability.TransactionalDDL:          "the key names whether a failed migration rolls back as a unit; ClickHouse commits DDL as it runs, which is the engine rather than one statement's answer",
		capability.ShowRoutinePrivilege: "the probe cannot ask whether a privilege exists without granting it; " +
			"ClickHouse has no SHOW_ROUTINE privilege for it to find",
	})}
}

// clickHouseRowPolicy decides RowLevelSecurity by asking the question this
// engine can answer.
//
// Running `ALTER TABLE rls ENABLE ROW LEVEL SECURITY` here asks PostgreSQL's
// table-level switch of an engine that has no such statement -- the policy is
// the whole object and takes effect when it is created -- so the row reports
// false for an engine that has had row policies for years, as a fact about the
// server rather than about the statement.
//
// The key names the object rather than a spelling (stokaro/ptah#1736), so the
// spelling probed here is the one the engine uses.
//
// The teardown is not incidental. Measured on 26.7.3.19: dropping the database
// the policy names leaves the policy standing in system.row_policies, so the
// statement that removes it is recorded on the session rather than left to the
// namespace drop.
func clickHouseRowPolicy(t tableSpelling) experiment {
	return experiment{
		decides: []capability.Capability{capability.RowLevelSecurity},
		setup:   []string{t.table("rls", "n Int64", "n")},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			created := s.exec(ctx, "CREATE ROW POLICY rls_p ON rls USING n > 0")
			if created.Accepted {
				s.serverObjects = append(s.serverObjects, "DROP ROW POLICY IF EXISTS rls_p ON rls")
			}
			return verdicts{capability.RowLevelSecurity: decided(created.Accepted)}, []Attempt{created}
		},
	}
}
