package atlascodes

// Status is what Ptah does about one Atlas analyzer check.
type Status string

const (
	// StatusCovered means a Ptah rule reports the same hazard. The identifier
	// it reports under is in the rule tables above; it is not always the Atlas
	// one.
	StatusCovered Status = "covered"
	// StatusPartial means a Ptah rule reports part of the hazard, and the note
	// says which part is missing.
	StatusPartial Status = "partial"
	// StatusAbsent means no Ptah rule reports it. The row exists so that a
	// reader looking the code up learns that, rather than finding nothing and
	// having to guess whether the code exists at all.
	StatusAbsent Status = "not implemented"
	// StatusWaived means Ptah will not implement it, and the note says why.
	StatusWaived Status = "waived"
)

// Check is one analyzer check code Atlas documents, and what Ptah does
// about it.
//
// The list is Atlas's, taken from the analyzer documentation at
// https://atlasgo.io/lint/analyzers. Nothing here is measured from any Atlas
// binary; it is a reading of a published page, and the Pro column repeats what
// that page marks.
type Check struct {
	// Code is the Atlas check code.
	Code string
	// Meaning is what the Atlas documentation says it detects.
	Meaning string
	// Pro records that the Atlas documentation marks the check as an Atlas Pro
	// feature. Ptah reports what it implements through both surfaces
	// regardless, which is the point of listing them.
	Pro bool
	// PtahRules names the Ptah rule identifiers that report the hazard under
	// this code: an identity maps each of them to Code, on at least one
	// engine. Every name here must be registered by a linter or [Validate]
	// fails, so a rule rename cannot leave a dangling claim.
	PtahRules []string
	// RelatedRules names Ptah rules that report the same hazard under another
	// identifier: the Atlas code their identity maps them to, or their own
	// name where none does. A code selector reaches them too, so an
	// `atlas:nolint` written for the code silences the hazard whatever Ptah
	// prints it as.
	RelatedRules []string
	// Status is what Ptah does about it.
	Status Status
	// Note qualifies a partial or waived status.
	Note string
	// Community is how the community binary reports the check, where it was
	// measured. The strict policy reads it; see [StrictFindings].
	Community CommunityReport
	// CommunityCode is the check the community binary reports the hazard
	// under, where it has no check of this code and was measured reporting
	// the same statement under another. The strict policy prints a finding
	// under that check instead; see [StrictFindings].
	CommunityCode string
}

// CommunityReport is how the community binary reports one check, measured
// against it as a black box.
type CommunityReport uint8

const (
	// CommunityUnmeasured means no measurement is recorded, so the strict
	// policy reports the check at the severity Ptah's rule carries.
	CommunityUnmeasured CommunityReport = iota
	// CommunityWarning means the community binary reports the check as a
	// warning, which leaves the exit code at 0.
	CommunityWarning
	// CommunityError means the community binary reports the check as an
	// error, which fails the run.
	CommunityError
	// CommunitySilent means the community binary prints nothing for the
	// statement Ptah reports under the check, so the strict policy leaves the
	// finding out.
	CommunitySilent
)

// checks lists every check code the Atlas analyzer documentation carries,
// in the documentation's own family order.
//
// The Pro-marked rows and their statuses were audited against that page on
// July 28, 2026 and are carried here unchanged; the non-Pro rows were mapped
// afterwards against the same registries this package reads.
var checks = []Check{
	{
		Code: "DS101", Meaning: "schema was dropped", PtahRules: []string{"destructive/drop-object"}, Status: StatusCovered,
		Note: "a dropped schema prints DS101; the rule's other drops, such as roles and functions, print under its own name",
		// Measured with migrate lint on the community binary v1.3.0 on
		// PostgreSQL 17: an error for an empty schema and for one that
		// holds tables, exit 1 both times.
		Community: CommunityError,
	},
	{Code: "DS102", Meaning: "table was dropped", PtahRules: []string{"destructive/drop-table"}, Status: StatusCovered},
	{Code: "DS103", Meaning: "non-virtual column was dropped", PtahRules: []string{"destructive/drop-column"}, Status: StatusCovered},

	// Both rows below report the structural risk: the dev database a run
	// replays the directory on holds the schema and no rows, so a proven
	// violation is not claimed, and the message carries the GROUP BY that
	// proves or clears it. A table this migration creates, and a column it
	// adds without a DEFAULT, meet no duplicates and are not reported
	// (migration/lint/unique.go, stokaro/ptah#2942). The schema state the
	// version starts from refines both: a unique index or primary key that
	// already covers the key's columns proves the rows unique and silences
	// them, and a dropped index is known by its columns, so a unique rebuild
	// under a new name is MF102's replacement too (stokaro/ptah#2957).
	{
		Code: "MF101", Meaning: "adding a unique index to an existing column",
		PtahRules: []string{"data-dependent/add-unique-index"}, Status: StatusCovered,
		Note: "structural: the message names the query that settles the duplicates; a unique index the dev database already holds over the columns silences it",
		// Measured on v1.4.0 against PostgreSQL 17 and SQLite.
		Community: CommunityWarning,
	},
	{
		Code: "MF102", Meaning: "modifying a non-unique index to unique",
		PtahRules: []string{"data-dependent/rebuild-index-as-unique"}, Status: StatusCovered,
		Note: "an index dropped earlier in the file and rebuilt as unique under the same name, or under a new name over the columns the dev database records for it; the message adds that the failure leaves the table without the index it had",
	},
	{Code: "MF103", Meaning: "adding a non-nullable column to an existing table", PtahRules: []string{"data-dependent/add-not-null-column"}, Status: StatusCovered},
	// data-dependent/set-not-null reads the column's current nullability from
	// the dev database, because MODIFY, SQL Server's ALTER COLUMN and
	// ClickHouse's MODIFY COLUMN restate the whole column and the text cannot
	// tell a change from a restatement (migration/lint/notnull.go,
	// stokaro/ptah#2942). locking/set-not-null names the two built-in engines
	// that speak PostgreSQL's wire protocol beside PostgreSQL, each measured to
	// fail SET NOT NULL on a NULL row, and data-dependent/set-not-null names
	// ClickHouse, measured to fail the mutation and leave the table unreadable
	// (stokaro/ptah#2958). The official Spanner provider publishes
	// data-dependent/set-not-null for the same statement, recorded in
	// internal/providerpublished.
	{
		Code: "MF104", Meaning: "modifying a nullable column to non-nullable might fail",
		PtahRules: []string{"data-dependent/set-not-null"}, RelatedRules: []string{"locking/set-not-null", "rewrite/set-not-null"}, Status: StatusCovered,
		Note: "the first on MySQL, MariaDB, SQL Server, ClickHouse and Spanner, the second on PostgreSQL, CockroachDB and YugabyteDB, " +
			"the third on SQLite, MySQL and MariaDB; every engine measured",
		// Measured on v1.4.0 against PostgreSQL 17: ALTER COLUMN c SET NOT
		// NULL is a warning, and the run exits 0.
		Community: CommunityWarning,
	},

	{Code: "BC101", Meaning: "renaming a table", PtahRules: []string{"rollout/rename"}, Status: StatusCovered},
	{Code: "BC102", Meaning: "renaming a column", RelatedRules: []string{"rollout/rename"}, Status: StatusCovered, Note: "one rule reports both object kinds, under BC101"},
	{
		Code: "BC103", Meaning: "dropping a table", PtahRules: []string{"rollout/drop-table"}, Status: StatusCovered,
		Note: "the rollout break, not the row loss destructive/drop-table reports on the same statement, and separately " +
			"suppressible: accepting the data loss is not accepting deployed clients failing. Native " +
			"`ptah migrations lint` only; no apply gate",
	},
	{
		Code: "BC104", Meaning: "dropping a column", PtahRules: []string{"rollout/drop-column"}, Status: StatusCovered,
		Note: "as BC103, beside destructive/drop-column, and reported on the same surface; a column the migration created or added earlier is exempt from both, since no deployed client read it",
	},

	{
		Code: "MY101", Meaning: "adding a non-nullable column without a DEFAULT to an existing table",
		PtahRules: []string{"data-dependent/implicit-fill"}, Status: StatusCovered,
	},
	{Code: "MY102", Meaning: "an inline REFERENCES clause in ADD COLUMN depends on the server version", PtahRules: []string{"side-effect/inline-reference"}, Status: StatusCovered},

	// MySQL removes an enum value by restating the whole member list in a
	// MODIFY COLUMN, which is why destructive/remove-enum-value does not answer
	// for this check: its scan matches the PostgreSQL spellings, DROP VALUE and DELETE FROM
	// pg_enum. The list a column has is not in the statement either, so the
	// eight rules below read it from the schema state the version starts from.
	//
	// Measured on MySQL 8.4 and MariaDB 11.8.9 by asking for ALGORITHM=INSTANT
	// and INPLACE: removing, reordering and inserting a member are refused by
	// both, appending at the end is applied in place, and an append that
	// crosses 255 (ENUM) or a multiple of eight (SET) members is refused
	// again. Each rule compares the list the dev database reports with the
	// list the MODIFY or CHANGE assigns, and says which of those the
	// migration did; without that state the statement is still reported by
	// data-dependent/alter-column-type and locking/blocking-alter-table, and the
	// run names these rules as unmet (stokaro/ptah#2942).
	{Code: "MY110", Meaning: "removing enum values from a column requires a table copy", PtahRules: []string{"rewrite/remove-enum-value"}, Status: StatusCovered},
	{Code: "MY111", Meaning: "reordering enum values requires a table copy", PtahRules: []string{"rewrite/reorder-enum-values"}, Status: StatusCovered},
	{Code: "MY112", Meaning: "inserting enum values other than at the end requires a table copy", PtahRules: []string{"rewrite/insert-enum-value"}, Status: StatusCovered},
	{Code: "MY113", Meaning: "exceeding 256 enum values changes storage size and requires a table copy", PtahRules: []string{"rewrite/widen-enum"}, Status: StatusCovered},

	{Code: "MY120", Meaning: "removing set values from a column requires a table copy", PtahRules: []string{"rewrite/remove-set-member"}, Status: StatusCovered},
	{Code: "MY121", Meaning: "reordering set values requires a table copy", PtahRules: []string{"rewrite/reorder-set-members"}, Status: StatusCovered},
	{Code: "MY122", Meaning: "inserting set values other than at the end requires a table copy", PtahRules: []string{"rewrite/insert-set-member"}, Status: StatusCovered},
	{Code: "MY123", Meaning: "exceeding a set-size boundary changes storage size and requires a table copy", PtahRules: []string{"rewrite/widen-set"}, Status: StatusCovered},

	// The three copies below were measured on MySQL 8.4 and MariaDB 11.8.9
	// with ALGORITHM=INSTANT, INPLACE and LOCK=NONE (dialect/mysql/mysqllint/mysqlcost.go).
	// MY130 and MY136 compare the column's current type, character set and
	// collation, read from the dev database with the keys on the column, with
	// what the clause assigns, so a VARCHAR widened within one length-prefix
	// class or a utf8mb3 column converted to utf8mb4 is not reported as the
	// copy it is not, while a collation change or that same conversion on a
	// keyed column is reported as the copy MySQL makes of it; without that
	// state the statement is still reported by data-dependent/alter-column-type
	// and locking/blocking-alter-table, and the run names these rules as unmet
	// (stokaro/ptah#2942, stokaro/ptah#2957).
	{
		Code: "MY130", Meaning: "changing a column type requires a table copy", Pro: true,
		PtahRules: []string{"rewrite/alter-column-type"}, Status: StatusCovered,
		Note: "fires only for a change InnoDB refuses to apply in place, with the old and new type and the boundary, character set, collation or key that " +
			"decides it; rewrite/in-place-column-change is the info finding for the change applied in place",
	},
	{Code: "MY131", Meaning: "adding a foreign key blocks DML", Pro: true, PtahRules: []string{"locking/add-foreign-key"}, Status: StatusCovered},
	{Code: "MY132", Meaning: "adding a primary key requires a table rebuild", Pro: true, PtahRules: []string{"rewrite/add-primary-key"}, Status: StatusCovered},
	{
		Code: "MY133", Meaning: "dropping a primary key without adding one requires a table copy", Pro: true,
		PtahRules: []string{"rewrite/drop-primary-key"}, RelatedRules: []string{"integrity/drop-primary-key"}, Status: StatusCovered,
		Note: "MY133 names the copy and CD103 the lost uniqueness guarantee; the message names the MariaDB case where another NOT NULL UNIQUE key keeps the change in place",
	},
	{Code: "MY134", Meaning: "adding a FULLTEXT index blocks DML", Pro: true, PtahRules: []string{"locking/add-fulltext-index"}, Status: StatusCovered},
	{Code: "MY135", Meaning: "adding a SPATIAL index blocks DML", Pro: true, PtahRules: []string{"locking/add-spatial-index"}, Status: StatusCovered},
	{
		Code: "MY136", Meaning: "changing the table character set requires a table rebuild", Pro: true,
		PtahRules: []string{"rewrite/convert-charset"}, Status: StatusCovered,
		Note: "names the columns whose new character set or collation forces the copy; a conversion that touches no column, or only utf8mb3 to utf8mb4 on short VARCHAR and CHAR columns no key covers, is not reported",
	},
	{
		Code: "MY137", Meaning: "modifying the primary key rebuilds the table and its secondary indexes", Pro: true,
		PtahRules: []string{"rewrite/replace-primary-key"}, Status: StatusCovered,
		Note: "one statement that drops and adds; measured in place with writes allowed, so it subsumes MY132 rather than repeating it, and leaves CD103 to report the identity loss",
	},
	{
		Code: "MY138", Meaning: "changing the storage engine requires a table copy and blocks DML", Pro: true,
		PtahRules: []string{"rewrite/change-engine"}, Status: StatusCovered,
		Note: "any ENGINE= clause, including one naming the engine the table already uses, which costs the same because it is the documented way to force a rebuild",
	},
	{
		Code: "MY139", Meaning: "partitioning or removing partitioning requires a table copy and blocks DML", Pro: true,
		PtahRules: []string{"rewrite/change-partitioning"}, Status: StatusCovered,
		Note: "MySQL requires a copy and at least LOCK=SHARED. The clauses precede PARTITION BY or REMOVE PARTITIONING",
	},
	{
		Code: "MY140", Meaning: "adding a STORED generated column requires a table copy and blocks DML", Pro: true,
		PtahRules: []string{"rewrite/add-stored-generated-column"}, Status: StatusCovered,
	},
	{
		Code: "MY141", Meaning: "adding an AUTO_INCREMENT column rebuilds the table and blocks DML", Pro: true,
		PtahRules: []string{"locking/add-auto-increment-column"}, Status: StatusCovered,
		Note: "the rebuild is in place and writes still stop: LOCK=NONE is refused, which is why the finding reports cost and locking separately",
	},
	{
		Code: "MY142", Meaning: "adding a column before existing columns prevents an instant operation on older versions", Pro: true,
		PtahRules: []string{"rewrite/add-column-before-existing"}, Status: StatusCovered,
		Note: "reports only where the server the run plans against lacks the instant placement, read from `--server-version` or the dev database: MySQL before 8.0.29 and MariaDB before 10.4",
	},
	{
		Code: "MY143", Meaning: "modifying a generated column requires a table copy and blocks DML", Pro: true,
		PtahRules: []string{"rewrite/modify-generated-column"}, Status: StatusCovered,
		Note: "the MODIFY and CHANGE side; adding one is MY140, and data-dependent/alter-column-type still reports the type change where the declared type moves",
	},
	{
		Code: "MY144", Meaning: "adding a CHECK constraint scans all existing rows", Pro: true,
		PtahRules: []string{"locking/add-check"}, Status: StatusCovered,
	},
	{
		Code: "MY145", Meaning: "modifying or enforcing a CHECK constraint re-validates all existing rows", Pro: true,
		PtahRules: []string{"locking/enforce-check"}, Status: StatusCovered,
		Note: "MySQL only: MariaDB has no ENFORCED or NOT ENFORCED syntax, so a mariadb finding would describe a statement that server refuses to parse",
	},
	{
		Code: "MY146", Meaning: "dropping system versioning permanently deletes all history rows", Pro: true,
		PtahRules: []string{"destructive/drop-system-versioning"}, Status: StatusCovered,
		Note: "MariaDB only: MySQL 8.4 has no system versioning at all; reported as an error because the history is deleted rather than made expensive",
	},
	{
		Code: "MY147", Meaning: "changing column nullability requires a table rebuild", Pro: true,
		PtahRules: []string{"rewrite/set-not-null"}, Status: StatusCovered,
		Note: "the cost; measured in place with writes allowed. Whether an existing NULL fails the statement is the separate question data-dependent/set-not-null answers from the baseline",
	},
	{
		Code: "MY148", Meaning: "changing a column character set or collation requires a table copy and blocks DML", Pro: true,
		RelatedRules: []string{"rewrite/alter-column-type"}, Status: StatusPartial,
		Note: "MY130 names this consequence where it can prove the copy from the dev database; without that baseline, or on a spelling it cannot resolve to a before-and-after, the statement is not reported",
	},

	{
		Code: "LT101", Meaning: "modifying a nullable column to non-nullable without a DEFAULT", PtahRules: []string{"rewrite/set-not-null"}, Status: StatusCovered,
		// Measured on v1.4.0 against SQLite: a new_t copy that declares a
		// nullable column NOT NULL without a DEFAULT is a warning, one per
		// column, and the run exits 0.
		Community: CommunityWarning,
	},

	{
		Code: "PG101", Meaning: "index created without CONCURRENTLY", Pro: true,
		PtahRules: []string{"locking/create-index"}, Status: StatusCovered,
		Note: "on a TimescaleDB hypertable, which refuses CONCURRENTLY, the message names the per-chunk build instead when the dev database shows the table is one; that build is not reported",
		// Measured on v1.4.0 against PostgreSQL 17: CREATE UNIQUE INDEX and
		// CREATE INDEX without CONCURRENTLY print no PG101.
		Community: CommunitySilent,
	},
	{Code: "PG102", Meaning: "index dropped without CONCURRENTLY", Pro: true, PtahRules: []string{"locking/drop-index"}, Status: StatusCovered},
	{
		Code: "PG103", Meaning: "concurrent operation without the atlas:txmode none header", Pro: true,
		PtahRules: []string{"transaction/concurrent-index"}, Status: StatusCovered,
		Note: "the atlas:txmode none header and Ptah's own directive both silence it, and so does a golang-migrate file that holds nothing else",
	},
	{Code: "PG104", Meaning: "PRIMARY KEY creation acquires an ACCESS EXCLUSIVE lock", Pro: true, PtahRules: []string{"locking/add-primary-key"}, Status: StatusCovered},
	// Measured on v1.4.0 against PostgreSQL 17: ADD CONSTRAINT name UNIQUE
	// (c) and ADD UNIQUE (c) print MF101 and no PG105.
	{
		Code: "PG105", Meaning: "UNIQUE constraint creation acquires an ACCESS EXCLUSIVE lock", Pro: true,
		PtahRules: []string{"locking/add-unique-constraint"}, Status: StatusCovered, Community: CommunitySilent,
	},
	{Code: "PG110", Meaning: "creating a table with non-optimal data alignment", PtahRules: []string{"design/column-alignment"}, Status: StatusCovered},

	// Both rows below were measured on PostgreSQL 18.6 by relfilenode and the
	// heap-scan counter (dialect/postgres/pglint/pgcost.go). PG301 compares the
	// column's current type and collation, read from the dev database with
	// the indexes on the column, with the clause's, so a widening PostgreSQL
	// applies as a catalog edit is not reported as a rewrite and a collation
	// change is reported as the index rebuild it is; PG304 reads the key
	// columns' nullability the same way, and for a USING INDEX form the key
	// columns of the index it names. Without that state
	// data-dependent/alter-column-type and PG104 keep the statement and the run
	// names these rules as unmet (stokaro/ptah#2942, stokaro/ptah#2957).
	{
		Code: "PG301", Meaning: "a column type change requires a table and index rewrite", Pro: true,
		PtahRules: []string{"rewrite/alter-column-type"}, Status: StatusCovered,
		Note: "fires for a change PostgreSQL rewrites for, naming the abort a value can cause, and for a collation change on an indexed column, naming the " +
			"indexes it rebuilds; rewrite/in-place-column-change is the info finding for a catalog edit",
	},
	{Code: "PG302", Meaning: "a volatile DEFAULT on an added column rewrites the table", Pro: true, PtahRules: []string{"rewrite/volatile-default"}, Status: StatusCovered},
	// The community binary v1.4.0 has no PG303 and reports ALTER COLUMN c
	// SET NOT NULL on PostgreSQL 17 as MF104, so the strict policy prints the
	// finding there.
	{
		Code: "PG303", Meaning: "SET NOT NULL scans existing rows", Pro: true, PtahRules: []string{"locking/set-not-null"}, Status: StatusCovered,
		CommunityCode: "MF104",
	},
	{
		Code: "PG304", Meaning: "PRIMARY KEY on nullable columns requires a full scan", Pro: true,
		PtahRules: []string{"locking/add-primary-key-on-nullable"}, RelatedRules: []string{"locking/add-primary-key"}, Status: StatusCovered,
		Note: "PG304 names the columns the key sets NOT NULL and the extra scan that costs, for a column list and for USING INDEX alike; PG104 names the lock every ADD PRIMARY KEY takes",
	},
	{Code: "PG305", Meaning: "a CHECK constraint requires a full table scan", Pro: true, PtahRules: []string{"locking/add-check"}, Status: StatusCovered},
	{Code: "PG306", Meaning: "a FOREIGN KEY requires a full scan and blocks writes", Pro: true, PtahRules: []string{"locking/add-foreign-key"}, Status: StatusCovered},
	{Code: "PG307", Meaning: "a logging-mode change rewrites the table", Pro: true, PtahRules: []string{"rewrite/set-persistence"}, Status: StatusCovered},
	{Code: "PG308", Meaning: "trigger creation acquires a SHARE ROW EXCLUSIVE lock", Pro: true, PtahRules: []string{"locking/create-trigger"}, Status: StatusCovered},
	{Code: "PG309", Meaning: "a STORED generated column rewrites the table", Pro: true, PtahRules: []string{"rewrite/add-stored-generated-column"}, Status: StatusCovered},
	{Code: "PG310", Meaning: "an identity column rewrites the table", Pro: true, PtahRules: []string{"rewrite/add-identity-column"}, Status: StatusCovered},
	{Code: "PG311", Meaning: "an access-method change rewrites the table", Pro: true, PtahRules: []string{"rewrite/set-access-method"}, Status: StatusCovered},
	{
		Code: "PG108", Meaning: "an index on a partitioned table blocks writes on all its partitions", Pro: true,
		PtahRules: []string{"locking/partitioned-index"}, Status: StatusPartial,
		Note: "reported where the migration declares the parent PARTITION BY, or the dev database shows an earlier parent partitioned; " +
			"without a dev database PG101 reports it instead",
	},
	{
		Code: "PG109", Meaning: "an EXCLUDE constraint takes an ACCESS EXCLUSIVE lock and scans the table", Pro: true,
		PtahRules: []string{"locking/add-exclusion-constraint"}, Status: StatusCovered,
	},
	{
		Code: "PG312", Meaning: "redefining a primary key builds its unique index under an ACCESS EXCLUSIVE lock", Pro: true,
		PtahRules: []string{"locking/replace-primary-key"}, Status: StatusCovered,
		Note: "distinct from security/definer-without-search-path, which is about a SECURITY DEFINER routine; the USING INDEX form builds nothing under the lock and is not reported",
	},
	{
		Code: "PG314", Meaning: "changing REPLICA IDENTITY to FULL or NOTHING risks the logical replication setup", Pro: true,
		PtahRules: []string{"rollout/weaken-replica-identity"}, Status: StatusCovered,
		Note: "FULL and NOTHING carry different consequences and are reported with different messages; DEFAULT and USING INDEX keep a usable row identity and are not reported",
	},
	{
		Code: "PG320", Meaning: "disabling autovacuum lets dead rows accumulate", Pro: true,
		PtahRules: []string{"design/disable-autovacuum"}, Status: StatusCovered,
		Note: "the one rule here whose hazard is not a lock or a rewrite: the statement takes only a SHARE UPDATE EXCLUSIVE lock and the cost is paid later",
	},

	// The three rows below were measured with migrate lint on the community
	// binary v1.3.0 on PostgreSQL 17, each over an ALTER TABLE ... DROP
	// CONSTRAINT of a constraint an earlier version declared: a foreign key
	// prints CD101 as a warning and exits 0, and a check, a primary key and
	// a unique constraint print nothing. The ANSI form names no kind, so the
	// foreign key reaches CD101 through the kind the dev database records.
	{
		Code: "CD101", Meaning: "a foreign-key constraint was dropped", Pro: true,
		PtahRules: []string{"integrity/drop-foreign-key", "integrity/drop-untyped-constraint"}, Status: StatusCovered,
		Note:      "a DROP CONSTRAINT is typed from the dev database; one it cannot type keeps the untyped rule's name",
		Community: CommunityWarning,
	},
	{Code: "CD102", Meaning: "a check constraint was dropped", Pro: true, PtahRules: []string{"integrity/drop-check"}, Status: StatusCovered, Community: CommunitySilent},
	{Code: "CD103", Meaning: "a primary-key constraint was dropped", Pro: true, PtahRules: []string{"integrity/drop-primary-key"}, Status: StatusCovered, Community: CommunitySilent},

	{Code: "CH301", Meaning: "a column type or nullability change rewrites existing parts", Pro: true, PtahRules: []string{"rewrite/mutate-column"}, RelatedRules: []string{"data-dependent/alter-column-type"}, Status: StatusCovered},
	{Code: "CH302", Meaning: "rebuilding through EXCHANGE TABLES can lose concurrent writes", Pro: true, PtahRules: []string{"rewrite/exchange-tables"}, Status: StatusCovered},
	{Code: "CH303", Meaning: "materializing an index or projection builds it over existing parts", Pro: true, PtahRules: []string{"rewrite/materialize-parts"}, Status: StatusCovered},
	{Code: "PG115", Meaning: "a lock-safe materialized view swap runs outside a transaction", Pro: true, Status: StatusAbsent, Note: "Ptah does not recognize this swap as a unit"},
	{Code: "TX102", Meaning: "a statement carries a file-level transaction directive", Pro: true, Status: StatusAbsent, Note: "Ptah does not lint placement of the atlas:txmode directive"},
	{Code: "TX101", Meaning: "statements cannot run in a single transaction", Pro: true, PtahRules: []string{"transaction/mixed-statements"}, Status: StatusCovered},
	{Code: "TX201", Meaning: "a nested transaction was detected", Pro: true, PtahRules: []string{"transaction/explicit-transaction"}, Status: StatusCovered,
		Note: "reported on every engine the migrator applies, because the migrator refuses the file; a golang-migrate file on PostgreSQL, up or down, is read as the migrator runs its own transactions"},

	// The six naming rules read the convention a project configures, as the
	// `naming` section of .ptah-lint.yaml or the `lint { naming { } }` block
	// of a project file, and stay silent without one: the convention is the
	// project's to state (migration/lint/naming.go, stokaro/ptah#2942).
	{Code: "NM101", Meaning: "a schema name violates the naming convention", PtahRules: []string{"naming/schema-name"}, Status: StatusCovered, Note: "needs a configured naming convention"},
	{Code: "NM102", Meaning: "a table name violates the naming convention", PtahRules: []string{"naming/table-name"}, Status: StatusCovered, Note: "needs a configured naming convention"},
	{Code: "NM103", Meaning: "a column name violates the naming convention", PtahRules: []string{"naming/column-name"}, Status: StatusCovered, Note: "needs a configured naming convention"},
	{
		Code: "NM104", Meaning: "an index name violates the naming convention", PtahRules: []string{"naming/index-name"}, Status: StatusCovered,
		Note: "needs a configured naming convention; a unique or primary key constraint counts as an index, as it does for Atlas",
	},
	{Code: "NM105", Meaning: "a foreign-key constraint name violates the naming convention", PtahRules: []string{"naming/foreign-key-name"}, Status: StatusCovered, Note: "needs a configured naming convention"},
	{Code: "NM106", Meaning: "a check constraint name violates the naming convention", PtahRules: []string{"naming/check-name"}, Status: StatusCovered, Note: "needs a configured naming convention"},

	// What Atlas analyzes is dynamic SQL built by concatenation or
	// interpolation in EXEC and EXECUTE statements; what Ptah observes is the
	// tokenized body of a routine the migration defines, once a dialect names
	// its language: PL/pgSQL EXECUTE, MySQL PREPARE FROM, T-SQL EXEC and
	// sp_executesql (migration/lint/injection.go, stokaro/ptah#2942). A value
	// that reaches the routine from outside is not visible and not claimed.
	{
		Code: "SA101", Meaning: "a possible SQL injection vulnerability was detected",
		PtahRules: []string{"security/dynamic-sql-from-value"}, Status: StatusCovered,
		Note: "reports a routine body that builds its statement from an unquoted value; a literal text, quote_ident/quote_literal, format's %I and %L, QUOTENAME, and parameters are the safe forms it leaves alone",
	},

	{
		Code: "OW101", Meaning: "a user is not authorized to modify a resource", Pro: true, Status: StatusWaived,
		Note: "binds to a schema-ownership annotation set and an account model Ptah does not have",
	},
	{
		Code: "OW102", Meaning: "a user is explicitly denied access to a resource", Pro: true, Status: StatusWaived,
		Note: "same reason as OW101",
	},
}

// Checks returns every documented Atlas check code and Ptah's status on it.
func Checks() []Check {
	out := make([]Check, len(checks))
	copy(out, checks)
	return out
}

// checkFor finds one Atlas check by code.
func checkFor(code string) (Check, bool) {
	return checkIn(checks, code)
}

// checkIn returns the row of code in rows.
func checkIn(rows []Check, code string) (Check, bool) {
	for _, check := range rows {
		if check.Code == code {
			return check, true
		}
	}
	return Check{}, false
}

// Counts totals the statuses, so the page's summary sentence is counted
// rather than remembered.
func Counts() map[Status]int {
	counts := make(map[Status]int)
	for _, check := range checks {
		counts[check.Status]++
	}
	return counts
}
