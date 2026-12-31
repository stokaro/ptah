package builtindialects

import "ptah.run/core/platform/descriptor"

// The migrator's statements that several engines share. An engine's own
// RevisionTable names the ones it takes; descriptor.RevisionTable says what
// each placeholder holds.

// createRevisions is the revision table in Ptah's layout, as an engine with
// BIGINT, TEXT and an inline PRIMARY KEY spells it.
var createRevisions = revisionDDL("TEXT", "TIMESTAMP NOT NULL")

func revisionDDL(diagnosticType, appliedAt string) string {
	return `CREATE TABLE IF NOT EXISTS {table} (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    applied_at ` + appliedAt + `,
    state VARCHAR(32) NOT NULL DEFAULT 'applied',
    applied INTEGER NOT NULL DEFAULT 1,
    total INTEGER NOT NULL DEFAULT 1,
    error ` + diagnosticType + ` NULL,
    error_stmt ` + diagnosticType + ` NULL,
    execution_time_ms BIGINT NOT NULL DEFAULT 0,
    checksum VARCHAR(64) NOT NULL DEFAULT ''
){engine}`
}

// createAtlasRevisions is the revision table in Atlas's layout, with a JSON
// partial_hashes column.
const createAtlasRevisions = `CREATE TABLE IF NOT EXISTS {table} (
    version VARCHAR(255) PRIMARY KEY,
    description TEXT NOT NULL,
    type BIGINT NOT NULL DEFAULT 2,
    applied BIGINT NOT NULL DEFAULT 0,
    total BIGINT NOT NULL DEFAULT 0,
    executed_at TIMESTAMP NOT NULL,
    execution_time BIGINT NOT NULL,
    error TEXT NULL,
    error_stmt TEXT NULL,
    hash VARCHAR(255) NOT NULL,
    partial_hashes JSON NULL,
    operator_version VARCHAR(255) NOT NULL
){engine}`

// createPostgresAtlasRevisions is Atlas's layout as the PostgreSQL family
// spells it: TIMESTAMPTZ and JSONB, the spellings Spanner's PostgreSQL
// interface has too.
const createPostgresAtlasRevisions = `CREATE TABLE IF NOT EXISTS {table} (
    version VARCHAR PRIMARY KEY,
    description VARCHAR NOT NULL,
    type BIGINT NOT NULL DEFAULT 2,
    applied BIGINT NOT NULL DEFAULT 0,
    total BIGINT NOT NULL DEFAULT 0,
    executed_at TIMESTAMPTZ NOT NULL,
    execution_time BIGINT NOT NULL,
    error TEXT NULL,
    error_stmt TEXT NULL,
    hash VARCHAR NOT NULL,
    partial_hashes JSONB NULL,
    operator_version VARCHAR NOT NULL
)`

// createTags is the tag table. Its version column is a signed BIGINT rather
// than the revision table's version type, because a tag selects a numeric
// schema version even where revisions are stored under Atlas's string
// tokens.
const createTags = `CREATE TABLE IF NOT EXISTS {table} (
    tag VARCHAR(255) NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    recorded_at TIMESTAMP NOT NULL
)`

// createLog is the operation log. The primary key is (run_id, seq) rather
// than a generated identity, because every engine spells auto-increment
// differently and the order the log needs is the order the migrator wrote
// its entries in. run_reference, actor_origin and repeatable come last
// because the migrator adds them there to a log an older layout created.
var createLog = logDDL("TEXT")

func logDDL(diagnosticType string) string {
	return `CREATE TABLE IF NOT EXISTS {table} (
    run_id VARCHAR(64) NOT NULL,
    seq BIGINT NOT NULL,
    operation VARCHAR(32) NOT NULL,
    version BIGINT NOT NULL,
    state VARCHAR(32) NOT NULL,
    actor VARCHAR(256) NULL,
    actor_source VARCHAR(32) NOT NULL,
    checksum VARCHAR(64) NULL,
    logged_at TIMESTAMP NOT NULL,
    error ` + diagnosticType + ` NULL,
    run_reference VARCHAR(255) NULL,
    actor_origin VARCHAR(64) NULL,
    repeatable VARCHAR(255) NULL,
    PRIMARY KEY (run_id, seq)
){engine}`
}

// createApplyLog is the log `ptah schema apply` keeps, keyed as the operation
// log is: one run writes a start and an outcome under one run_id.
const createApplyLog = `CREATE TABLE IF NOT EXISTS {table} (
    run_id VARCHAR(64) NOT NULL,
    seq BIGINT NOT NULL,
    run_reference VARCHAR(255) NULL,
    state VARCHAR(32) NOT NULL,
    actor VARCHAR(256) NULL,
    actor_source VARCHAR(32) NOT NULL,
    actor_origin VARCHAR(64) NULL,
    plan_name VARCHAR(255) NULL,
    plan_digest VARCHAR(80) NULL,
    statement_count INTEGER NOT NULL,
    error_position INTEGER NULL,
    logged_at TIMESTAMP NOT NULL,
    error TEXT NULL,
    error_stmt TEXT NULL,
    PRIMARY KEY (run_id, seq)
){engine}`

// createRepeatablesColumns is the record of repeatable migrations, one row
// per identity, up to its last column. checksum is the digest of the content
// that last applied, empty until one has; the attempt columns describe the
// last attempt, whichever way it went. An engine states the record only where
// the migrator's repeatable path is measured, so leaving it out is what
// refuses the path elsewhere. integration/migrator/repeatable_engines_live_test.go
// runs that path on every server engine that states one.
const createRepeatablesColumns = `CREATE TABLE IF NOT EXISTS {table} (
    identity VARCHAR(255) NOT NULL PRIMARY KEY,
    checksum VARCHAR(64) NOT NULL DEFAULT '',
    state VARCHAR(32) NOT NULL,
    attempt_checksum VARCHAR(64) NOT NULL,
    attempt_order INTEGER NOT NULL,
    transactional INTEGER NOT NULL,
    run_id VARCHAR(64) NOT NULL,
    attempted_at TIMESTAMP NOT NULL,
    applied_at TIMESTAMP NULL,
    error TEXT NULL,
`

// createRepeatables is the record on the PostgreSQL family. body is the
// content that last applied, byte for byte, which is what lets a drift check
// replay a repeatable migration whose file changed or is gone. It is binary
// so the bytes the digest covers are the bytes read back, whatever encoding
// the file is in.
const createRepeatables = createRepeatablesColumns + `    body BYTEA NULL
){engine}`

// sqliteCreateRepeatables is the record on SQLite, whose binary type is BLOB.
const sqliteCreateRepeatables = createRepeatablesColumns + `    body BLOB NULL
){engine}`

// respellRevision gives a revision row its file's version spelling in place.
func respellRevision() []string {
	return []string{"UPDATE {table} SET version = '{file}' WHERE version = '{recorded}'"}
}

// createSchema creates a schema with the IF NOT EXISTS guard.
const createSchema = "CREATE SCHEMA IF NOT EXISTS {schema}"

// updateRevision rewrites one revision row in place.
const updateRevision = `UPDATE {table}
SET {assignments}
WHERE version = ?`

// upsertTagOnConflict moves a tag with ON CONFLICT, as the PostgreSQL family
// and SQLite spell it.
const upsertTagOnConflict = "INSERT INTO {table} (tag, version, recorded_at) VALUES (?, ?, ?)" +
	" ON CONFLICT (tag) DO UPDATE SET version = EXCLUDED.version," +
	" recorded_at = EXCLUDED.recorded_at"

// upsertTagOnDuplicateKey moves a tag with ON DUPLICATE KEY UPDATE.
const upsertTagOnDuplicateKey = "INSERT INTO {table} (tag, version, recorded_at) VALUES (?, ?, ?)" +
	" ON DUPLICATE KEY UPDATE version = VALUES(version), recorded_at = VALUES(recorded_at)"

// conflictOnConflict and conflictOnConflictAtlas make a forced revision
// replace the row its version has, as the PostgreSQL family spells it.
const (
	conflictOnConflict = `ON CONFLICT (version) DO UPDATE SET
description = EXCLUDED.description,
applied_at = EXCLUDED.applied_at,
state = EXCLUDED.state,
applied = EXCLUDED.applied,
total = EXCLUDED.total,
error = NULL,
error_stmt = NULL,
execution_time_ms = EXCLUDED.execution_time_ms,
checksum = EXCLUDED.checksum`
	conflictOnConflictAtlas = `ON CONFLICT (version) DO UPDATE SET
description = EXCLUDED.description,
type = EXCLUDED.type,
applied = EXCLUDED.applied,
total = EXCLUDED.total,
executed_at = EXCLUDED.executed_at,
execution_time = EXCLUDED.execution_time,
error = '',
error_stmt = '',
hash = EXCLUDED.hash,
partial_hashes = EXCLUDED.partial_hashes,
operator_version = EXCLUDED.operator_version`
)

// postgresFamilyRevisionTable is how PostgreSQL, CockroachDB and YugabyteDB
// keep the migrator's tables: they share the wire protocol, the catalog and
// every statement here.
func postgresFamilyRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create:      createRevisions,
		CreateAtlas: createPostgresAtlasRevisions,
		CreateTags: `CREATE TABLE IF NOT EXISTS {table} (
    tag VARCHAR(255) NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
)`,
		CreateLog:         createLog,
		CreateApplyLog:    createApplyLog,
		CreateRepeatables: createRepeatables,
		CreateSchema:      createSchema,
		FirstRow:          descriptor.FirstRowLimit,
		RowLock:           descriptor.RowLockForUpdate,
		Update:            updateRevision,
		Respell:           respellRevision(),
		Conflict:          conflictOnConflict,
		ConflictAtlas:     conflictOnConflictAtlas,
		UpsertTag:         upsertTagOnConflict,
		VersionCast:       "BIGINT",
		VersionLiteral:    descriptor.VersionLiteralDollar,
		DerivedTableAs:    " AS",
		AtlasSchema:       descriptor.AtlasSchemaSearchPath,
	}
}

// GenericRevisionTable is what the migrator writes for an engine whose
// descriptor states no revision table: the spellings several built-in
// engines share. Each call returns new values.
func GenericRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create:         createRevisions,
		CreateAtlas:    createAtlasRevisions,
		CreateTags:     createTags,
		CreateLog:      createLog,
		CreateApplyLog: createApplyLog,
		CreateSchema:   createSchema,
		FirstRow:       descriptor.FirstRowLimit,
		Update:         updateRevision,
		Respell:        respellRevision(),
		UpsertTag:      upsertTagOnDuplicateKey,
		VersionCast:    "BIGINT",
		VersionLiteral: descriptor.VersionLiteralStandard,
		DerivedTableAs: " AS",
	}
}
