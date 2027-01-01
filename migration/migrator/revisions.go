package migrator

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasretry"
	"ptah.run/internal/atlastxmode"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/dblock"
	"ptah.run/internal/ddltx"
	"ptah.run/internal/execoutcome"
	"ptah.run/internal/migrationsplit"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sensitivesql"
	"ptah.run/internal/servercode"
	"ptah.run/internal/txcontrol"
)

const (
	ptahOperatorVersion          = revisiontable.PtahOperatorVersion
	ptahDownOperatorVersion      = revisiontable.DownOperatorVersion
	atlasNullJSON                = "null"
	atlasSetMaxAttempts          = 3
	revisionWriteTimeout         = 10 * time.Second
	atlasIdentityCollationBlock  = 200
	unknownCommitOutcomeError    = "the migration transaction commit outcome is unknown"
	unknownStatementOutcomeError = "statement execution outcome is unknown after process interruption"
	// providerUnknownOutcomePrefix begins the error of a row whose unit the
	// provider answered with an unknown outcome and a reason; the reason
	// follows it. It replaces the in-flight mark and says the same thing,
	// with the provider's reason.
	providerUnknownOutcomePrefix = "the provider cannot tell whether the unit took effect: "
	// serverUnknownOutcomePrefix begins the error of a row whose statement the
	// server answered with an error that does not say whether the statement
	// took effect; the server's error follows it. It replaces the in-flight
	// mark as providerUnknownOutcomePrefix does.
	serverUnknownOutcomePrefix = "the server's error does not say whether the statement took effect: "
)

// Revision states a [MigrationRevision] reports. They describe one row of the
// metadata table, and are not the MigrationState constants, which describe a
// migration of the directory in a [MigrationRecord].
const (
	// RevisionStateApplied is a row whose migration ran to its end.
	RevisionStateApplied = "applied"
	// RevisionStatePending is a row an attempt wrote and did not finish.
	// Statements of that attempt may be committed. It does not mean a migration
	// that waits to run: such a migration has no row.
	RevisionStatePending = "pending"
	// RevisionStateFailed is a row whose attempt stopped with an error. Error and
	// ErrorStatement say which, and Applied counts the statements that stayed. The
	// Atlas table format stores no state, so there a row with statements left to
	// run reads as failed too, with an empty Error while its run goes on.
	RevisionStateFailed = "failed"
)

// MigrationRevision records one row from the migration metadata table.
type MigrationRevision struct {
	Version      int64  `json:"version"`
	AtlasVersion string `json:"atlas_version,omitempty"`
	Description  string `json:"description"`
	// State is RevisionStateApplied, RevisionStatePending or
	// RevisionStateFailed. Dirty answers whether the row needs a repair.
	State string `json:"state"`
	// Direction is the direction that recorded this row. A row left behind by
	// a rollback that stopped halfway reads MigrationDirectionDown, which is
	// what routes `migrations repair --resume-from` to the down body instead of
	// the up body. Rows written before Ptah recorded the direction read
	// MigrationDirectionUp. Atlas-layout rows written by Ptah carry the down
	// marker in operator_version because that schema has no direction column.
	Direction MigrationDirection `json:"direction,omitempty"`
	AtlasType AtlasRevisionType  `json:"atlas_type,omitempty"`
	Applied   int                `json:"applied"`
	Total     int                `json:"total"`
	Error     string             `json:"error,omitempty"`
	// ErrorStatement is the statement the row's error is about. A statement
	// longer than 32 KiB ends with the number of bytes left out.
	ErrorStatement string        `json:"error_stmt,omitempty"`
	ExecutionTime  time.Duration `json:"execution_time"`
	// Checksum is the canonical full migration checksum on a clean native row.
	// A dirty native row with committed progress uses a partial:h1: cumulative
	// source-prefix digest so a resume can prove which statements it may skip.
	// Atlas-format rows keep the Atlas hash here and use partial_hashes internally.
	Checksum        string    `json:"checksum,omitempty"`
	AppliedAt       time.Time `json:"applied_at"`
	OperatorVersion string    `json:"operator_version,omitempty"`
	Dirty           bool      `json:"dirty"`
	ChecksumCurrent string    `json:"checksum_current,omitempty"`
	hasAtlasVersion bool
	partialHashes   []string
	// fileSpelling is the version token the directory's Atlas file spells for
	// this native row's number, such as 001 for 1. A native table stores only
	// the number, and without this the row and its file 001_init.sql would
	// compare under two keys and the file would read as missing.
	fileSpelling string
	// positionKeyed marks a row read for a directory whose migrations run
	// under their positions, where Version is a position and never a number
	// the row records.
	positionKeyed bool
}

// MarshalJSON preserves the presence of an exact empty Atlas revision
// identity while keeping the atlas_version member absent for ordinary numeric
// revisions. The standard omitempty behavior cannot distinguish those states.
func (r MigrationRevision) MarshalJSON() ([]byte, error) {
	type revisionJSON MigrationRevision
	if !r.hasAtlasVersion && r.AtlasVersion == "" {
		return json.Marshal(revisionJSON(r))
	}
	return json.Marshal(struct {
		revisionJSON
		AtlasVersion string `json:"atlas_version"`
	}{
		revisionJSON: revisionJSON(r),
		AtlasVersion: r.AtlasVersion,
	})
}

// UnmarshalJSON restores the presence of an Atlas revision identity, including
// the empty identity used by one Flyway repeatable migration.
func (r *MigrationRevision) UnmarshalJSON(data []byte) error {
	type revisionJSON MigrationRevision
	decoded := struct {
		revisionJSON
		AtlasVersion *string `json:"atlas_version"`
	}{}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*r = MigrationRevision(decoded.revisionJSON)
	if decoded.AtlasVersion != nil {
		r.AtlasVersion = *decoded.AtlasVersion
		r.hasAtlasVersion = true
	}
	return nil
}

// RevisionVersion returns the exact revision-table version token when the
// revision came from an Atlas-format table. A row from a native table returns
// the version as the migration directory's file name spells it when an Atlas
// file carries it, such as 001, and the decimal numeric version otherwise.
func (r MigrationRevision) RevisionVersion() string {
	if r.hasAtlasVersion || r.AtlasVersion != "" {
		return r.AtlasVersion
	}
	if r.fileSpelling != "" {
		return r.fileSpelling
	}
	return strconv.FormatInt(r.Version, 10)
}

// MayBeRunning identifies a pending checkpoint for which an active runner
// and an interrupted one leave the same evidence.
func (r MigrationRevision) MayBeRunning() bool {
	// Atlas has no pending state. A transactional run writes a zero
	// progress row with no error before it executes the first statement.
	incompleteAtlas := r.hasAtlasVersion && r.Applied < r.Total
	return r.Error == unknownStatementOutcomeError || r.Error == "" && (r.State == RevisionStatePending || incompleteAtlas)
}

// StatementOutcomeUnknown reports whether the row cannot say how far the
// migration got: the run was interrupted while a statement was executing, so
// whether that statement committed was never recorded; the server answered the
// statement with an error that leaves its outcome open; or the rollback of the
// migration's transaction may have left some statements in place, as
// [MigrationRevision.RollbackLeftUnknown] reports.
//
// It separates a revision that says nothing reached the database from one that
// cannot say: [MigrationRevision.Applied] reads 0 in both. Rerunning the migration
// can repeat committed SQL and resuming past it can skip SQL that never ran. Such
// a revision is ended by hand -- inspect the database, then repair it.
func (r MigrationRevision) StatementOutcomeUnknown() bool {
	return unknownOutcomeRecorded(r.Error)
}

// RollbackLeftUnknown reports the last cause [MigrationRevision.StatementOutcomeUnknown]
// names, where no count of leading statements describes what the database holds. A
// schema statement of the migration stayed after its transaction rolled back, and a
// statement ahead of it did not; or a procedure or a trigger ended the transaction
// before the rollback.
func (r MigrationRevision) RollbackLeftUnknown() bool {
	return rollbackLeftUnknown(r.Error)
}

// LacksFailureNote reports a dirty row whose error says nothing about what the
// database kept, neither of the failed statement nor of the transaction around
// it. This version of Ptah adds that to every failure that leaves a doubt. So a
// row whose outcome is in doubt ([MigrationRevision.StatementOutcomeUnknown],
// [Migrator.RevisionMayHaveCommittedPart]) and that lacks the note was written by
// another tool or an older Ptah. A run in one transaction counts none of its
// statements, so the statement that failed can come after the one that follows
// [MigrationRevision.Applied].
func (r MigrationRevision) LacksFailureNote() bool {
	return r.Dirty && r.Error != "" && !inFlightOutcomeUnknown(r.Error) && !rollbackLeftUnknown(r.Error) &&
		!hasFailureNote(r.Error)
}

// unknownOutcomeRecorded reports whether a row's error says the row cannot tell
// how far the migration got, in either of the two ways it can say so, or is a
// server's error that leaves it open ([servercode.WrittenOutcomeOpen]). This
// version of Ptah never records the last one alone: it adds what it knows of the
// statement. So a row that has the error and nothing else comes from another
// tool or an older Ptah, which did not judge it.
func unknownOutcomeRecorded(recorded string) bool {
	return inFlightOutcomeUnknown(recorded) || rollbackLeftUnknown(recorded) ||
		servercode.WrittenOutcomeOpen(recorded) && !hasFailureNote(recorded)
}

// hasFailureNote reports a recorded error that ends with what the failed
// statement left ([statementRemains]).
func hasFailureNote(recorded string) bool {
	return strings.HasSuffix(recorded, keptNothingNote) || strings.HasSuffix(recorded, committedPartNote)
}

// inFlightOutcomeUnknown reports whether a row's error says one statement or
// unit was in flight and nobody knows whether it took effect: the mark the
// migrator writes before it runs one, or the reason of the provider or of the
// server that replaced the mark when the answer left the outcome unknown.
func inFlightOutcomeUnknown(recorded string) bool {
	return recorded == unknownCommitOutcomeError || recorded == unknownStatementOutcomeError ||
		strings.HasPrefix(recorded, providerUnknownOutcomePrefix) ||
		strings.HasPrefix(recorded, serverUnknownOutcomePrefix)
}

// DirtyMigrationError reports that a previous migration run left a dirty row.
type DirtyMigrationError struct {
	Revision MigrationRevision
}

func (e *DirtyMigrationError) Error() string {
	version := e.Revision.RevisionVersion()
	if e.Revision.hasAtlasVersion && version == "" {
		version = `""`
	}
	return fmt.Sprintf(
		"migration %s is dirty: state=%s applied=%d/%d error=%q error_stmt=%q",
		version,
		e.Revision.State,
		e.Revision.Applied,
		e.Revision.Total,
		e.Revision.Error,
		e.Revision.ErrorStatement,
	)
}

// IsDirtyMigration reports whether err wraps a dirty migration error.
func IsDirtyMigration(err error) bool {
	var target *DirtyMigrationError
	return errors.As(err, &target)
}

// ChecksumMismatchError reports that an already-applied migration file changed.
type ChecksumMismatchError struct {
	Version int64
	// RevisionKey is the exact revision identity the mismatch is about. Version
	// does not identify a row on its own: an Atlas repeatable migration carries
	// an opaque token instead of a decimal spelling.
	RevisionKey string
	Stored      string
	Computed    string
	// Description is the migration's own description, used to name the file a
	// converted repeatable came from.
	Description string
	// ConvertedRepeatable marks the one case where the mismatch is the normal
	// use of a feature rather than a sign of tampering. See
	// [ConvertedFlywayRepeatableVersion].
	ConvertedRepeatable bool
	// Statements record the checksums the directory has now in every row it does
	// not match, this one and the others, for a caller whose files describe what
	// ran. They are complete SQL statements without a terminating semicolon. They
	// are set for a revision table in the Atlas format, whose engine updates it
	// with SQL, and nothing here runs them.
	Statements []string
	// versionLabel names Version as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
}

func (e *ChecksumMismatchError) Error() string {
	base := fmt.Sprintf("migration %d checksum mismatch: stored %s, current %s", versionText{number: e.Version, label: e.versionLabel}, e.Stored, e.Computed)
	if !e.ConvertedRepeatable {
		return base + e.wayOut()
	}
	// The default sentence reads as tampering, and here it is not: a repeatable
	// exists to be re-run when it changes, and editing one is the ordinary
	// Flyway lifecycle. What changed is not the file's honesty but its
	// semantics, at import (stokaro/ptah#1702).
	return base + fmt.Sprintf(
		": %q was a Flyway repeatable, and importing it made it a one-time migration, "+
			"so editing it is refused the way editing any applied migration is. "+
			"Add a new versioned migration with the change, or re-import the source directory",
		e.Description)
}

// wayOut says how to go on where Statements are known.
func (e *ChecksumMismatchError) wayOut() string {
	if len(e.Statements) == 0 {
		return ""
	}
	return "; the file is not the one that was applied. Restore that file, or, if the present one describes what ran, " +
		"record its checksum and run the command again:\n" + strings.Join(e.Statements, ";\n") + ";"
}

// RepairNothingAppliedError reports that a repair was asked to record a
// migration whose dirty revision shows no statement of it reached the database.
//
// A rolled back transaction and a run that never got its lock both leave this
// row. Recording it applied would make the database report a version it does not
// have, with nothing left that would ever apply it. Rerunning is what the state
// wants, and [RepairMigrationOptions.Force] is how an operator who applied the
// migration by hand says so instead.
//
// A row whose statement was interrupted reads applied=0 too and is not this
// error: [MigrationRevision.StatementOutcomeUnknown] reports it, and rerunning
// could repeat committed SQL. The operator must inspect the database and use
// --force after reconciling it.
type RepairNothingAppliedError struct {
	// Version is the migration the repair named.
	Version int64
	// versionLabel names Version as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
}

func (e *RepairNothingAppliedError) Error() string {
	return fmt.Sprintf(
		"migration %d recorded no applied statement, so there is nothing to finish: "+
			"run 'ptah migrations up --allow-dirty' to apply it, or repair with --force to "+
			"record it applied because you ran it yourself",
		versionText{number: e.Version, label: e.versionLabel})
}

// MissingMigrationError reports that the database recorded a migration as
// applied and the migration directory holds no file for it.
//
// It is not a checksum mismatch: there is nothing to hash, so nothing can say
// what ran, replay it, or roll it back. A revision below a checkpoint or a
// baseline is not reported here, because those boundaries are what make an
// absent file the intended shape.
//
// The two shapes that reach it read the same to the database and want different
// answers from the operator: a file deleted from the directory, where restoring
// it is the way back, and a deployment of an older release against a database a
// newer one migrated, where the release with the file is. The message names
// neither, because the rows cannot tell them apart.
type MissingMigrationError struct {
	// Version is the recorded version, and RevisionKey the exact revision
	// identity, which is a decimal spelling for a native directory and an
	// opaque token for an Atlas repeatable migration.
	Version     int64
	RevisionKey string
	Description string
	// Stored is the checksum the revision row recorded, and is empty on a row
	// written before Ptah recorded one.
	Stored string
}

func (e *MissingMigrationError) Error() string {
	return fmt.Sprintf(
		"migration %s is recorded as applied and this directory has no file for it: %q; "+
			"nothing here can say what it did or roll it back, so run against a directory "+
			"that has the file",
		e.RevisionKey, e.Description)
}

// newMissingMigrationError describes one applied revision the directory cannot
// account for.
func newMissingMigrationError(revision MigrationRevision) *MissingMigrationError {
	return &MissingMigrationError{
		Version:     revision.Version,
		RevisionKey: revision.RevisionVersion(),
		Description: revision.Description,
		Stored:      normalizeAtlasRevisionHash(revision.Checksum),
	}
}

// ConvertedFlywayRepeatableVersion is the reserved slot every Flyway repeatable
// lands on when a directory is imported: the top of int64, because the source
// tool applies repeatables after every versioned file.
//
// It is restated here rather than imported because the importer sits above this
// package. TestConvertedFlywayRepeatableVersionMatchesTheImporter holds the two
// together, so the pair cannot drift.
const ConvertedFlywayRepeatableVersion int64 = math.MaxInt64

// RepairMigrationOptions configures migration metadata repair.
type RepairMigrationOptions struct {
	// Version is the revision to repair. It is required:
	// [Migrator.RepairMigration] refuses zero and negative values.
	Version int64
	// Force permits metadata-only repair of an incomplete up migration after
	// the operator has run or reconciled its missing SQL. It also permits repair
	// when no revision row exists or the row is not dirty. It does not relax
	// the PostgreSQL unusable-index refusal;
	// [Migrator.RepairMigration] says why. With ResumeFrom it also lets a
	// resume start over a statement whose outcome is unknown
	// ([MigrationRevision.StatementOutcomeUnknown]), which the operator settles
	// by inspecting the database.
	Force bool
	// ResumeFrom, when positive, is the 1-based statement index the repair
	// resumes execution from, in the direction the dirty row recorded: up
	// statements before recording the migration applied, down statements
	// before removing its revision. Zero repairs the metadata without
	// resuming the body.
	ResumeFrom int
}

// BaselineOptions configures migration metadata baselining.
type BaselineOptions struct {
	// Version is the baseline version and must be greater than zero.
	Version int64
	// Force permits a baseline over a revision table that already holds rows,
	// which Baseline otherwise refuses. Even forced, a recorded revision above
	// the baseline version is refused rather than rewritten.
	Force bool
}

func migrationChecksum(sqlText string) string {
	sum := sha256.Sum256([]byte(sqlText))
	return hex.EncodeToString(sum[:])
}

// migrationRevisionHash returns the canonical identity stored with a revision
// row: the atlas.sum h1 hash (without its prefix) when the migration directory
// ships one, and the hex SHA-256 of the up SQL otherwise. Every write path and
// the verification path must use this same function so applied migrations keep
// verifying.
//
// The up SQL of a migration converted from another tool's layout is hashed as its
// source file writes it; see [WithAtlasRevisionSources].
func migrationRevisionHash(migration *Migration) string {
	switch {
	case migration.Checksum != "":
		return normalizeAtlasRevisionHash(migration.Checksum)
	case migration.sourceUpSQL != nil:
		return migrationChecksum(*migration.sourceUpSQL)
	default:
		return migrationChecksum(migration.body(MigrationDirectionUp).Text)
	}
}

// revisionChecksumMatches reports whether a stored revision checksum matches
// the migration. The hex SHA-256 of the SQL that runs is accepted beside the
// recorded identity, with and without the header an import adds to it: a
// directory applied in place and then converted with `migrate import` holds that
// value in its rows. The Atlas value is a cumulative chain identity rather than a
// per-file digest, but every candidate depends on the current migration bytes and
// rejects an edit of a statement.
func revisionChecksumMatches(stored string, migration *Migration) bool {
	if stored == migrationRevisionHash(migration) {
		return true
	}
	// A history the Atlas community binary wrote stores the source directory's
	// atlas.sum h1. Converting a foreign layout drops that file, so the hash
	// arrives out of band and is accepted here rather than becoming the
	// migration's own checksum (stokaro/ptah#1209).
	if migration.sourceRevisionHash != "" &&
		stored == normalizeAtlasRevisionHash(migration.sourceRevisionHash) {
		return true
	}
	up := migration.body(MigrationDirectionUp).Text
	if stored == migrationChecksum(up) {
		return true
	}
	source, converted := atlastxmode.CutNone(up)
	return converted && stored == migrationChecksum(source)
}

func normalizeAtlasRevisionHash(hash string) string {
	return strings.TrimPrefix(hash, "h1:")
}

func migrationStatementCount(sqlText string) int {
	return len(sqlutil.SplitStatements(sqlText))
}

func migrationStatementCountForDialect(sqlText, dialect string) int {
	return len(splitSQLStatementsForDialect(sqlText, dialect))
}

// migrationStatementCount is the number of units, or statements, body runs
// as on the migrator's connection. Without a connection a SQL body counts its
// statements as written, and a body of a native format, which only its
// provider can split, counts none.
func (m *Migrator) migrationStatementCount(body migrationsplit.Body) int {
	if m.conn == nil {
		if body.Format != "" {
			return 0
		}
		return migrationStatementCount(body.Text)
	}
	return m.grammar().count(body)
}

// migrationProgress is what a failed execution reports about how far it got.
//
// FailedIndex is deliberately separate from Applied: Applied is zeroed whenever
// the transaction rolled the body back, and the statement that failed is still
// the one it was. Indexing the migration source by Applied would name the
// file's first statement for every tx-mode-all failure.
type migrationProgress struct {
	Applied     int
	Total       int
	Statement   string
	FailedIndex int
}

func migrationExecutionProgress(
	err error,
	dialect string,
	txMode MigrationTxMode,
) migrationProgress {
	// A failure that knows which of the body's statements stayed committed is
	// read first: what stopped the body, a failed statement or a progress mark
	// that could not be written, says only where the body stopped, and a mark
	// before the statement that closes one of its transactions would claim the
	// transaction the rollback took back.
	if owned, ok := errors.AsType[*committedProgressFailure](err); ok {
		progress := migrationExecutionProgress(owned.err, dialect, txMode)
		progress.Applied = owned.applied
		return progress
	}
	if progressErr, ok := errors.AsType[*statementProgressError](err); ok {
		event := progressErr.event
		return migrationProgress{
			Applied: progressErr.applied, Total: event.Total,
			Statement: event.Statement, FailedIndex: event.Index,
		}
	}

	if observationErr, ok := errors.AsType[*StatementObservationError](err); ok {
		event := observationErr.Event
		// The observed statement executed and only the observation that follows
		// it failed. The index is that statement's, so the row says where the body
		// stopped.
		applied := rolledBackApplied(dialect, txMode, event.Index)
		return migrationProgress{
			Applied: applied, Total: event.Total,
			Statement: event.Statement, FailedIndex: event.Index,
		}
	}

	var execErr *MigrationExecutionError
	if !errors.As(err, &execErr) {
		return migrationProgress{}
	}

	applied := max(execErr.StatementIndex-1, 0)
	// The recorded counter is not decoration: a retry resumes at applied+1, so
	// overstating it skips a statement that never ran. Whether the earlier
	// statements survived the failure is a property of the transaction mode, the
	// dialect and — on the MySQL family — the statements themselves, which is
	// what rolledBackApplied answers. A shorter, unnormalized list on this
	// branch omits SQLite and SQL Server and records applied=1 for a file whose
	// transaction rolled the whole body back (#966).
	applied = rolledBackApplied(dialect, txMode, applied)
	return migrationProgress{
		Applied: applied, Total: execErr.Total,
		Statement: execErr.Statement, FailedIndex: execErr.StatementIndex,
	}
}

// rolledBackApplied corrects how many statements a failed migration body left
// committed, given that executed of them ran before it stopped.
//
// A body that did not run inside a transaction keeps its own count. A body that
// did reports zero from this error-only fallback because SQL text cannot prove
// what a stateful database session committed. MySQL and MariaDB replace this
// fallback with the revision-row witness installed by
// [Migrator.withTransactionalProgressRecorder].
func rolledBackApplied(dialect string, txMode MigrationTxMode, executed int) int {
	if !migrationProgressRolledBack(dialect, txMode) {
		return executed
	}
	return 0
}

// migrationProgressRolledBack reports whether the migration body ran inside a
// transaction that the failure rolled back. It says nothing about which
// statements survived that rollback — on the MySQL family, where the server
// commits DDL on its own, some of them do. See [rolledBackApplied].
func migrationProgressRolledBack(dialect string, txMode MigrationTxMode) bool {
	if txMode == MigrationTxModeAll {
		return true
	}
	if txMode != MigrationTxModeFile {
		return false
	}
	// A file's transaction holds the body wherever DDL takes part in one,
	// whether or not the server commits before each schema statement.
	switch ddltx.ClassOf(dialect) {
	case ddltx.Transactional, ddltx.ImplicitCommit:
		return true
	default:
		return false
	}
}

func (m *Migrator) getDirtyRevisionSQL() string {
	topRow := m.revisionTable().FirstRow == "top"
	if m.revisionTableFormat.isAtlas() {
		if topRow {
			return fmt.Sprintf(`SELECT TOP (1) %s
FROM %s
				WHERE %s AND %s
				ORDER BY %s, version`, m.atlasRevisionProjection(), m.qualifiedMigrationsTable(), atlasDirtyRevisionPredicateFor(m.connectionDialect()), m.atlasRevisionRowPredicate(), m.atlasVersionNumberExpression())
		}
		return fmt.Sprintf(`SELECT %s
FROM %s
WHERE %s AND %s
ORDER BY %s
%s`,
			m.atlasRevisionProjection(),
			m.qualifiedMigrationsTable(),
			atlasDirtyRevisionPredicateFor(m.connectionDialect()),
			m.atlasRevisionRowPredicate(),
			m.atlasVersionNumberExpression()+", version",
			revisionFirstRowClause(m.connectionDialect()),
		)
	}
	if topRow {
		return fmt.Sprintf(`SELECT TOP (1) version, description, state, applied, total, COALESCE(error, ''), COALESCE(error_stmt, ''), execution_time_ms, checksum, applied_at
FROM %s
WHERE state <> ? OR applied <> total OR %s
ORDER BY version`, m.qualifiedMigrationsTable(), revisionProgressInvalidPredicate)
	}
	return fmt.Sprintf(`SELECT version, description, state, applied, total, %s, %s, execution_time_ms, checksum, applied_at
FROM %s
WHERE state <> ? OR applied <> total OR %s
ORDER BY version
%s`,
		revisionTextColumn(m.connectionDialect(), "error"),
		revisionTextColumn(m.connectionDialect(), "error_stmt"),
		m.qualifiedMigrationsTable(),
		revisionProgressInvalidPredicate,
		revisionFirstRowClause(m.connectionDialect()),
	)
}

// revisionFirstRowClause limits a revision read to its first row, as the
// engine's revision table states it. An engine that selects TOP (1) takes
// neither clause and reads its first row in a branch of its own.
func revisionFirstRowClause(dialect string) string {
	if revisionTableFor(dialect).FirstRow == "fetch" {
		return "FETCH FIRST 1 ROWS ONLY"
	}
	return "LIMIT 1"
}

// emptyStringIsNull reports whether the target stores a zero-length string as
// NULL, and keeps revision text in a type that refuses the usual fold.
//
// Both halves change how a revision row is read. A column Ptah wrote as an
// empty string comes back NULL, which cannot be scanned into a string, and
// comparing a column with an empty string is never true. Measured on Oracle
// Free 23.26.3.0.0 (stokaro/ptah#3298):
//
//	COALESCE(error, '')  ORA-00932: expression ('') is of data type CHAR,
//	                     which is incompatible with expected data type CLOB
func emptyStringIsNull(dialect string) bool {
	return revisionTableFor(dialect).EmptyStringIsNull
}

// revisionTextColumn projects a nullable text column of the revision table.
// Where the fold is possible it happens in SQL; on Oracle the column is read as
// it is, and revisionText turns its NULL into an empty string.
func revisionTextColumn(dialect, column string) string {
	if emptyStringIsNull(dialect) {
		return column
	}
	return "COALESCE(" + column + ", '')"
}

// revisionText holds the text columns of a revision row as they are scanned,
// so a NULL that stands for an empty string reads as one. See
// emptyStringIsNull.
type revisionText struct {
	description     sql.NullString
	failure         sql.NullString
	failedStatement sql.NullString
	checksum        sql.NullString
	operatorVersion sql.NullString
}

func (t revisionText) assignTo(revision *MigrationRevision) {
	revision.Description = t.description.String
	revision.Error = t.failure.String
	revision.ErrorStatement = t.failedStatement.String
	revision.Checksum = t.checksum.String
	revision.OperatorVersion = t.operatorVersion.String
}

func (m *Migrator) getRevisionSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(`SELECT %s
FROM %s
			WHERE version = ?`, m.atlasRevisionProjection(), m.qualifiedMigrationsTable())
	}
	return fmt.Sprintf(`SELECT %s
FROM %s
WHERE version = ?`, m.ptahRevisionProjection(), m.qualifiedMigrationsTable())
}

func (m *Migrator) getAppliedRevisionsSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(
			`SELECT %s
FROM %s
WHERE %s AND %s
ORDER BY %s, version`,
			m.atlasRevisionProjection(),
			m.qualifiedMigrationsTable(),
			atlasAppliedRevisionPredicateFor(m.connectionDialect()),
			m.atlasRevisionRowPredicate(),
			m.atlasVersionNumberExpression(),
		)
	}
	where := "WHERE state = 'applied'\n"
	if m.legacyRevisionTable {
		where = ""
	}
	return fmt.Sprintf(`SELECT %s
FROM %s
%sORDER BY version`, m.ptahRevisionProjection(), m.qualifiedMigrationsTable(), where)
}

func (m *Migrator) getRevisionsSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(
			`SELECT %s
FROM %s
WHERE %s
ORDER BY %s, version`,
			m.atlasRevisionProjection(),
			m.qualifiedMigrationsTable(),
			m.atlasRevisionRowPredicate(),
			m.atlasVersionNumberExpression(),
		)
	}
	return fmt.Sprintf(`SELECT %s
FROM %s
ORDER BY version`, m.ptahRevisionProjection(), m.qualifiedMigrationsTable())
}

func (m *Migrator) atlasRevisionProjection() string {
	dialect := m.connectionDialect()
	return "version, description, type, applied, total, " + revisionTextColumn(dialect, "error") + ", " +
		revisionTextColumn(dialect, "error_stmt") + ", execution_time, hash, executed_at, partial_hashes, " +
		revisionTextColumn(dialect, "operator_version")
}

func (m *Migrator) ptahRevisionProjection() string {
	if m.legacyRevisionTable {
		return "version, description, 'applied', 1, 1, '', '', 0, '', applied_at"
	}
	dialect := m.connectionDialect()
	return "version, description, state, applied, total, " + revisionTextColumn(dialect, "error") + ", " +
		revisionTextColumn(dialect, "error_stmt") + ", execution_time_ms, checksum, applied_at"
}

func (m *Migrator) getRevisionsForUpdateSQL() string {
	switch m.revisionTable().RowLock {
	case "for-update":
		return m.getRevisionsSQL() + " FOR UPDATE"
	case "table-hint":
		if m.revisionTableFormat.isAtlas() {
			return fmt.Sprintf(
				`SELECT %s
FROM %s WITH (UPDLOCK, HOLDLOCK)
WHERE %s
ORDER BY %s, version`,
				m.atlasRevisionProjection(),
				m.qualifiedMigrationsTable(),
				m.atlasRevisionRowPredicate(),
				m.atlasVersionNumberExpression(),
			)
		}
		return fmt.Sprintf(
			`SELECT version, description, state, applied, total, COALESCE(error, ''), COALESCE(error_stmt, ''), execution_time_ms, checksum, applied_at
FROM %s WITH (UPDLOCK, HOLDLOCK)
ORDER BY version`,
			m.qualifiedMigrationsTable(),
		)
	default:
		// An engine with no row lock reads under the transaction's own
		// isolation. On YDB that is serializable, and of two conflicting
		// transactions the one that commits second is aborted with
		// `Transaction locks invalidated`, which the caller retries.
		return m.getRevisionsSQL()
	}
}

func (m *Migrator) beginMigrationSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(`INSERT INTO %s (%s)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, m.qualifiedMigrationsTable(), strings.Join(atlasRevisionColumns, ", "))
	}
	return fmt.Sprintf(`INSERT INTO %s (version, description, applied_at, state, applied, total, error, error_stmt, execution_time_ms, checksum)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, m.qualifiedMigrationsTable())
}

// restartMigrationSQL rewrites an existing revision row so a retry of the same
// version reuses it instead of inserting a second one.
//
// beginMigrationSQL is a bare INSERT, and running it unconditionally on the up
// path means that once a failed body has recorded a dirty row, every retry —
// including the one the operator asked for with --allow-dirty after fixing the
// migration — dies on `UNIQUE constraint failed` on the version column instead
// of running, with `migrations repair` the only way out (#966). This is the
// up-direction counterpart of beginRollbackSQL, which rewrites the row in place
// for the down direction.
func (m *Migrator) restartMigrationSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return revisionUpdateSQL(
			m.connectionDialect(),
			m.qualifiedMigrationsTable(),
			"description = ?, type = ?, applied = ?, total = ?, executed_at = ?, execution_time = ?, error = '', error_stmt = '', hash = ?, partial_hashes = ?, operator_version = ?",
		)
	}
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"description = ?, applied_at = ?, state = ?, applied = ?, total = ?, error = NULL, error_stmt = NULL, execution_time_ms = ?, checksum = ?",
	)
}

func (m *Migrator) completeMigrationSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return revisionUpdateSQL(
			m.connectionDialect(),
			m.qualifiedMigrationsTable(),
			"applied = ?, total = ?, execution_time = ?, error = '', error_stmt = '', partial_hashes = ?, operator_version = ?",
		)
	}
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"state = ?, applied = ?, total = ?, error = NULL, error_stmt = NULL, execution_time_ms = ?, applied_at = ?, checksum = ?",
	)
}

func (m *Migrator) checkpointMigrationSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return revisionUpdateSQL(
			m.connectionDialect(),
			m.qualifiedMigrationsTable(),
			"applied = ?, total = ?, execution_time = ?, error = '', error_stmt = '', partial_hashes = ?, operator_version = ?",
		)
	}
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"state = ?, applied = ?, total = ?, error = NULL, error_stmt = NULL, execution_time_ms = ?, checksum = ?",
	)
}

func (m *Migrator) beginRollbackSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return revisionUpdateSQL(
			m.connectionDialect(),
			m.qualifiedMigrationsTable(),
			"applied = ?, total = ?, executed_at = ?, execution_time = ?, error = '', error_stmt = '', partial_hashes = ?, operator_version = ?",
		)
	}
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"state = ?, applied = ?, total = ?, error = NULL, error_stmt = NULL, execution_time_ms = ?, checksum = ?",
	)
}

func (m *Migrator) failMigrationSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return revisionUpdateSQL(
			m.connectionDialect(),
			m.qualifiedMigrationsTable(),
			"applied = ?, total = ?, execution_time = ?, error = ?, error_stmt = ?, partial_hashes = ?, operator_version = ?",
		)
	}
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"state = ?, applied = ?, total = ?, error = ?, error_stmt = ?, execution_time_ms = ?, checksum = ?",
	)
}

func revisionUpdateSQL(dialect, table, assignments string) string {
	return strings.NewReplacer("{table}", table, "{assignments}", assignments).
		Replace(revisionTableFor(dialect).Update)
}

func (m *Migrator) forceAppliedMigrationSQL() string {
	verb := "INSERT"
	if m.forceAppliedUpserts() {
		verb = "UPSERT"
	}
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(`%s INTO %s (%s)
VALUES (?, ?, ?, ?, ?, ?, ?, '', '', ?, ?, ?)
%s`, verb, m.qualifiedMigrationsTable(), strings.Join(atlasRevisionColumns, ", "), m.forceAppliedConflictClause())
	}
	return fmt.Sprintf(`%s INTO %s (version, description, applied_at, state, applied, total, error, error_stmt, execution_time_ms, checksum)
VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)
%s`, verb, m.qualifiedMigrationsTable(), m.forceAppliedConflictClause())
}

// forceAppliedUpserts reports whether the target writes a forced revision
// with UPSERT, which replaces the row a version already has, where the engine
// has that statement in place of a conflict clause.
func (m *Migrator) forceAppliedUpserts() bool {
	return m.revisionTable().Upserts
}

// forceAppliedReplacesRow reports whether the forced-revision insert itself
// replaces an existing row, so neither a read nor a DELETE has to come before
// it.
func (m *Migrator) forceAppliedReplacesRow() bool {
	return m.forceAppliedUpserts() || m.forceAppliedConflictClause() != ""
}

func (m *Migrator) insertAtlasRevisionSQL() string {
	return fmt.Sprintf(`INSERT INTO %s (%s)
VALUES (?, ?, ?, ?, ?, ?, ?, '', '', ?, ?, ?)`, m.qualifiedMigrationsTable(), strings.Join(atlasRevisionColumns, ", "))
}

func (m *Migrator) forceAppliedPtahUpdateSQL() string {
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"description = ?, applied_at = ?, state = ?, applied = ?, total = ?, error = NULL, error_stmt = NULL, execution_time_ms = ?, checksum = ?",
	)
}

func (m *Migrator) forceAppliedAtlasUpdateSQL() string {
	return revisionUpdateSQL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		"description = ?, type = ?, applied = ?, total = ?, executed_at = ?, execution_time = ?, error = '', error_stmt = '', hash = ?, partial_hashes = ?, operator_version = ?",
	)
}

// deleteRevisionsAboveSQL renders the delete a `set` runs over the NATIVE
// revision table, whose version column is an integer.
//
// So it compares that column and nothing else. The Atlas expression guards a
// text column that carries metadata and repeatable tokens, and asking it here
// renders `version LIKE '.%'` against a BIGINT: PostgreSQL answers `operator
// does not exist: bigint ~~ unknown` and the set fails outright, while SQLite
// accepts the comparison, which is why no offline test on SQLite could see it
// (stokaro/ptah#3461). A native table has no dot row and no repeatable token
// for the guard to protect.
func (m *Migrator) deleteRevisionsAboveSQL() string {
	return fmt.Sprintf(
		`DELETE FROM %s WHERE version > ?`,
		m.qualifiedMigrationsTable(),
	)
}

// deleteAtlasSetRevisionsAbove renders the delete a `set` runs over the Atlas
// revision table together with the arguments it binds.
//
// The statement and its argument list are returned by one function because
// their lengths have to agree, and the boundary decides both. A set that leaves
// a migration as the new head keeps that row with `version <> ?`; a set to
// version 0 leaves no head, so the clause is absent rather than bound to the
// empty string. Binding the empty string reads as correct and deletes nothing
// on Oracle, which stores the empty string as NULL: measured on Oracle Free 23,
// a comparison of any value to the empty string literal is not true, and a
// filter on it keeps 0 of 2 rows. The offline guard in
// set_revision_zero_internal_test.go carries the measurement.
func (m *Migrator) deleteAtlasSetRevisionsAbove(
	retired, exactRemoved []string,
	version int64,
	target *Migration,
) (string, []any) {
	versionExpression := m.atlasVersionNumberExpression()
	if len(retired) > 0 {
		literals := make([]string, len(retired))
		for index, revision := range retired {
			literals[index] = atlasRevisionStringLiteral(m.connectionDialect(), revision)
		}
		versionExpression = fmt.Sprintf(
			"CASE WHEN version IN (%s) THEN NULL ELSE %s END",
			strings.Join(literals, ", "),
			versionExpression,
		)
	}
	predicate := versionExpression + " > ?"
	args := []any{version}
	if target != nil {
		predicate += " AND version <> ?"
		args = append(args, target.RevisionVersion())
	}
	// In text order a version above the boundary as a number may sort below
	// it as text, as 10 does below 2, so exactRemoved names every row the set
	// removes and the numeric comparison is left out.
	if m.setsInTextOrder() && version > 0 {
		predicate, args = "1 = 0", nil
	}
	if len(exactRemoved) > 0 {
		literals := make([]string, len(exactRemoved))
		for index, revision := range exactRemoved {
			literals[index] = atlasRevisionStringLiteral(m.connectionDialect(), revision)
		}
		predicate = fmt.Sprintf("(%s) OR version IN (%s)", predicate, strings.Join(literals, ", "))
	}
	return fmt.Sprintf(
		`DELETE FROM %s WHERE %s`,
		m.qualifiedMigrationsTable(),
		predicate,
	), args
}

// setAtlasRevisionAppliedSQL marks one Atlas row applied by its type, which
// [atlasRevisionState] reads, and keeps the progress and the error the attempt
// before it recorded, as Atlas keeps them. The hash becomes that of the file
// as it is now: an operator who corrected the file that failed declares the
// corrected one applied, and the next run compares the two.
func (m *Migrator) setAtlasRevisionAppliedSQL() string {
	return fmt.Sprintf(`UPDATE %s SET type = ?, hash = ?, operator_version = ? WHERE version = ?`, m.qualifiedMigrationsTable())
}

// atlasMetadataRowPredicate excludes Atlas metadata revision rows from a query.
// Atlas writes dot-prefixed pseudo-versions (for example
// `.atlas_cloud_identifier`, inserted by `migrate down` even in local mode)
// into the revision table. Those rows are bookkeeping, not migrations: version
// math, status, and pending calculations skip them, and no write path deletes
// or rewrites them (#957).
const atlasMetadataRowPredicate = "version NOT LIKE '.%'"

const atlasCloudIdentifierVersion = ".atlas_cloud_identifier"

// atlasRevisionRowPredicate treats persisted dot-prefixed identities as
// migrations while an exact-identity adapter is active, except for Atlas's
// measured cloud-identifier bookkeeping row. The provider map can no longer
// name a migration after its source file rotates out of the directory, but its
// revision row remains complete history. Flyway accepts arbitrary opaque
// tokens, and the pinned CE binary records V.foo as `.foo`; a blanket prefix
// test would make that applied row disappear and re-run its body forever.
func (m *Migrator) atlasRevisionRowPredicate() string {
	if !m.hasAtlasRevisionVersionMap() {
		return atlasMetadataRowPredicate
	}
	return atlasExactIdentityRowPredicateFor(m.connectionDialect())
}

func atlasExactIdentityRowPredicateFor(dialect string) string {
	return "version <> " + atlasRevisionStringLiteral(dialect, atlasCloudIdentifierVersion)
}

const (
	revisionProgressInvalidPredicate = "(applied < 0 OR total < 0 OR applied > total)"
	atlasDownRevisionPredicate       = "COALESCE(operator_version, '') = '" + ptahDownOperatorVersion + "'"
)

// atlasManuallySetPredicate selects the Atlas rows whose type has the bit of
// [AtlasRevisionTypeManuallySet]. It lists the values, because the engines
// spell a bitwise test differently.
var atlasManuallySetPredicate = fmt.Sprintf("type IN (%d, %d, %d, %d)",
	AtlasRevisionTypeManuallySet,
	AtlasRevisionTypeManuallySet|AtlasRevisionTypeBaseline,
	AtlasRevisionTypeManuallySet|AtlasRevisionTypeApplied,
	AtlasRevisionTypeManuallySet|AtlasRevisionTypeBaseline|AtlasRevisionTypeApplied,
)

// atlasDirtyRevisionPredicateFor selects the Atlas rows a run must not pass:
// progress that does not add up, an unfinished body or a recorded error that
// nobody declared applied, or a rollback Ptah began. It is [atlasRevisionState]
// as the server evaluates it.
func atlasDirtyRevisionPredicateFor(dialect string) string {
	recorded, _ := atlasRevisionErrorTests(dialect)
	return "(" + revisionProgressInvalidPredicate + " OR (NOT (" + atlasManuallySetPredicate + ") AND (applied <> total OR " +
		recorded + ")) OR " + atlasDownRevisionPredicate + ")"
}

// atlasAppliedRevisionPredicateFor selects the Atlas rows that record a
// finished migration, the complement of atlasDirtyRevisionPredicateFor.
func atlasAppliedRevisionPredicateFor(dialect string) string {
	_, absent := atlasRevisionErrorTests(dialect)
	return "NOT " + revisionProgressInvalidPredicate + " AND (" + atlasManuallySetPredicate + " OR (applied = total AND " +
		absent + ")) AND NOT (" + atlasDownRevisionPredicate + ")"
}

// atlasRevisionErrorTests answers whether an Atlas row's error column carries
// text, as the condition that it does and the condition that it does not.
//
// Both come from one function because the dirty and the applied predicates are
// complements, and two spellings chosen apart would let a row be both or
// neither. Where emptyStringIsNull holds, the column is compared by its length,
// because an empty string is NULL there and the CLOB refuses the COALESCE
// fold. The NULL length of a NULL column folds to zero.
func atlasRevisionErrorTests(dialect string) (recorded, absent string) {
	if emptyStringIsNull(dialect) {
		return "COALESCE(LENGTH(error), 0) > 0", "COALESCE(LENGTH(error), 0) = 0"
	}
	return "COALESCE(error, '') <> ''", "COALESCE(error, '') = ''"
}

// atlasMetadataVersionNullGuard maps Atlas metadata and repeatable version
// tokens to NULL so the remaining numeric tokens can be cast safely. See
// [Migrator.atlasVersionNumberExpression] for why this, and not the predicate
// above, is what protects the statements that select over every revision row.
const atlasMetadataVersionNullGuard = `CASE WHEN version LIKE '.%' OR version = 'R' OR version LIKE '%R' THEN NULL ELSE version END`

// atlasVersionNumberIsNull is the Go reading of that guard: it reports whether
// the numeric form of a revision version is NULL, which is what makes the row
// uncomparable to a numeric boundary.
//
// It is declared here, against the literal it reads, because two places decide
// what a `set` removes. The delete compares numbers in SQL and a repeatable
// identity has none, while the summary compares the version parsed out of that
// identity and `3R` parses to 3. Left to themselves they disagree: the summary
// reports the row removed and the row is still there (stokaro/ptah#3455).
func atlasVersionNumberIsNull(revisionVersion string) bool {
	return strings.HasPrefix(revisionVersion, ".") ||
		revisionVersion == "R" ||
		strings.HasSuffix(revisionVersion, "R")
}

// atlasVersionNumberExpression renders the numeric form of the version column.
//
// The CASE arm turns dot-prefixed metadata rows into NULL before the cast, and
// it protects statements without their own [atlasMetadataRowPredicate] filter:
// getVersionSQL (MAX over every row) and deleteAtlasSetRevisionsAbove. Without it,
// a strict dialect fails those statements outright — PostgreSQL reports
// `invalid input syntax for type bigint: ".atlas_cloud_identifier"` — so
// GetCurrentVersion and SetAtlasRevision would error on any database Atlas
// has run `migrate down` against. SQLite's lenient CAST silently yields 0
// instead, which is why no SQLite-only test can observe the difference and the
// guard is pinned by asserting the generated SQL (#957).
func (m *Migrator) atlasVersionNumberExpression() string {
	// connectionDialect keeps this usable on a zero-value Migrator, so the
	// generated-SQL guard tests can assert every dialect branch without a live
	// database.
	fallback := atlasVersionNumberExpressionFor(m.connectionDialect())
	// A version no file of a directory keyed by position carries, such as v1
	// after its file is removed, has no position, and a strict dialect refuses
	// the cast of it.
	if m.hasAtlasRevisionVersionMap() || m.hasAtlasPositions() {
		fallback = atlasRetiredVersionNumberExpressionFor(m.connectionDialect())
	}
	mappings := m.atlasRevisionVersionMappings()
	if len(mappings) == 0 {
		return fallback
	}
	var expression strings.Builder
	expression.WriteString("CASE version")
	for _, mapping := range mappings {
		fmt.Fprintf(&expression, " WHEN %s THEN %d", atlasRevisionStringLiteral(m.connectionDialect(), mapping.revision), mapping.runtime)
	}
	fmt.Fprintf(&expression, " ELSE %s END", fallback)
	return expression.String()
}

func atlasRetiredVersionNumberExpressionFor(dialect string) string {
	// An exact-identity adapter can encounter a recorded token after its source
	// file rotates out of the current directory. Its conversion-time numeric
	// ordering key is no longer reconstructable, so every unmapped row uses the
	// history-only zero runtime. The typed cast keeps the expression valid in
	// SQLite ORDER BY clauses, where a bare 0 is interpreted as a column ordinal.
	return strings.Replace(atlasVersionNumberExpressionFor(dialect), atlasMetadataVersionNullGuard, "0", 1)
}

// validateAtlasRevisionIdentityCollation refuses exact source or recorded
// tokens that the configured revision column would collapse. The zero-row
// SELECT makes the derived version column inherit the real table's type and
// collation, so this also protects existing Atlas tables created under a
// case-insensitive database default. It runs after metadata creation but before
// migration SQL.
func (m *Migrator) validateAtlasRevisionIdentityCollation(ctx context.Context) error {
	mappings := m.atlasRevisionVersionMappings()
	// Clearing a history from an empty Atlas directory still needs the
	// recorded text identities. None has a corresponding file in that case.
	if len(mappings) == 0 && !m.setsInTextOrder() {
		return nil
	}
	identities := make(map[string]struct{}, len(mappings))
	for _, mapping := range mappings {
		identities[mapping.revision] = struct{}{}
	}
	rows, err := m.conn.QueryContext(ctx, fmt.Sprintf("SELECT version FROM %s", m.qualifiedMigrationsTable()))
	if err != nil {
		return fmt.Errorf("failed to read recorded Atlas revision identities: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var identity string
		if err := rows.Scan(&identity); err != nil {
			return fmt.Errorf("failed to scan recorded Atlas revision identity: %w", err)
		}
		identities[identity] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate recorded Atlas revision identities: %w", err)
	}
	versions := slices.Sorted(maps.Keys(identities))
	m.recordRetiredAtlasIdentities(versions, mappings)
	if len(versions) < 2 {
		return nil
	}
	for leftStart := 0; leftStart < len(versions); leftStart += atlasIdentityCollationBlock {
		leftEnd := min(leftStart+atlasIdentityCollationBlock, len(versions))
		for rightStart := leftStart; rightStart < len(versions); rightStart += atlasIdentityCollationBlock {
			rightEnd := min(rightStart+atlasIdentityCollationBlock, len(versions))
			candidates := slices.Clone(versions[leftStart:leftEnd])
			if rightStart != leftStart {
				candidates = append(candidates, versions[rightStart:rightEnd]...)
			}
			distinct, err := m.atlasDistinctRevisionIdentityCount(ctx, candidates)
			if err != nil {
				return err
			}
			if distinct != len(candidates) {
				return fmt.Errorf(
					"revision table cannot distinguish every exact Atlas identity under its configured version collation: %d identities collapse to %d",
					len(candidates),
					distinct,
				)
			}
		}
	}
	return nil
}

// atlasDistinctRevisionIdentityCount keeps each compound SELECT below
// SQLite's default 500-term limit. The caller checks every pair of disjoint
// blocks, so aliases are still detected when their exact spellings fall in
// different blocks rather than only within one independently counted batch.
func (m *Migrator) atlasDistinctRevisionIdentityCount(ctx context.Context, identities []string) (int, error) {
	var query strings.Builder
	fmt.Fprintf(
		&query,
		"SELECT COUNT(DISTINCT version) FROM (SELECT version FROM %s WHERE 1 = 0",
		m.qualifiedMigrationsTable(),
	)
	// An engine that refuses AS before a derived table's alias, or takes no
	// SELECT without FROM, says so in its revision table.
	table := m.revisionTable()
	rowSource, aliasKeyword, column := table.LiteralRowSource, table.DerivedTableAs, ""
	if table.UnionByName {
		// A UNION ALL that pairs columns by name puts an unnamed literal in a
		// column of its own, and COUNT(DISTINCT version) counts none of them.
		column = " AS version"
	}
	for _, version := range identities {
		fmt.Fprintf(&query, " UNION ALL SELECT %s%s%s",
			atlasRevisionStringLiteral(m.connectionDialect(), version), column, rowSource)
	}
	query.WriteString(")" + aliasKeyword + " ptah_revision_identities")
	var distinct int
	if err := m.conn.QueryRowContext(ctx, query.String()).Scan(&distinct); err != nil {
		return 0, fmt.Errorf("failed to verify exact Atlas revision identities: %w", err)
	}
	return distinct, nil
}

func atlasRevisionStringLiteral(dialect, value string) string {
	return revisiontable.VersionLiteral(dialect, value)
}

type atlasRevisionVersionMapping struct {
	revision string
	runtime  int64
}

func (m *Migrator) atlasRevisionVersionMappings() []atlasRevisionVersionMapping {
	if m.migrationProvider == nil {
		return nil
	}
	if source, ok := m.migrationProvider.(interface {
		atlasRevisionVersionMap() map[int64]string
	}); ok {
		versions := source.atlasRevisionVersionMap()
		// A surviving baseline and a migration it squashed can share one exact
		// source token. One SQL CASE arm must represent that token, and history
		// must retain the higher pre-baseline runtime as its high-water mark.
		runtimeByRevision := make(map[string]int64, len(versions))
		for runtime, revision := range versions {
			if current, exists := runtimeByRevision[revision]; exists && current >= runtime {
				continue
			}
			runtimeByRevision[revision] = runtime
		}
		// The option is intentionally partial: a migration whose order key is
		// absent keeps the revision identity parsed from its Atlas file name.
		// Include those loaded migrations in the CASE so only rows with no
		// current or historical owner take the retired-history fallback.
		for _, migration := range m.migrationProvider.Migrations() {
			revision := migration.RevisionVersion()
			if current, exists := runtimeByRevision[revision]; exists && current >= migration.Version {
				continue
			}
			runtimeByRevision[revision] = migration.Version
		}
		mappings := make([]atlasRevisionVersionMapping, 0, len(runtimeByRevision))
		for revision, runtime := range runtimeByRevision {
			mappings = append(mappings, atlasRevisionVersionMapping{
				revision: revision,
				runtime:  runtime,
			})
		}
		mappings = m.withRecordedAtlasIdentities(mappings)
		slices.SortFunc(mappings, compareAtlasRevisionVersionMappings)
		return mappings
	}
	mappings := make([]atlasRevisionVersionMapping, 0)
	for _, migration := range m.migrationProvider.Migrations() {
		if migration.hasAtlasRevisionVersion {
			mappings = append(mappings, atlasRevisionVersionMapping{
				revision: migration.RevisionVersion(),
				runtime:  migration.Version,
			})
		}
	}
	return m.withRecordedAtlasIdentities(mappings)
}

// withRecordedAtlasIdentities adds a mapping for each recorded version no file
// carries; see [Migrator.recordedAtlasIdentityKey].
func (m *Migrator) withRecordedAtlasIdentities(mappings []atlasRevisionVersionMapping) []atlasRevisionVersionMapping {
	for _, identity := range m.recordedAtlasIdentities {
		key, _ := m.recordedAtlasIdentityKey(identity)
		mappings = append(mappings, atlasRevisionVersionMapping{revision: identity, runtime: key})
	}
	return mappings
}

// recordRetiredAtlasIdentities keeps the recorded versions that are not
// numbers and that no file carries, so a row whose file is removed reads
// without a numeric cast, which a strict dialect refuses for v1, and a set can
// still remove it. versions is every recorded version, sorted. A converted
// layout reads such rows under its own history-only key instead.
func (m *Migrator) recordRetiredAtlasIdentities(versions []string, mappings []atlasRevisionVersionMapping) {
	m.recordedAtlasIdentities = nil
	if m.hasAtlasRevisionVersionMap() {
		return
	}
	owned := make(map[string]struct{}, len(mappings))
	for _, mapping := range mappings {
		owned[mapping.revision] = struct{}{}
	}
	for _, version := range versions {
		if _, ok := owned[version]; ok || m.isAtlasMetadataRevisionVersion(version) {
			continue
		}
		// Where the directory runs under positions a recorded number is no key
		// either, so it is kept the same way.
		if _, err := parseAtlasRevisionVersion(version); err == nil && !m.hasAtlasPositions() {
			continue
		}
		m.recordedAtlasIdentities = append(m.recordedAtlasIdentities, version)
	}
}

// recordedAtlasIdentityKey returns the key the recorded version identity runs
// under when no file carries it: one above every key of the directory, in the
// text order of such versions. A removed file ran after every file that
// remains or before some of them; nothing records which, and above every key
// is where a set to a remaining file removes its row, as the pinned community binary
// removes it.
func (m *Migrator) recordedAtlasIdentityKey(identity string) (int64, bool) {
	index := slices.Index(m.recordedAtlasIdentities, identity)
	if index < 0 {
		return 0, false
	}
	var highest int64
	if m.migrationProvider != nil {
		for _, migration := range m.migrationProvider.Migrations() {
			highest = max(highest, migration.Version)
		}
	}
	return highest + int64(index) + 1, true
}

func compareAtlasRevisionVersionMappings(a, b atlasRevisionVersionMapping) int {
	if order := cmp.Compare(a.runtime, b.runtime); order != 0 {
		return order
	}
	return cmp.Compare(a.revision, b.revision)
}

// atlasVersionNumberExpressionFor casts the guarded version column to the
// numeric type the engine's revision table states. A Migrator with no
// connection (dialect "") takes the generic BIGINT, which is what the
// generated-SQL guard tests rely on.
func atlasVersionNumberExpressionFor(dialect string) string {
	return "CAST(" + atlasMetadataVersionNullGuard + " AS " + revisionTableFor(dialect).VersionCast + ")"
}

func (m *Migrator) createAtlasRevisionsTableSQL() string {
	// connectionDialect keeps this usable on a zero-value Migrator, so the
	// generated-SQL guard tests can assert every dialect branch without a live
	// database. Dereferencing m.conn.Info() directly panics there, before any
	// assertion can run.
	return atlasRevisionsTableDDL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		sqlStringLiteral(m.metadataObjectName(m.migrationsTableName())),
		m.migrationsEngine,
	)
}

// atlasRevisionsTableDDL renders the Atlas revision table for one dialect, as
// its revision table states it.
//
// partial_hashes is the column that forces a per-engine decision. Atlas stores
// a JSON document there, and Ptah writes the JSON null; an engine with a real
// JSON type gets one, and one without stores the same value as text, which
// atlasJSONValue then binds as a string (#950).
func atlasRevisionsTableDDL(dialect, qualifiedTable, objectLiteral, engine string) string {
	return expandTableStatement(
		revisionTableFor(dialect).CreateAtlas,
		qualifiedTable,
		objectLiteral,
		revisionEngineClauseFor(dialect, engine),
	)
}

// revisionsMutate reports whether the engine changes a revision row only
// through a mutation, with no transaction around revision writes, so no
// rewrite of the history is atomic.
func (m *Migrator) revisionsMutate() bool {
	return m.revisionTable().Mutations
}

func (m *Migrator) forceAppliedConflictClause() string {
	if m.revisionTableFormat.isAtlas() {
		return m.revisionTable().ConflictAtlas
	}
	return m.revisionTable().Conflict
}

// dirtyRevision reads the lowest revision row that is not cleanly applied.
//
// Only the ptah layout's predicate takes an argument; the Atlas layout compares
// applied against total and needs none. Issuing the ptah query first and then
// overwriting the result for the Atlas layout leaves a *sql.Row that nothing
// ever scans — and an unscanned Row keeps its connection, and its open read
// cursor, checked out for the life of the process. On SQLite that read lock
// blocks the next write against the same file, so a dirty-guard refusal poisons
// every later write in the same process with `database is locked (SQLITE_BUSY)`:
// exactly the recovery run this guard exists to send the operator towards
// (#966).
func (m *Migrator) dirtyRevision(ctx context.Context) (*MigrationRevision, error) {
	store, err := m.conn.HistoryStore()
	if err != nil {
		return nil, err
	}
	if store != nil {
		revisions, err := m.GetRevisions(ctx)
		if err != nil {
			return nil, err
		}
		return firstDirtyRevision(revisions), nil
	}
	var revision *MigrationRevision
	err = m.withMigrationMetadataSession(ctx, func(scoped *Migrator) error {
		query := sqlutil.Rebind(scoped.conn.Info().Dialect, scoped.getDirtyRevisionSQL())
		args := []any{RevisionStateApplied}
		if scoped.revisionTableFormat.isAtlas() {
			args = nil
		}
		scanned, err := scoped.scanRevisionRow(scoped.conn.QueryRowContext(ctx, query, args...))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		scanned.Dirty = true
		revision = &scanned
		return nil
	})
	return revision, err
}

func (m *Migrator) getMigrationRevision(ctx context.Context, migration *Migration) (*MigrationRevision, error) {
	return m.getRevisionByVersionArg(ctx, m.migrationRevisionVersionArg(migration))
}

func (m *Migrator) getRevisionByVersionArg(ctx context.Context, version any) (*MigrationRevision, error) {
	store, err := m.conn.HistoryStore()
	if err != nil {
		return nil, err
	}
	if store != nil {
		return m.providerRevisionByVersion(ctx, version)
	}

	var revision *MigrationRevision
	err = m.withMigrationMetadataSession(ctx, func(scoped *Migrator) error {
		query := sqlutil.Rebind(scoped.conn.Info().Dialect, scoped.getRevisionSQL())
		scanned, err := scoped.scanRevisionRow(
			scoped.conn.QueryRowContext(ctx, query, version),
		)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		scanned.Dirty = scanned.State != RevisionStateApplied
		revision = &scanned
		return nil
	})
	return revision, err
}

func (m *Migrator) scanRevisionRow(row rowScanner) (MigrationRevision, error) {
	if m.revisionTableFormat.isAtlas() {
		return m.scanAtlasRevisionRow(row)
	}
	var revision MigrationRevision
	var executionTimeMs int64
	var appliedAt any
	var storedState string
	var text revisionText
	if err := row.Scan(
		&revision.Version,
		&text.description,
		&storedState,
		&revision.Applied,
		&revision.Total,
		&text.failure,
		&text.failedStatement,
		&executionTimeMs,
		&text.checksum,
		&appliedAt,
	); err != nil {
		return MigrationRevision{}, err
	}
	text.assignTo(&revision)
	if err := validateRevisionProgress(revision, "read revision metadata"); err != nil {
		return MigrationRevision{}, err
	}
	revision.State, revision.Direction = decodeRevisionState(storedState)
	if err := validateNativeRevisionState(revision, storedState, "read revision metadata"); err != nil {
		return MigrationRevision{}, err
	}
	parsedAppliedAt, err := m.parseStoredTime("applied_at", appliedAt)
	if err != nil {
		return MigrationRevision{}, err
	}
	revision.AppliedAt = parsedAppliedAt
	revision.ExecutionTime = time.Duration(executionTimeMs) * time.Millisecond
	revision.Dirty = revision.State != RevisionStateApplied
	revision.fileSpelling = m.atlasVersionSpelling(revision.Version)
	return revision, nil
}

func (m *Migrator) scanAtlasRevisionRow(row rowScanner) (MigrationRevision, error) {
	var revision MigrationRevision
	var version string
	var executionTime int64
	var executedAt any
	var partialHashes any
	var text revisionText
	if err := row.Scan(
		&version,
		&text.description,
		&revision.AtlasType,
		&revision.Applied,
		&revision.Total,
		&text.failure,
		&text.failedStatement,
		&executionTime,
		&text.checksum,
		&executedAt,
		&partialHashes,
		&text.operatorVersion,
	); err != nil {
		return MigrationRevision{}, err
	}
	text.assignTo(&revision)
	revision.AtlasVersion = version
	revision.hasAtlasVersion = true
	revision.positionKeyed = m.hasAtlasPositions()
	parsedVersion, err := m.atlasRuntimeVersion(version)
	if err != nil {
		return MigrationRevision{}, err
	}
	revision.Version = parsedVersion
	if err := validateRevisionProgress(revision, "read revision metadata"); err != nil {
		return MigrationRevision{}, err
	}
	parsedExecutedAt, err := m.parseStoredTime("executed_at", executedAt)
	if err != nil {
		return MigrationRevision{}, err
	}
	revision.State = atlasRevisionState(revision)
	revision.Direction = atlasRevisionDirection(revision.OperatorVersion)
	revision.AppliedAt = parsedExecutedAt
	revision.ExecutionTime = time.Duration(executionTime)
	revision.Dirty = revision.State != RevisionStateApplied
	// Legacy ClickHouse revisions can contain {} because old Atlas-compatible
	// DDL coerced JSON null into an empty object. Clean rows never resume, so
	// their partial_hashes are irrelevant and must not make status/list fail.
	// Dirty rows with committed progress do resume and are decoded fail-closed.
	if revision.Dirty && revision.Applied > 0 {
		parsedPartialHashes, err := parseAtlasPartialHashes(partialHashes)
		if err != nil {
			return MigrationRevision{}, fmt.Errorf(
				"failed to decode Atlas revision %s partial_hashes: %w; set partial_hashes of this version in %s to the text 'null', "+
					"and a run with --allow-dirty resumes the migration if its file did not change",
				version, err, m.qualifiedMigrationsTable(),
			)
		}
		revision.partialHashes = parsedPartialHashes
	}
	return revision, nil
}

func (m *Migrator) atlasRuntimeVersion(revision string) (int64, error) {
	for _, mapping := range m.atlasRevisionVersionMappings() {
		if mapping.revision == revision {
			return mapping.runtime, nil
		}
	}
	if m.hasAtlasRevisionVersionMap() || m.hasAtlasPositions() {
		// The exact source token remains complete applied-history identity after
		// its file is removed, but its conversion-time numeric tie slot is not
		// recoverable from that token alone. Keep it at the history-only zero
		// runtime; pending ownership and source linearity use the exact key.
		return 0, nil
	}
	return parseAtlasRevisionVersion(revision)
}

func (m *Migrator) hasAtlasRevisionVersionMap() bool {
	if m.migrationProvider == nil {
		return false
	}
	source, ok := m.migrationProvider.(interface {
		hasAtlasRevisionVersionMap() bool
	})
	return ok && source.hasAtlasRevisionVersionMap()
}

// hasAtlasPositions reports that every migration of the provider runs under
// its position in execution order, so an order key names no version and a
// recorded version only its file's position. A row whose file is gone has no
// position, and reads under the history-only key 0.
func (m *Migrator) hasAtlasPositions() bool {
	if m == nil || m.migrationProvider == nil {
		return false
	}
	source, ok := m.migrationProvider.(interface {
		hasAtlasPositions() bool
	})
	return ok && source.hasAtlasPositions()
}

// atlasVersionSpelling returns the token the provider's Atlas file spells for
// version, or "" when no ordinary Atlas file carries it.
func (m *Migrator) atlasVersionSpelling(version int64) string {
	if m.migrationProvider == nil {
		return ""
	}
	source, ok := m.migrationProvider.(interface {
		atlasVersionSpelling(version int64) (string, bool)
	})
	if !ok {
		return ""
	}
	spelling, _ := source.atlasVersionSpelling(version)
	return spelling
}

func atlasRevisionDirection(operatorVersion string) MigrationDirection {
	if operatorVersion == ptahDownOperatorVersion {
		return MigrationDirectionDown
	}
	return MigrationDirectionUp
}

// atlasRevisionState reads the state of an Atlas row, which has no column for
// one.
//
// A row whose type says that somebody set it is applied whatever its progress
// and error say: `migrate set` records a declaration about the database, and
// keeps the evidence of the attempt before it. Without that, the migration an
// operator finished by hand and declared applied would be refused as dirty, or
// resumed and run again.
//
// A completed up migration remains represented by its revision row, but a
// completed down migration does not. A rollback Ptah began is dirty until the
// revision is deleted, so a failed metadata write cannot make a reverted
// migration look applied again.
func atlasRevisionState(revision MigrationRevision) string {
	down := revision.OperatorVersion == ptahDownOperatorVersion
	switch {
	case !down && revision.AtlasType&AtlasRevisionTypeManuallySet != 0:
		return RevisionStateApplied
	case revision.Error != "" || revision.Applied != revision.Total:
		return RevisionStateFailed
	case down:
		return RevisionStatePending
	default:
		return RevisionStateApplied
	}
}

// RefuseDirtyRevision returns the refusal every run of this migrator issues
// before it applies or rolls back anything: a [*DirtyMigrationError] naming
// the first revision row a failed or interrupted run left. It returns nil when
// no such row exists, and when the metadata table cannot record one: a dry run
// finds no table, or the table is a legacy one with no run state. Like every
// other read, it creates or upgrades the table first outside a dry run.
//
// A caller that decides from the applied version alone whether a run has
// anything to do asks this first. A revision a rollback left dirty is not
// applied, so the version reads as already rolled back over it.
func (m *Migrator) RefuseDirtyRevision(ctx context.Context) error {
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	return m.failIfDirty(ctx)
}

func (m *Migrator) failIfDirty(ctx context.Context) error {
	if !m.metadataAvailable || m.legacyRevisionTable {
		return nil
	}
	revision, err := m.dirtyRevision(ctx)
	if err != nil {
		return err
	}
	if revision != nil {
		return &DirtyMigrationError{Revision: *revision}
	}
	return nil
}

// failIfUnownedDirtyRevision limits AllowDirty to retrying a migration whose
// source body is still present. Exact Atlas history remains readable after its
// source file is removed, but there is no body or committed-prefix contract to
// resume once that history row is dirty.
func (m *Migrator) failIfUnownedDirtyRevision(
	revisions []MigrationRevision,
	migrations []*Migration,
) error {
	if !m.hasAtlasRevisionVersionMap() {
		return nil
	}
	owned := make(map[string]struct{}, len(migrations))
	for _, migration := range migrations {
		owned[m.migrationDirtyOwnershipKey(migration)] = struct{}{}
	}
	for _, revision := range revisions {
		if !revision.Dirty {
			continue
		}
		if _, ok := owned[m.revisionDirtyOwnershipKey(revision)]; !ok {
			return &DirtyMigrationError{Revision: revision}
		}
	}
	return nil
}

func (m *Migrator) migrationDirtyOwnershipKey(migration *Migration) string {
	if m.revisionTableFormat.isAtlas() {
		return migration.RevisionVersion()
	}
	return strconv.FormatInt(migration.Version, 10)
}

func (m *Migrator) revisionDirtyOwnershipKey(revision MigrationRevision) string {
	if m.revisionTableFormat.isAtlas() {
		return revision.RevisionVersion()
	}
	return strconv.FormatInt(revision.Version, 10)
}

func isZeroProgressUpFailure(revision MigrationRevision) bool {
	return revision.Direction == MigrationDirectionUp &&
		revision.Applied == 0 &&
		revision.Total > 0 &&
		!revision.StatementOutcomeUnknown()
}

func (m *Migrator) discardRolledBackFailure(ctx context.Context, failure error) error {
	version, confirmed := migrationTransactionRollbackVersion(failure)
	if !m.revisionTableFormat.isAtlas() || !confirmed {
		return nil
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	migration := m.migrationByVersion(version)
	if migration == nil {
		return fmt.Errorf("inspect rolled-back migration failure %d: migration is not registered", m.versionText(version))
	}
	revision, err := m.getMigrationRevision(recordCtx, migration)
	if err != nil {
		return fmt.Errorf("inspect rolled-back migration failure %d: %w", m.versionText(version), err)
	}
	if revision == nil || !revision.Dirty || !isZeroProgressUpFailure(*revision) {
		return nil
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.deleteMigrationSQL())
	if err := m.deleteMigrationRevisionOn(recordCtx, m.conn, migration, query); err != nil {
		return fmt.Errorf("discard rolled-back migration failure %d: %w", m.versionText(version), err)
	}
	return nil
}

// upRetryPlan says how an up attempt relates to an earlier attempt at the same
// version. The zero value is not usable: build it with [Migrator.planUpRetry],
// which always sets resumeFrom to at least 1.
type upRetryPlan struct {
	// reuseRevision says a dirty revision row for this version already exists,
	// so the attempt must rewrite that row instead of inserting a second one.
	reuseRevision bool
	// readNoRow says this run read the revision table and found no row for
	// the version. Only then is a row the INSERT runs into another run's; a
	// run that did not read, or read a clean row, is told what the server said
	// (see [Migrator.settleRevisionInsert]).
	readNoRow bool
	// readState is the state column of that row as this run read it, in the
	// native layout. The rewrite matches it, with readApplied and
	// readChecksum, so a row another run rewrote after the read is not
	// rewritten again (see [ErrRevisionClaimLost]).
	readState string
	// readApplied is the applied count of that row as this run read it. Both
	// layouts match it, so a retry that committed further statements after the
	// read is not run again from where this run read it.
	readApplied int
	// readTotal is the statement count that row recorded.
	readTotal int
	// readChecksum is the checksum of that row as this run read it in the
	// native layout, and empty when the row had none.
	readChecksum string
	// readError says the row carried a recorded error when this run read it.
	// The Atlas layout has no state column, and the error is what a restart
	// clears, so the Atlas rewrite matches a row that still carries one.
	readError bool
	// committedPart says the failed statement of that row may have committed
	// part of its work ([Migrator.RevisionMayHaveCommittedPart]).
	committedPart bool
	// unsaid says the row does not record what the failed statement left
	// ([MigrationRevision.LacksFailureNote]).
	unsaid bool
	// resumeFrom is the 1-based index of the first statement this attempt runs.
	// Everything below it was committed by the earlier attempt.
	resumeFrom int
	// recordsAfterBody says the revision row is written after the body, as
	// tx-mode all writes it inside the batch transaction. A row another run
	// wrote is then not [ErrRevisionClaimLost], which promises that no statement
	// of the body ran, but [errBatchClaimLost] (see
	// [Migrator.settleRevisionInsert]).
	recordsAfterBody bool
}

// planUpRetry reads the revision row for migration, if any, and decides whether
// this attempt reuses it and where in the body it restarts.
//
// The read has to happen here — before the caller opens the migration's
// transaction — because on a single-connection pool a query issued while the
// transaction holds the only connection deadlocks. See the note in
// [Migrator.applyUpMigrationTransactional].
func (m *Migrator) planUpRetry(ctx context.Context, migration *Migration) (upRetryPlan, error) {
	plan := upRetryPlan{resumeFrom: 1}
	if m.conn.Writer().IsDryRun() || !m.metadataAvailable || m.legacyRevisionTable {
		return plan, nil
	}
	revision, err := m.getMigrationRevision(ctx, migration)
	if err != nil {
		return upRetryPlan{}, err
	}
	if revision == nil {
		plan.readNoRow = true
		return plan, nil
	}
	// A row that is present and clean means an applied migration is being
	// applied again, which no up path should have selected. Leave it to the
	// INSERT so the contradiction surfaces instead of being overwritten.
	if !revision.Dirty {
		return plan, nil
	}
	if revision.Direction == MigrationDirectionDown {
		return upRetryPlan{}, fmt.Errorf(
			"migration %d is dirty from an interrupted rollback; repair the rollback before migrating up",
			m.versionText(migration.Version),
		)
	}
	if err := m.refuseAutomaticUnitRerun(ctx, migration, *revision); err != nil {
		return upRetryPlan{}, err
	}
	resumeFrom, err := resumeStatementFor(
		*revision, m.migrationStatementCount(migration.body(MigrationDirectionUp)), m.repairRunner(*revision), m.recoverySelection(),
		clisurface.From(ctx),
	)
	if err != nil {
		return upRetryPlan{}, err
	}
	if err := m.verifyCommittedPrefix(*revision, migration, MigrationDirectionUp, "resume automatically"); err != nil {
		return upRetryPlan{}, m.nameUnprovenPrefixRepair(ctx, err, *revision)
	}
	return upRetryPlan{
		reuseRevision: true,
		readState:     encodeRevisionState(revision.State, revision.Direction),
		readApplied:   revision.Applied,
		readTotal:     revision.Total,
		readChecksum:  revision.Checksum,
		readError:     revision.Error != "",
		committedPart: m.RevisionMayHaveCommittedPart(*revision),
		unsaid:        revision.LacksFailureNote(),
		resumeFrom:    resumeFrom,
	}, nil
}

// resumeStatementFor returns the 1-based statement index a retry restarts at,
// given the dirty row the previous attempt left and the statement count the
// migration file has now.
//
// It refuses rather than guesses in the two cases where the recorded counter
// cannot be trusted to index into the current file. Refusing costs a retry that
// the community Atlas binary would have run — it resumes at applied+1 by index
// with no such check — but resuming by a stale index executes the wrong
// statements, so this is one place where matching would mean reproducing a
// defect.
//
// The interrupted statement is read before the counter, not after. A run that
// died while its first statement was executing records applied=0, and reading
// the counter first turns that into "start at 1" -- a replay of the one
// statement whose outcome nothing knows. The zero says only that no checkpoint
// was written, and on a dialect where each statement commits by itself the
// statement may well have committed.
func resumeStatementFor(
	revision MigrationRevision,
	total int,
	runner repaircommand.Runner,
	selection repaircommand.Selection,
	surface clisurface.Surface,
) (int, error) {
	if err := validateRevisionProgress(revision, "resume automatically"); err != nil {
		return 0, err
	}
	if revision.RollbackLeftUnknown() {
		return 0, &rollbackLeftUnknownResumeError{
			version: revision.VersionLabel(), runner: runner, selection: selection, surface: surface,
		}
	}
	if revision.StatementOutcomeUnknown() {
		return 0, &unknownOutcomeError{
			failed: repaircommand.FailedStatement{
				Version: revision.VersionLabel(), Index: revision.Applied + 1, Total: revision.Total,
				Changed: revision.Total != total, Unknown: true, Unsaid: revision.LacksFailureNote(),
				Runner: runner, Selection: selection,
			},
			surface: surface,
		}
	}
	if revision.Applied <= 0 {
		return 1, nil
	}
	if revision.Total != total {
		return 0, fmt.Errorf(
			"migration %s cannot resume automatically: the previous attempt applied %d of %d statements but the file now has %d; inspect the database, then use %s%s",
			revision.VersionLabel(),
			revision.Applied,
			revision.Total,
			total,
			repaircommand.Reconciled(revision.VersionLabel(), runner, selection),
			surface.RepairNote(),
		)
	}
	return revision.Applied + 1, nil
}

func validateRevisionProgress(revision MigrationRevision, operation string) error {
	if revision.Applied >= 0 && revision.Total >= 0 && revision.Applied <= revision.Total {
		return nil
	}
	return fmt.Errorf(
		"migration %s cannot %s: revision metadata records invalid progress applied=%d total=%d; inspect the database before choosing a repair point",
		revision.RevisionVersion(),
		operation,
		revision.Applied,
		revision.Total,
	)
}

func validateNativeRevisionState(revision MigrationRevision, storedState, operation string) error {
	switch storedState {
	case RevisionStateApplied,
		RevisionStatePending,
		RevisionStateFailed,
		RevisionStatePending + revisionDirectionSeparator + string(MigrationDirectionDown),
		RevisionStateFailed + revisionDirectionSeparator + string(MigrationDirectionDown):
	default:
		return fmt.Errorf(
			"migration %d cannot %s: revision metadata records non-canonical state=%q; inspect the database before choosing a repair point",
			revision.versionText(),
			operation,
			storedState,
		)
	}
	if revision.State != RevisionStateApplied {
		return nil
	}
	if revision.Applied == revision.Total {
		return nil
	}
	return fmt.Errorf(
		"migration %d cannot %s: revision metadata records state=%s with applied=%d total=%d; inspect the database before choosing a repair point",
		revision.versionText(),
		operation,
		revision.State,
		revision.Applied,
		revision.Total,
	)
}

// verifyCommittedPrefix proves that every statement an earlier
// no-transaction attempt recorded as committed still has the same source text.
// A count alone is insufficient: editing statement one while keeping the same
// number of statements would otherwise make a retry skip the edited statement
// and then record the new file as fully applied.
func (m *Migrator) verifyCommittedPrefix(
	revision MigrationRevision,
	migration *Migration,
	direction MigrationDirection,
	operation string,
) error {
	if err := validateRevisionProgress(revision, operation); err != nil {
		return err
	}
	if revision.Applied <= 0 {
		return nil
	}
	hashes := m.prefixHashes(migration.body(direction), revision.Applied)
	if hashes == nil {
		return committedPrefixVerificationError(revision, operation, "the current file cannot be split into the recorded committed prefix")
	}
	expected := hashes[len(hashes)-1]
	if m.revisionTableFormat.isAtlas() {
		return verifyAtlasCommittedPrefix(revision, migration, direction, operation, expected)
	}
	stored, encoded, err := parseNativeDirtyChecksum(revision.Checksum)
	if err != nil {
		return committedPrefixVerificationError(revision, operation, "the native checksum prefix metadata is malformed: "+err.Error())
	}
	if !encoded {
		if nativeFullChecksumMatches(revision.Checksum, migration, direction) {
			return nil
		}
		return &unprovenPrefixError{revision: revision, operation: operation, reason: "the row has no checksum of its committed " +
			"statements, and the checksum of the whole file changed"}
	}
	if stored != expected {
		return committedPrefixVerificationError(revision, operation, "the already committed statement prefix changed")
	}
	return nil
}

// noPartialHashes is why a row without partial_hashes proves nothing about a
// file that changed. [recordedHashesLimit] is the length it names.
const noPartialHashes = "the row has no partial_hashes for this direction, so the migration resumes only with an unchanged file; " +
	"a row of another tool has none, and neither has one whose list was over 128 KiB on an engine that limits the length of a query"

func verifyAtlasCommittedPrefix(
	revision MigrationRevision,
	migration *Migration,
	direction MigrationDirection,
	operation,
	expected string,
) error {
	if len(revision.partialHashes) == 0 {
		if direction == MigrationDirectionUp && revision.Checksum != "" && revisionChecksumMatches(normalizeAtlasRevisionHash(revision.Checksum), migration) {
			return nil
		}
		return &unprovenPrefixError{revision: revision, operation: operation, reason: noPartialHashes}
	}
	if len(revision.partialHashes) != revision.Applied {
		return committedPrefixVerificationError(revision, operation, fmt.Sprintf(
			"Atlas partial_hashes contains %d entries for %d committed statements",
			len(revision.partialHashes),
			revision.Applied,
		))
	}
	if revision.partialHashes[revision.Applied-1] != expected {
		return committedPrefixVerificationError(revision, operation, "the already committed statement prefix changed")
	}
	return nil
}

// unprovenPrefixError refuses to go on over a changed file where the row has no
// hash of the statements it counts, so nothing shows whether they are still the
// ones that ran. A hash that differs is another matter: it proves the change.
type unprovenPrefixError struct {
	revision  MigrationRevision
	operation string
	reason    string
	// repair says what the operator, who can compare the statements, runs.
	repair string
}

func (e *unprovenPrefixError) Error() string {
	return fmt.Sprintf(
		"migration %d cannot %s: %s; the row counts %d of %d statements as committed: compare them with what ran and "+
			"inspect the database, then %s",
		e.revision.versionText(), e.operation, e.reason, e.revision.Applied, e.revision.Total, e.repair)
}

// completedFlags end a row that counts every statement of its body.
const completedFlags = "--force if the file holds what ran"

// settleUnprovenPrefix lets a repair pass a row that proves nothing about the
// statements it counts, where Force says that the operator compared them.
// Otherwise it names flags, the ones that end the row.
func settleUnprovenPrefix(err error, opts RepairMigrationOptions, flags string) error {
	unproven, ok := errors.AsType[*unprovenPrefixError](err)
	if !ok {
		return err
	}
	if opts.Force {
		return nil
	}
	unproven.repair = "rerun with " + flags
	return unproven
}

// nameUnprovenPrefixRepair adds to the refusal of an automatic retry the
// repairs that end the row.
func (m *Migrator) nameUnprovenPrefixRepair(ctx context.Context, err error, revision MigrationRevision) error {
	unproven, ok := errors.AsType[*unprovenPrefixError](err)
	if !ok {
		return err
	}
	surface := clisurface.From(ctx)
	if revision.Applied == revision.Total {
		unproven.repair = "use " + repaircommand.Reconciled(revision.VersionLabel(), m.repairRunner(revision), m.recoverySelection()) +
			" if the file holds what ran" + surface.RepairNote()
		return unproven
	}
	failed := repaircommand.FailedStatement{
		Version: revision.VersionLabel(), Index: revision.Applied + 1, Total: revision.Total,
		Unknown: true, Unsaid: true, Runner: m.repairRunner(revision), Selection: m.recoverySelection(),
	}
	unproven.repair = "go on: " + failed.Endings() + surface.RepairNote()
	return unproven
}

func nativeFullChecksumMatches(stored string, migration *Migration, direction MigrationDirection) bool {
	if stored == "" {
		return false
	}
	if direction == MigrationDirectionDown {
		return stored == migrationChecksum(migration.body(MigrationDirectionDown).Text)
	}
	return revisionChecksumMatches(stored, migration)
}

func committedPrefixVerificationError(revision MigrationRevision, operation, reason string) error {
	return fmt.Errorf(
		"migration %d cannot %s: %s after %d of %d statements committed; inspect the database before choosing a repair point",
		revision.versionText(),
		operation,
		reason,
		revision.Applied,
		revision.Total,
	)
}

// recordPendingMigrationRevisionOn writes the row that says "this version is
// being applied right now", inserting it or reusing the dirty row a previous
// attempt left, as plan says.
func (m *Migrator) recordPendingMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	if plan.reuseRevision {
		return m.restartMigrationRevisionOn(ctx, conn, migration, startedAt, plan)
	}
	return m.beginMigrationRevisionOn(ctx, conn, migration, startedAt, plan)
}

// ErrRevisionClaimLost is returned when another run wrote a migration's
// revision row after this run read the revision table: the row this run was
// about to insert, having read none, is there already, or the dirty row it was
// about to rewrite for a retry is no longer the row this run read. The rewrite
// compares the state, the applied count and the checksum in the native
// layout, and the applied count and the recorded error in the Atlas layout.
// The run stops before any statement of the body.
//
// Under tx-mode all the revision rows are written inside the batch
// transaction, each after its migration's body, so this error is not returned
// there. A row another run inserted fails that INSERT, the run reports that
// the row appeared after its read, and the transaction rolls back, the bodies
// of the batch with it: tx-mode all runs only on an engine whose schema
// changes are transactional.
//
// The migration lock is what serializes two runs. This check only stops a run
// whose read is stale by the time it writes, such as one run with
// [Migrator.WithoutMigrationLock]. Two retries that both read a row another
// run has not changed yet both pass it.
var ErrRevisionClaimLost = errors.New("another run recorded this migration after this run read the revision table")

// errBatchClaimLost is [ErrRevisionClaimLost] for a revision row written
// after the body, inside tx-mode all's batch transaction, which the caller
// rolls back.
var errBatchClaimLost = errors.New("a revision row for this migration appeared after this run read the revision table, " +
	"and the tx-mode all transaction rolls back")

// restartMigrationRevisionOn rewrites an existing revision row back to pending
// for a fresh attempt, recording the progress before plan's first statement as
// what this attempt starts from, so an interruption before the first executed
// statement does not understate what is committed.
func (m *Migrator) restartMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	alreadyApplied := plan.resumeFrom - 1
	if handled, err := m.restartProviderRevision(ctx, conn, migration, startedAt, alreadyApplied); handled {
		return err
	}
	if m.revisionTableFormat.isAtlas() {
		return m.restartAtlasMigrationRevisionOn(ctx, conn, migration, startedAt, plan)
	}
	args := []any{
		migration.Description,
		nativeRevisionTimestamp(startedAt),
		RevisionStatePending,
		alreadyApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		0,
		m.dirtyRevisionChecksum(migration, MigrationDirectionUp, alreadyApplied),
		migration.Version,
	}
	query := m.restartMigrationSQL()
	if !m.countsRevisionRestart(conn) {
		_, err := m.rewriteRevisionRow(ctx, conn, migration, query, args)
		return err
	}
	guard := revisionGuard{
		terms: " AND state = ? AND applied = ?",
		args:  []any{plan.readState, plan.readApplied},
		lost: fmt.Sprintf("the row of migration %d no longer has state %q and %d applied %s",
			migration.Version, plan.readState, plan.readApplied, plural(plan.readApplied, "statement", "statements")),
	}
	if plan.readChecksum != "" {
		guard.terms += " AND checksum = ?"
		guard.args = append(guard.args, plan.readChecksum)
		guard.lost = fmt.Sprintf("the row of migration %d no longer has state %q, %d applied %s and the checksum this run read",
			migration.Version, plan.readState, plan.readApplied, plural(plan.readApplied, "statement", "statements"))
	}
	return m.claimRevisionRestart(ctx, conn, migration, query, args, guard)
}

// revisionGuard matches a dirty revision row as this run read it: the terms
// its rewrite adds to the WHERE clause, their arguments, and what a rewrite
// that matched nothing reports.
type revisionGuard struct {
	terms string
	args  []any
	lost  string
}

// claimRevisionRestart runs the rewrite of a dirty row, query and args, with
// guard added to its WHERE clause so that it matches only the row as this run
// read it, and refuses with [ErrRevisionClaimLost] and guard.lost when it
// matched nothing.
//
// A count of zero is confirmed by reading the row through the same guard.
// MySQL and MariaDB count the rows an UPDATE changed, not the rows it matched,
// unless the client sets clientFoundRows, and Ptah's connector does not. There a
// rewrite that matched the row and wrote the values it already had, as a retry
// within the second the row was written can, counts zero, and refusing it
// would stop a retry no other run raced. That read says nothing about a rewrite
// that changed a column the guard names, so the count itself has to be true:
// the write starts with the engine's CountedWritePrefix.
func (m *Migrator) claimRevisionRestart(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	query string,
	args []any,
	guard revisionGuard,
) error {
	result, err := m.rewriteRevisionRow(ctx, conn, migration,
		m.revisionTable().CountedWritePrefix+query+guard.terms, append(slices.Clone(args), guard.args...))
	if err != nil {
		return err
	}
	restarted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count the restarted revision row of migration %s: %w", migration.RevisionVersion(), err)
	}
	if restarted > 0 {
		return nil
	}
	read := sqlutil.Rebind(m.conn.Info().Dialect,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE version = ?%s", m.qualifiedMigrationsTable(), guard.terms))
	var matched int
	err = conn.QueryRowContext(ctx, read, append([]any{m.migrationRevisionVersionArg(migration)}, guard.args...)...).Scan(&matched)
	if err != nil {
		return fmt.Errorf("read the restarted revision row of migration %s: %w", migration.RevisionVersion(), err)
	}
	if matched > 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrRevisionClaimLost, guard.lost)
}

// rewriteRevisionRow runs the rewrite of a dirty row on conn, guarded or not,
// so that both report a failure in one shape.
func (m *Migrator) rewriteRevisionRow(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	query string,
	args []any,
) (sql.Result, error) {
	result, err := conn.ExecContext(ctx, sqlutil.Rebind(m.conn.Info().Dialect, query), args...)
	if err != nil {
		return nil, fmt.Errorf("restart the revision row of migration %s: %w", migration.RevisionVersion(), err)
	}
	return result, nil
}

// countsRevisionRestart reports whether the rewrite of a dirty row on conn
// matches the row this run read and counts what it rewrote. It does on the
// migrator's own connection, which is the one every attempt that runs outside
// a transaction records on. It does not on a copy of the connection bound to a
// transaction, whose count may be a stand-in (see
// [dbschema.DatabaseConnection.ExecContext]), where a rewrite that matched
// nothing would go on as one that matched; nor on an engine whose UPDATE
// counts no rows.
//
// The comparison is by identity, and it rests on m.conn never being bound to a
// transaction. m.conn is the connection [NewMigrator] was given, or a session
// [dbschema.DatabaseConnection.WithSession] pinned for a scoped copy of the
// migrator, and a pinned session carries no executor, so its count is the
// driver's. A connection bound to a transaction comes from
// [dbschema.DatabaseConnection.WithExecutor], which returns a new value, so it
// is never m.conn. The tags and the repeatable record read a count off m.conn
// on the same ground.
func (m *Migrator) countsRevisionRestart(conn *dbschema.DatabaseConnection) bool {
	return restartCounts(m.revisionTable(), m.conn, conn)
}

// restartCounts is [Migrator.countsRevisionRestart] for a migrator whose own
// connection is root and whose revision table table describes.
func restartCounts(table descriptor.RevisionTable, root, conn *dbschema.DatabaseConnection) bool {
	return conn == root && !table.UncountedUpdates
}

// restartAtlasMigrationRevisionOn is restartMigrationRevisionOn in the Atlas
// layout. That layout has no state column: a row is dirty when it carries an
// error or counts fewer applied statements than its total, and the restart
// clears the error. So the rewrite matches the applied count this run read,
// and, when the row carried an error as this run read it (plan.readError),
// only a row that still carries one.
func (m *Migrator) restartAtlasMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	alreadyApplied := plan.resumeFrom - 1
	args := []any{
		migration.atlasFilenameDescription(),
		migration.revisionType().sqlArg(),
		alreadyApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		m.atlasRevisionTimestamp(startedAt),
		int64(0),
		migrationRevisionHash(migration),
		m.atlasPartialHashes(migration.body(MigrationDirectionUp), alreadyApplied, m.migrationStatementCount(migration.body(MigrationDirectionUp))),
		migration.atlasOperatorVersion(),
		migration.RevisionVersion(),
	}
	query := m.restartMigrationSQL()
	if !m.countsRevisionRestart(conn) {
		_, err := m.rewriteRevisionRow(ctx, conn, migration, query, args)
		return err
	}
	guard := revisionGuard{
		terms: " AND applied = ?",
		args:  []any{plan.readApplied},
		lost: fmt.Sprintf("the row of migration %s no longer has the %d applied %s this run read",
			migration.RevisionVersion(), plan.readApplied, plural(plan.readApplied, "statement", "statements")),
	}
	if plan.readError {
		recorded, _ := atlasRevisionErrorTests(m.connectionDialect())
		guard.terms += " AND " + recorded
		guard.lost = fmt.Sprintf("the row of migration %s no longer has the %d applied %s and the error this run read",
			migration.RevisionVersion(), plan.readApplied, plural(plan.readApplied, "statement", "statements"))
	}
	return m.claimRevisionRestart(ctx, conn, migration, query, args, guard)
}

// beginMigrationRevisionOn inserts the pending row of an attempt that found
// none. Its applied count is the progress before plan's first statement: zero
// for a run, and for a repair that resumes a body without a row the statements
// the operator says ran.
func (m *Migrator) beginMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	alreadyApplied := plan.resumeFrom - 1
	if handled, err := m.beginProviderRevision(ctx, conn, migration, startedAt, alreadyApplied); handled {
		return err
	}
	var err error
	if m.revisionTableFormat.isAtlas() {
		err = m.beginAtlasMigrationRevisionOn(ctx, conn, migration, startedAt, alreadyApplied)
	} else {
		err = m.beginNativeMigrationRevisionOn(ctx, conn, migration, startedAt, alreadyApplied)
	}
	if err != nil {
		return m.settleRevisionInsert(ctx, conn, migration, plan, err)
	}
	return nil
}

// settleRevisionInsert decides an INSERT of a revision row the server
// refused. When this run read the revision table and found no row for the
// version (plan.readNoRow) and the server refused the INSERT as a duplicate
// key, the row there now is another run's: a refused statement wrote nothing
// of its own. That run is applying the migration or has, and this one stops
// with [ErrRevisionClaimLost].
//
// Every other error stands as it is: one from a run that did not read the
// table, as a dry run or a legacy table does not, or that read a clean row,
// which is a migration applied again rather than a race; a refusal other than
// a duplicate key, such as a refused privilege, an exceeded quota or a
// deadlock; an error the server did not answer, such as a lost connection,
// which may follow an INSERT that took effect; and a duplicate key whose row
// cannot be read, as on a transaction the refusal aborted.
//
// An INSERT after the body (plan.recordsAfterBody) runs inside tx-mode all's
// batch transaction, and its duplicate key is [errBatchClaimLost] without a
// read. On SQL Server and SQLite a read through conn goes to the pool, not to
// the transaction: it waits for the locks the transaction holds on SQL Server,
// and for the only connection of an in-memory SQLite pool, which the
// transaction holds, so it would never return.
func (m *Migrator) settleRevisionInsert(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	plan upRetryPlan,
	insertErr error,
) error {
	if !plan.readNoRow || !servercode.UniqueViolation(insertErr) {
		return insertErr
	}
	if plan.recordsAfterBody {
		return fmt.Errorf("%w: %w", errBatchClaimLost, insertErr)
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.getRevisionSQL())
	revision, err := m.scanRevisionRow(conn.QueryRowContext(ctx, query, m.migrationRevisionVersionArg(migration)))
	if err != nil {
		return insertErr
	}
	return fmt.Errorf("%w: the row of migration %d has state %q: %w", ErrRevisionClaimLost,
		migration.Version, revision.State, insertErr)
}

func (m *Migrator) beginNativeMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	alreadyApplied int,
) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.beginMigrationSQL())
	return executeSQLOn(
		ctx,
		conn,
		query,
		migration.Version,
		migration.Description,
		nativeRevisionTimestamp(startedAt),
		RevisionStatePending,
		alreadyApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		m.nullableText(""),
		m.nullableText(""),
		0,
		m.dirtyRevisionChecksum(migration, MigrationDirectionUp, alreadyApplied),
	)
}

func (m *Migrator) beginAtlasMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	alreadyApplied int,
) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.beginMigrationSQL())
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	return executeSQLOn(
		ctx,
		conn,
		query,
		migration.RevisionVersion(),
		migration.atlasFilenameDescription(),
		migration.revisionType().sqlArg(),
		alreadyApplied,
		total,
		m.atlasRevisionTimestamp(startedAt),
		int64(0),
		"",
		"",
		migrationRevisionHash(migration),
		m.atlasPartialHashes(migration.body(MigrationDirectionUp), alreadyApplied, total),
		migration.atlasOperatorVersion(),
	)
}

func (m *Migrator) completeMigrationRevision(ctx context.Context, migration *Migration, startedAt time.Time) error {
	return m.completeMigrationRevisionOn(ctx, m.conn, migration, startedAt)
}

func (m *Migrator) completeMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	if handled, err := m.completeProviderRevision(ctx, conn, migration, startedAt); handled {
		return err
	}
	if m.revisionTableFormat.isAtlas() {
		return m.completeAtlasMigrationRevisionOn(ctx, conn, migration, startedAt)
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.completeMigrationSQL())
	return executeSQLOn(
		ctx,
		conn,
		query,
		RevisionStateApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		time.Since(startedAt).Milliseconds(),
		nativeRevisionTimestamp(time.Now()),
		migrationRevisionHash(migration),
		migration.Version,
	)
}

func (m *Migrator) completeAtlasMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.completeMigrationSQL())
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	return executeSQLOn(
		ctx,
		conn,
		query,
		total,
		total,
		time.Since(startedAt).Nanoseconds(),
		m.atlasNullJSONValue(),
		migration.atlasOperatorVersion(),
		migration.RevisionVersion(),
	)
}

func (m *Migrator) checkpointMigrationRevision(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	event StatementEvent,
	direction MigrationDirection,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	return m.checkpointMigrationRevisionOn(recordCtx, m.conn, migration, startedAt, event, direction)
}

func (m *Migrator) checkpointMigrationRevisionOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	event StatementEvent,
	direction MigrationDirection,
) error {
	if handled, err := m.checkpointProviderRevision(ctx, conn, migration, startedAt, event, direction); handled {
		return err
	}
	query, args := m.checkpointMigrationRevisionStatement(migration, startedAt, event, direction)
	return m.writeRevisionProgress(ctx, conn, migration, query, args)
}

// writeRevisionProgress runs query, an update of the row migration's progress
// is recorded in, and refuses when that row does not exist. Without the
// refusal a body would run with its progress recorded nowhere, and the next
// run would read the migration as one that never started.
//
// A count of zero is confirmed by a read: MySQL counts the rows an UPDATE
// changed, not the rows it matched. Nothing is confirmed where the count says
// nothing, on ClickHouse and on a connection bound to a transaction; see
// [Migrator.countsRevisionRestart].
func (m *Migrator) writeRevisionProgress(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	query string,
	args []any,
) error {
	if !m.countsRevisionRestart(conn) {
		return executeSQLOn(ctx, conn, query, args...)
	}
	result, err := conn.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	written, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count the updated revision row of migration %s: %w", migration.RevisionVersion(), err)
	}
	if written > 0 {
		return nil
	}
	read := sqlutil.Rebind(m.conn.Info().Dialect,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE version = ?", m.qualifiedMigrationsTable()))
	var rows int64
	if err := conn.QueryRowContext(ctx, read, m.migrationRevisionVersionArg(migration)).Scan(&rows); err != nil {
		return fmt.Errorf("read the updated revision row of migration %s: %w", migration.RevisionVersion(), err)
	}
	if rows == 0 {
		return fmt.Errorf("the revision table holds no row for migration %d, so its progress cannot be recorded",
			m.versionText(migration.Version))
	}
	return nil
}

// checkpointMigrationRevisionStatement is the statement that records event's
// statement as executed, and its arguments, so a caller can run it inside a
// transaction of its own.
func (m *Migrator) checkpointMigrationRevisionStatement(
	migration *Migration,
	startedAt time.Time,
	event StatementEvent,
	direction MigrationDirection,
) (string, []any) {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.checkpointMigrationSQL())
	if m.revisionTableFormat.isAtlas() {
		return query, []any{
			event.Index,
			event.Total,
			time.Since(startedAt).Nanoseconds(),
			m.atlasDirtyPartialHashes(migration.body(direction), direction, event.Index, event.Total),
			atlasOperatorVersionForMigration(migration, direction),
			migration.RevisionVersion(),
		}
	}
	return query, []any{
		encodeRevisionState(RevisionStatePending, direction),
		event.Index,
		event.Total,
		time.Since(startedAt).Milliseconds(),
		m.dirtyRevisionChecksum(migration, direction, event.Index),
		migration.Version,
	}
}

func (m *Migrator) markMigrationStatementInFlight(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	statement recordedStatement,
	direction MigrationDirection,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	return m.markMigrationStatementInFlightOn(recordCtx, m.conn, migration, startedAt, statement, direction)
}

func (m *Migrator) markMigrationStatementInFlightOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	statement recordedStatement,
	direction MigrationDirection,
) error {
	if handled, err := m.markProviderStatementInFlight(ctx, conn, migration, startedAt, statement, direction); handled {
		return err
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.failMigrationSQL())
	shown := recordedText(statement.shown)
	if m.revisionTableFormat.isAtlas() {
		return m.writeRevisionProgress(ctx, conn, migration, query, []any{
			statement.index - 1,
			statement.total,
			time.Since(startedAt).Nanoseconds(),
			unknownStatementOutcomeError,
			shown,
			m.atlasDirtyPartialHashes(migration.body(direction), direction, statement.index-1, statement.total),
			atlasOperatorVersionForMigration(migration, direction),
			migration.RevisionVersion(),
		})
	}
	return m.writeRevisionProgress(ctx, conn, migration, query, []any{
		encodeRevisionState(RevisionStatePending, direction),
		statement.index - 1,
		statement.total,
		unknownStatementOutcomeError,
		shown,
		time.Since(startedAt).Milliseconds(),
		m.dirtyRevisionChecksum(migration, direction, statement.index-1),
		migration.Version,
	})
}

// withTransactionalProgressRecorder stores the MySQL-family progress witness
// on the same physical transaction as the migration body. An implicit server
// commit therefore makes the witness durable with the user SQL, while a normal
// rollback removes both. This avoids guessing transaction boundaries from SQL
// keywords, whose effects depend on session state and storage engine details.
func (m *Migrator) withTransactionalProgressRecorder(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	direction MigrationDirection,
) context.Context {
	if !implicitCommitDialect(m.connectionDialect()) || conn.Writer().IsDryRun() {
		return ctx
	}
	marks := m.marksOf(migration, direction)
	return withStatementProgressRecorder(
		ctx,
		func(ctx context.Context, event StatementEvent) error {
			return m.markMigrationStatementInFlightOn(ctx, conn, migration, startedAt, recordedAs(event, marks), direction)
		},
		func(ctx context.Context, event StatementEvent) error {
			return m.checkpointMigrationRevisionOn(ctx, conn, migration, startedAt, event, direction)
		},
	)
}

func (m *Migrator) beginRollbackRevision(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	if handled, err := m.beginProviderRollback(ctx, migration, startedAt); handled {
		return err
	}
	if m.revisionTableFormat.isAtlas() {
		return m.beginAtlasRollbackRevision(ctx, migration, startedAt)
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.beginRollbackSQL())
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		encodeRevisionState(RevisionStatePending, MigrationDirectionDown),
		0,
		m.migrationStatementCount(migration.body(MigrationDirectionDown)),
		0,
		migrationChecksum(migration.body(MigrationDirectionDown).Text),
		migration.Version,
	)
}

// beginAtlasRollbackRevision rewrites the revision row in place before the down
// body runs. The Atlas table has no direction column, so operator_version marks
// Ptah-owned rollback state without changing the externally compatible schema.
func (m *Migrator) beginAtlasRollbackRevision(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.beginRollbackSQL())
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		0,
		m.migrationStatementCount(migration.body(MigrationDirectionDown)),
		m.atlasRevisionTimestamp(startedAt),
		int64(0),
		m.atlasNullJSONValue(),
		ptahDownOperatorVersion,
		migration.RevisionVersion(),
	)
}

func (m *Migrator) failMigrationRevisionWithMode(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	failure error,
	txMode MigrationTxMode,
	direction MigrationDirection,
) error {
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	// A run that lost the migration lock writes nothing more: the row belongs
	// to whichever runner holds the lock now, and it already records what this
	// run committed.
	if dblock.IsLost(failure) || dblock.IsLost(context.Cause(ctx)) {
		return nil
	}
	// recordStatementProgressBefore wrote the unknown-outcome marker before the
	// statement entered ExecContext. Cancellation can race a server-side commit,
	// so replacing that marker with an ordinary failure would make the next retry
	// replay SQL whose outcome is unknowable.
	if preservesUnknownStatementOutcome(ctx, failure, txMode) {
		return m.recordUnknownOutcomeReason(ctx, migration, failure, direction)
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	if err := m.restoreTransactionalRecoverySession(recordCtx, failure, txMode); err != nil {
		return err
	}
	progress := migrationExecutionProgress(failure, m.conn.Info().Dialect, txMode)
	applied, total, stmt, failedIndex := progress.Applied, progress.Total, progress.Statement, progress.FailedIndex
	if total == 0 {
		total = m.migrationStatementCount(migration.body(direction))
	}
	// The per-statement progress recorder reports its own count, which the
	// rollback correction inside migrationExecutionProgress never sees.
	// Recovery from a rollback reads that number to decide whether the schema
	// was changed at all, so the down direction runs the same correction here.
	// The up direction is left alone deliberately: it is the number the
	// Atlas-shaped surface reports.
	if _, kept := errors.AsType[*committedProgressFailure](failure); direction == MigrationDirectionDown && !kept {
		applied = rolledBackApplied(m.conn.Info().Dialect, txMode, applied)
	}
	if usesTransactionalProgressWitness(m.conn.Info().Dialect, txMode) {
		revision, err := m.getMigrationRevision(recordCtx, migration)
		if err != nil {
			return fmt.Errorf("failed to read migration %d progress witness: %w", m.versionText(migration.Version), err)
		}
		if revision != nil {
			if preservesProgressWitnessUnknownOutcome(failure, revision, m.connectionDialect()) {
				return m.recordUnknownOutcomeReason(ctx, migration, failure, direction)
			}
			applied = revision.Applied
		}
	}
	if direction == MigrationDirectionUp {
		applied = max(applied, migrationAppliedFloor(ctx))
	}
	failed := failedRevision{
		migration:   migration,
		startedAt:   startedAt,
		failure:     failure,
		body:        migration.body(direction),
		direction:   direction,
		total:       total,
		statement:   stmt,
		failedIndex: failedIndex,

		remains: m.failedStatementRemains(failure, txMode),
	}
	if handled, err := m.failProviderRevision(recordCtx, failed, applied, txMode); handled {
		return err
	}
	query, args := m.failedRevisionStatement(failed, applied)
	if m.services().CommitWitness && direction == MigrationDirectionUp {
		if m.revisionTableFormat.isAtlas() {
			query += " AND " + atlasDirtyRevisionPredicateFor(m.connectionDialect())
		} else {
			query += " AND state <> 'applied'"
		}
	}
	return executeSQLOn(recordCtx, m.conn, query, args...)
}

// failedRevision is what a failure record writes, apart from how many of the
// body's statements it records as applied.
type failedRevision struct {
	migration   *Migration
	startedAt   time.Time
	failure     error
	body        migrationsplit.Body
	direction   MigrationDirection
	total       int
	statement   string
	failedIndex int
	// remains says what the failed statement left in the database.
	remains statementRemains
}

// failedRevisionStatement is the statement that records failed with applied
// of the body's statements committed, and its arguments.
func (m *Migrator) failedRevisionStatement(failed failedRevision, applied int) (string, []any) {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.failMigrationSQL())
	if m.revisionTableFormat.isAtlas() {
		return query, []any{
			applied,
			failed.total,
			time.Since(failed.startedAt).Nanoseconds(),
			failed.errorText(func(failure error) string { return recordedText(atlasFailureError(failure)) }),
			recordedText(m.shownStatement(failed.body.Text, atlasFailureStatement(failed.body, m.grammar(), failed.failedIndex, failed.statement))),
			m.atlasDirtyPartialHashes(failed.body, failed.direction, applied, failed.total),
			atlasOperatorVersionForMigration(failed.migration, failed.direction),
			failed.migration.RevisionVersion(),
		}
	}
	return query, []any{
		encodeRevisionState(RevisionStateFailed, failed.direction),
		applied,
		failed.total,
		failed.errorText(func(failure error) string { return recordedText(failureText(failure)) }),
		recordedText(failed.statement),
		time.Since(failed.startedAt).Milliseconds(),
		m.dirtyRevisionChecksum(failed.migration, failed.direction, applied),
		failed.migration.Version,
	}
}

// errorText is what the row records as the failure, spelled by text for the
// revision format, unless the row has to say that no count describes what
// stayed. It ends with a note where the failed statement is one that can commit
// a part of its work ([statementRemains]).
func (r failedRevision) errorText(text func(error) string) string {
	if _, unknown := errors.AsType[*rollbackLeftUnknownFailure](r.failure); unknown {
		return rollbackLeftUnknownError
	}
	return text(r.failure) + r.remains.note()
}

// failureText is the whole message of failure, as the native layout records it.
func failureText(failure error) string {
	return strings.TrimSpace(failure.Error())
}

func usesTransactionalProgressWitness(dialect string, txMode MigrationTxMode) bool {
	return txMode == MigrationTxModeFile && implicitCommitDialect(dialect)
}

func (m *Migrator) restoreTransactionalRecoverySession(
	ctx context.Context,
	failure error,
	txMode MigrationTxMode,
) error {
	if !usesTransactionalProgressWitness(m.connectionDialect(), txMode) {
		return nil
	}
	if _, rolledBack := migrationTransactionRollbackVersion(failure); !rolledBack {
		return nil
	}
	if _, err := m.conn.ExecContext(ctx, "SET autocommit = 1"); err != nil {
		return fmt.Errorf("failed to restore MySQL-family autocommit before recording migration recovery state: %w", err)
	}
	return nil
}

func preservesProgressWitnessUnknownOutcome(
	failure error,
	revision *MigrationRevision,
	dialect string,
) bool {
	if !unknownOutcomeRecorded(revision.Error) {
		return false
	}
	if _, ok := errors.AsType[*statementProgressError](failure); ok {
		return true
	}
	var execErr *MigrationExecutionError
	if !errors.As(failure, &execErr) {
		return true
	}
	if errors.Is(execErr.Err, context.Canceled) || errors.Is(execErr.Err, context.DeadlineExceeded) {
		return true
	}
	if execoutcome.Unknown(execErr.Err) {
		return true
	}
	return !failureLeftNothing(execErr.sentText(), dialect, execErr.Err)
}

// failureLeftNothing reports whether failure proves that statement, which ran
// in a file transaction of the MySQL family, changed nothing. A row change is
// undone with the transaction, whose tables file mode checked. For any other
// statement only the server's own error is proof: a refusal of the text or of
// the procedure it calls, or a refusal of a statement the engine runs whole
// ([ptah.run/internal/migratorext.Refusals],
// [ptah.run/internal/migratorext.WholeStatements]).
func failureLeftNothing(statement, dialect string, failure error) bool {
	if marked, ok := errors.AsType[*markedStatementError](failure); ok && marked.keptNothing {
		return true
	}
	tokens := significantSQLTokens(statement, dialect)
	if len(tokens) == 0 {
		return false
	}
	if matchesAnyKeyword(tokens[0], "INSERT", "UPDATE", "DELETE", "REPLACE") {
		return true
	}
	answer, ok := errors.AsType[*mysql.MySQLError](failure)
	if !ok || txcontrol.CommitsPart(statement, dialect) {
		return false
	}
	if answer.Number == mysqlParseError {
		return true
	}
	whole := builtin.Lookup(dialect).WholeStatements
	return whole != nil && whole.RunsWhole(tokens)
}

// mysqlParseError is ER_PARSE_ERROR: the server could not read the statement,
// so it ran none of it.
const mysqlParseError = 1064

func preservesUnknownStatementOutcome(ctx context.Context, failure error, txMode MigrationTxMode) bool {
	if txMode != MigrationTxModeNone {
		return false
	}
	var execErr *MigrationExecutionError
	if !errors.As(failure, &execErr) {
		return false
	}
	if ctx.Err() != nil || errors.Is(execErr.Err, context.Canceled) || errors.Is(execErr.Err, context.DeadlineExceeded) {
		return true
	}
	marked, ok := errors.AsType[*markedStatementError](execErr.Err)
	return ok && marked.outcomeUnknown
}

// markedStatementError is the failure of a statement the migrator marked in
// flight before running it outside a transaction. outcomeUnknown records that
// the failure was the connection's rather than the server's answer (see
// [execoutcome.Unknown]), or that the statement may have kept part of its rows
// ([migratorext.PartialWrites]), so the statement may have been applied: the
// mark stays, and a resume refuses to run the statement again on a guess. A server
// that refused the statement answered, and its failure replaces the mark. The
// message is the failure's own; the revision's mark says the rest.
//
// Measured on YDB 26.2.1.14 and 25.1.4.7 through a proxy that dropped the
// connection while ALTER TABLE ... ADD INDEX ran: the client got
// `transport/Unavailable ... error reading from server: EOF`, and the server
// built the index all the same.
//
// keptNothing records that the server's answer proves that nothing stayed of a
// statement that can commit a part of its work: the server refused it before it
// ran any of it ([migratorext.Refusals]), or before it wrote
// ([migratorext.PartialWrites]).
type markedStatementError struct {
	err            error
	outcomeUnknown bool
	keptNothing    bool
}

func (e *markedStatementError) Error() string { return e.err.Error() }

func (e *markedStatementError) Unwrap() error { return e.err }

// durableRevisionWriteContext returns the context of a write that records what
// a run did. It outlives the run: a run that is canceled still records what it
// did, and gets revisionWriteTimeout for that. While the run goes on the write
// has no deadline of its own, because a server that is slow to take one record
// is no reason to stop a migration between two statements.
func durableRevisionWriteContext(ctx context.Context) (context.Context, context.CancelFunc) {
	durable, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		timer := time.AfterFunc(revisionWriteTimeout, cancel)
		context.AfterFunc(durable, func() { timer.Stop() })
	})
	return durable, func() {
		stop()
		cancel()
	}
}

// Baseline records provider migrations as already applied without executing
// their SQL bodies. Ptah metadata records each migration up to version; Atlas
// metadata records the exact baseline revision.
func (m *Migrator) Baseline(ctx context.Context, version int64) error {
	return m.BaselineWithOptions(ctx, BaselineOptions{Version: version})
}

// BaselineWithOptions records provider migrations as already applied without
// executing their SQL bodies.
func (m *Migrator) BaselineWithOptions(ctx context.Context, opts BaselineOptions) error {
	return m.withMigrationLock(ctx, "baseline", func(ctx context.Context) error {
		return m.baselineLocked(ctx, opts)
	})
}

// BaselineIfEmpty records a bootstrap baseline only while the revision
// history is empty. The history check and write share the migration lock.
func (m *Migrator) BaselineIfEmpty(ctx context.Context, version int64) error {
	return m.withMigrationLock(ctx, "baseline", func(ctx context.Context) error {
		revisions, err := m.GetRevisions(ctx)
		if err != nil {
			return err
		}
		for _, revision := range revisions {
			if revision.Dirty {
				return &DirtyMigrationError{Revision: revision}
			}
		}
		if len(revisions) > 0 {
			return nil
		}
		return m.baselineLocked(ctx, BaselineOptions{Version: version})
	})
}

func (m *Migrator) baselineLocked(ctx context.Context, opts BaselineOptions) error {
	if opts.Version <= 0 {
		return fmt.Errorf("baseline version must be greater than zero")
	}
	migrations, err := m.migrationsForBaseline(opts.Version)
	if err != nil {
		return err
	}
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if m.conn.Writer().IsDryRun() {
		return nil
	}
	store, err := m.conn.HistoryStore()
	if err != nil {
		return err
	}
	if store != nil {
		err = m.baselineProviderMigrations(ctx, store, migrations, opts)
	} else {
		err = m.baselineSQLMigrations(ctx, migrations, opts)
	}
	if err != nil {
		return err
	}
	if store != nil || !m.revisionsMutate() {
		m.logBaseline(ctx, migrations)
	}
	m.reportBaselineSkippedChecks(migrations)
	return nil
}

// reportBaselineSkippedChecks names the baselined migrations whose assertions
// nothing evaluated.
//
// Baseline records a migration as applied without running its body, so there
// was no statement for a precondition to guard and no moment at which a
// postcondition was true for Ptah to observe. Skipping both is the only
// available answer; a skip nobody is told about reads exactly like a migration
// that declared no assertions.
//
// A body whose directives do not parse is named here too. Baseline is not the
// place to refuse history that already happened, and the version an operator
// has to look at is the same one either way.
func (m *Migrator) reportBaselineSkippedChecks(migrations []*Migration) {
	if m.skipChecks {
		return
	}
	versions := make([]int64, 0, len(migrations))
	for _, migration := range migrations {
		groups, err := m.migrationCheckGroups(migration, MigrationDirectionUp)
		if err == nil && len(groups) == 0 {
			continue
		}
		versions = append(versions, migration.Version)
	}
	if len(versions) == 0 {
		return
	}
	m.logger.Warn(
		"Baseline recorded migrations as applied without evaluating their checks",
		"versions", m.logVersions(versions),
	)
}

func (m *Migrator) migrationsForBaseline(version int64) ([]*Migration, error) {
	if m.revisionTableFormat.isAtlas() {
		migration := m.migrationByVersion(version)
		if migration == nil {
			return nil, fmt.Errorf("baseline version %q not found", strconv.FormatInt(version, 10))
		}
		return []*Migration{migration}, nil
	}

	if m.migrationByVersion(version) == nil {
		return nil, fmt.Errorf("migration with version %q not found", m.VersionLabel(version))
	}
	return m.migrationsAtOrBelow(version), nil
}

func (m *Migrator) migrationsAtOrBelow(version int64) []*Migration {
	migrations := m.migrationProvider.Migrations()
	out := make([]*Migration, 0, len(migrations))
	for _, migration := range migrations {
		if migration.Version <= version {
			out = append(out, migration)
		}
	}
	return out
}

func (m *Migrator) baselineSQLMigrations(ctx context.Context, migrations []*Migration, opts BaselineOptions) error {
	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return err
	}
	if err := validateBaselineRevisions(revisions, opts, m.versionText(opts.Version)); err != nil {
		return err
	}
	return m.baselineMigrations(ctx, migrations)
}

// validateBaselineRevisions is shared by SQL and native stores. The caller
// holds the migration lock; native stores also read through the data transaction.
func validateBaselineRevisions(revisions []MigrationRevision, opts BaselineOptions, baseline versionText) error {
	for _, revision := range revisions {
		if revision.Dirty {
			return &DirtyMigrationError{Revision: revision}
		}
	}
	if len(revisions) > 0 && !opts.Force {
		return fmt.Errorf("schema migrations table is not empty; rerun with force to baseline anyway")
	}
	for _, revision := range revisions {
		if revision.Version > opts.Version {
			return fmt.Errorf("schema migrations table contains revisions above baseline version %d; refusing to rewrite migration history", baseline)
		}
	}
	return nil
}

func (m *Migrator) baselineMigrations(ctx context.Context, migrations []*Migration) error {
	if m.revisionsMutate() {
		return m.baselineMigrationsNoTransaction(ctx, migrations)
	}
	tx, err := m.conn.SchemaWriter().BeginTransaction(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin baseline transaction: %w", err)
	}
	txConn := m.conn.WithExecutor(tx)
	if err := m.writeBaselineMigrations(ctx, txConn, migrations); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit baseline transaction: %w", err)
	}
	return nil
}

func (m *Migrator) baselineMigrationsNoTransaction(ctx context.Context, migrations []*Migration) error {
	for _, migration := range migrations {
		single := []*Migration{migration}
		if err := m.writeBaselineMigrations(ctx, m.conn, single); err != nil {
			return err
		}
		m.logBaseline(ctx, single)
	}
	return nil
}

func (m *Migrator) writeBaselineMigrations(ctx context.Context, conn *dbschema.DatabaseConnection, migrations []*Migration) error {
	return m.writeBaselineMigrationRows(ctx, conn, migrations)
}

func (m *Migrator) writeBaselineMigrationRows(ctx context.Context, conn *dbschema.DatabaseConnection, migrations []*Migration) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.forceAppliedMigrationSQL())
	for _, migration := range migrations {
		if !m.forceAppliedReplacesRow() {
			deleteSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.deleteMigrationSQL())
			if err := conn.Writer().ExecuteSQL(ctx, deleteSQL, m.migrationRevisionVersionArg(migration)); err != nil {
				return fmt.Errorf("failed to prepare baseline revision %d: %w", m.versionText(migration.Version), err)
			}
		}
		if m.revisionTableFormat.isAtlas() {
			if err := m.writeAtlasBaselineMigrationRow(ctx, conn, query, migration); err != nil {
				return err
			}
			continue
		}
		if err := conn.Writer().ExecuteSQL(
			ctx,
			query,
			migration.Version,
			migration.Description,
			nativeRevisionTimestamp(time.Now()),
			RevisionStateApplied,
			m.migrationStatementCount(migration.body(MigrationDirectionUp)),
			m.migrationStatementCount(migration.body(MigrationDirectionUp)),
			0,
			migrationRevisionHash(migration),
		); err != nil {
			return fmt.Errorf("failed to record baseline revision %d: %w", m.versionText(migration.Version), err)
		}
	}
	return nil
}

func (m *Migrator) writeAtlasBaselineMigrationRow(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	query string,
	migration *Migration,
) error {
	operatorVersion := migration.atlasOperatorVersion()
	if migration.revisionType() == AtlasRevisionTypeBaseline|AtlasRevisionTypeApplied {
		operatorVersion = revisiontable.SourceBaselineOperatorVersion
	}
	if err := conn.Writer().ExecuteSQL(
		ctx,
		query,
		migration.RevisionVersion(),
		migration.atlasFilenameDescription(),
		int64(AtlasRevisionTypeBaseline),
		0,
		0,
		m.atlasRevisionTimestamp(time.Now()),
		int64(0),
		"",
		m.atlasNullJSONValue(),
		operatorVersion,
	); err != nil {
		return fmt.Errorf("failed to record baseline revision %d: %w", m.versionText(migration.Version), err)
	}
	return nil
}

// SetAtlasRevision moves Atlas revision history to version without executing
// migration SQL. Existing clean rows at or below version are preserved, missing
// rows are recorded as manually set, dirty rows are recorded as applied and
// manually set while retaining their diagnostics, and rows above version are
// removed. It requires the Atlas revision table format; [Migrator.SetRevision]
// is the format-agnostic entry point.
func (m *Migrator) SetAtlasRevision(ctx context.Context, version int64) (AtlasRevisionSetResult, error) {
	if !m.revisionTableFormat.isAtlas() {
		return AtlasRevisionSetResult{}, fmt.Errorf("setting an Atlas revision requires Atlas revision table format")
	}
	return m.SetRevision(ctx, version)
}

// SetRevision moves revision history to version without executing migration
// SQL, in either revision table format. Existing clean rows at or below
// version are preserved, missing rows are recorded as applied (manually set in
// the Atlas layout), dirty rows are marked applied, and rows above version are
// removed.
//
// Version 0 names the state where no migration is applied: every revision row
// is removed and none is recorded. Atlas metadata rows survive it, as they
// survive every other set. A negative version is refused, and so is a positive
// version the migration directory has no file for.
func (m *Migrator) SetRevision(ctx context.Context, version int64) (AtlasRevisionSetResult, error) {
	// The Atlas-format operation keeps its historical name so lock-timeout
	// diagnostics from the Atlas-compatible surface stay byte-identical.
	operation := "set revision"
	if m.revisionTableFormat.isAtlas() {
		operation = "set Atlas revision"
	}
	var result AtlasRevisionSetResult
	err := m.withMigrationLock(ctx, operation, func(ctx context.Context) error {
		var err error
		result, err = m.setRevisionLocked(ctx, version)
		if err == nil {
			m.logRevisionSet(ctx, result)
		}
		return err
	})
	if err == nil && result.CurrentVersion != 0 {
		result.CurrentRevisionVersion = m.VersionLabel(result.CurrentVersion)
	}
	return result, err
}

func (m *Migrator) setRevisionLocked(ctx context.Context, version int64) (AtlasRevisionSetResult, error) {
	store, err := m.revisionSetStore(ctx, version)
	if err != nil {
		return AtlasRevisionSetResult{}, err
	}
	if m.conn.Writer().IsDryRun() {
		return AtlasRevisionSetResult{CurrentVersion: version}, nil
	}

	migrations := m.setMigrations(version)
	if store != nil {
		return m.setProviderRevisionRows(ctx, store, migrations, version)
	}
	return m.setAtlasRevisionRows(ctx, migrations, version)
}

// CanSetRevisions reports whether the connection can record a revision set
// at all. It is false where the revision table is rewritten through mutations
// rather than updated in a transaction, as on ClickHouse: there
// [Migrator.SetRevision] refuses every version, and a caller that prepares the
// table before it sets a revision creates nothing, so a refused set leaves no
// table a later run would adopt. A provider history store records a set
// whatever the dialect.
func (m *Migrator) CanSetRevisions() (bool, error) {
	store, err := m.conn.HistoryStore()
	if err != nil {
		return false, err
	}
	return store != nil || !m.revisionsMutate(), nil
}

// revisionSetStore gives the refusals of a revision set to version that the
// version and the connection decide, and initializes the revision table. It
// returns the provider history store the set writes through, or nil for a
// revision table.
func (m *Migrator) revisionSetStore(ctx context.Context, version int64) (dbschema.HistoryStore, error) {
	if version < 0 {
		return nil, fmt.Errorf("migration version must not be negative")
	}
	if err := m.refuseNumberlessVersionsInANumericTable(); err != nil {
		return nil, err
	}
	// Zero names no migration on purpose: it is the state where none is
	// applied, and it is the only way to express that a rollback finished by
	// hand left nothing behind. So it is not looked up, and every other
	// version still must exist before its rows are written.
	if version > 0 && m.migrationByVersion(version) == nil {
		return nil, fmt.Errorf("migration with version %q not found", strconv.FormatInt(version, 10))
	}
	store, err := m.conn.HistoryStore()
	if err != nil {
		return nil, err
	}
	if store == nil && m.revisionsMutate() {
		if m.revisionTableFormat.isAtlas() {
			return nil, fmt.Errorf(
				"setting an Atlas revision is not supported for ClickHouse because revision history cannot be updated atomically",
			)
		}
		return nil, fmt.Errorf(
			"setting the migration revision is not supported for ClickHouse because revision history cannot be updated atomically",
		)
	}
	if err := m.Initialize(ctx); err != nil {
		return nil, fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	return store, nil
}

// checkRevisionSet gives every refusal a revision set to version would give
// over the revisions recorded now, and writes nothing. A caller that changes
// the schema before it sets the revision runs it first, so a set that would
// refuse refuses before the schema changes.
func (m *Migrator) checkRevisionSet(ctx context.Context, version int64) error {
	if _, err := m.revisionSetStore(ctx, version); err != nil {
		return err
	}
	existing, err := m.GetRevisions(ctx)
	if err != nil {
		return err
	}
	_, _, err = m.planRevisionSet(existing, m.setMigrations(version), version)
	return err
}

func (m *Migrator) setAtlasRevisionRows(
	ctx context.Context,
	migrations []*Migration,
	version int64,
) (AtlasRevisionSetResult, error) {
	var result AtlasRevisionSetResult
	var err error
	for attempt := range atlasSetMaxAttempts {
		result, err = m.setAtlasRevisionRowsOnce(ctx, migrations, version)
		if err == nil || !atlasretry.IsRetryable(err) || attempt == atlasSetMaxAttempts-1 {
			return result, err
		}
		if err := waitForAtlasSetRetry(ctx, attempt); err != nil {
			return AtlasRevisionSetResult{}, err
		}
	}
	return result, err
}

func (m *Migrator) setAtlasRevisionRowsOnce(
	ctx context.Context,
	migrations []*Migration,
	version int64,
) (AtlasRevisionSetResult, error) {
	session, err := m.conn.Conn(ctx)
	if err != nil {
		return AtlasRevisionSetResult{}, fmt.Errorf("failed to reserve Atlas revision set connection: %w", err)
	}
	defer func() {
		_ = session.Close()
	}()

	tx, err := m.beginSerializableRevisionSetTx(ctx, session)
	if err != nil {
		return AtlasRevisionSetResult{}, fmt.Errorf("failed to begin Atlas revision set transaction: %w", err)
	}
	existing, err := queryMigrationRowsFrom(
		ctx,
		tx,
		m.getRevisionsForUpdateSQL(),
		m.scanRevisionRow,
		"failed to query migration revisions",
		"failed to scan migration revision",
		"error iterating migration revisions",
	)
	if err != nil {
		_ = tx.Rollback()
		return AtlasRevisionSetResult{}, err
	}
	result, exactRemoved, err := m.planRevisionSet(existing, migrations, version)
	if err != nil {
		_ = tx.Rollback()
		return AtlasRevisionSetResult{}, err
	}
	if m.revisionTableFormat.isAtlas() {
		err = m.writeAtlasSetRevisionRows(ctx, tx, existing, migrations, version, exactRemoved)
	} else {
		err = m.writePtahSetRevisionRows(ctx, tx, existing, migrations, version)
	}
	if err != nil {
		_ = tx.Rollback()
		return AtlasRevisionSetResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return AtlasRevisionSetResult{}, fmt.Errorf("failed to commit Atlas revision set transaction: %w", err)
	}
	return result, nil
}

// beginSerializableRevisionSetTx opens the revision-set transaction at
// serializable isolation.
//
// The level is what keeps two concurrent sets from each writing rows the other
// did not see. The migration lock does not cover it: SQLite takes no such lock,
// and a set run without one has nothing else standing between two runs.
//
// Oracle asks for it in SQL. Its driver implements one isolation level through
// [database/sql] and refuses every other by name, so a `sql.TxOptions` naming
// serializable fails before the transaction opens. `SET TRANSACTION` is
// Oracle's own spelling of the same request and has to be the first statement
// of the transaction, which is where this issues it.
func (m *Migrator) beginSerializableRevisionSetTx(
	ctx context.Context,
	session *sql.Conn,
) (*sql.Tx, error) {
	if !m.revisionTable().SerializableInSQL {
		return session.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	}
	tx, err := session.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("failed to request serializable isolation: %w", err)
	}
	return tx, nil
}

func waitForAtlasSetRetry(ctx context.Context, attempt int) error {
	delay := time.Duration(attempt+1) * 10 * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("Atlas revision set retry canceled: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}

func (m *Migrator) atlasRevisionSetChanges(
	existing []MigrationRevision,
	migrations []*Migration,
	version int64,
	retired,
	exactRemoved []string,
) AtlasRevisionSetResult {
	result := AtlasRevisionSetResult{CurrentVersion: version}
	revisions := newSetRevisionIndex(existing)
	target := setBoundary(migrations)
	for _, revision := range existing {
		if m.revisionRemovedByAtlasSet(revision, target, version, retired, exactRemoved) {
			result.Removed = append(result.Removed, AtlasRevisionChange{
				Version:         revision.Version,
				RevisionVersion: revision.RevisionVersion(),
				Description:     revision.Description,
			})
		}
	}
	for _, migration := range migrations {
		revision, exists := m.findSetRevision(revisions, migration)
		if exists && revision.State == RevisionStateApplied {
			continue
		}
		result.Set = append(result.Set, AtlasRevisionChange{
			Version:         migration.Version,
			RevisionVersion: m.persistedRevisionIdentity(migration),
			Description:     migration.atlasFilenameDescription(),
		})
	}
	sortAtlasRevisionChanges(result.Removed, m.setsInTextOrder())
	sortAtlasRevisionChanges(result.Set, m.setsInTextOrder())
	return result
}

// persistedRevisionIdentity is the identity the row this set writes will be
// stored under, which is what [AtlasRevisionChange.RevisionVersion] means.
//
// The two formats answer differently for an Atlas repeatable. The Atlas
// revision table keeps the file's own identity, so `R__view.sql` is the row
// `R`. The Ptah table keys on the numeric order key, so beside `1_users.sql`
// and `2_orders.sql` the same file is the row 3, and naming it `R` would send
// an operator looking for a row that table does not have.
//
// A removed row needs no such choice: it is read back from the table, so
// [MigrationRevision.RevisionVersion] already answers in that table's terms.
func (m *Migrator) persistedRevisionIdentity(migration *Migration) string {
	if m.revisionTableFormat.isAtlas() {
		return migration.RevisionVersion()
	}
	return strconv.FormatInt(migration.Version, 10)
}

// sortAtlasRevisionChanges puts the changes in the order the type promises.
//
// Removed rows arrive in whatever order the revision table returned them, so
// without this a summary lists them by storage order and a reader cannot tell
// how far down the boundary moved. The identity breaks a tie, which is what
// orders a numbered repeatable against the version it shares a number with.
//
// In text order the identity alone orders them, as Atlas lists them: 1, 10, 2,
// v1.
func sortAtlasRevisionChanges(changes []AtlasRevisionChange, textOrder bool) { //revive:disable-line:flag-parameter the order is the set's, decided once by its caller
	slices.SortStableFunc(changes, func(a, b AtlasRevisionChange) int {
		if a.Version != b.Version && !textOrder {
			return cmp.Compare(a.Version, b.Version)
		}
		return cmp.Compare(a.RevisionVersion, b.RevisionVersion)
	})
}

// revisionRemovedByAtlasSet reports whether a set removes this revision row.
//
// Above zero the question is ordering: a row is removed when its version is
// above the boundary and it is neither the boundary row nor a retired
// identity. Version 0 is not an ordering question. It names the state where no
// migration is applied, so every row that records one goes, including an
// identity that orders to zero itself -- an Atlas always-repeatable `R` whose
// file has left the directory resolves to version 0 and would otherwise sit
// above no boundary and below none.
//
// An Atlas metadata row is not a migration and is not touched at any version,
// which is the invariant the whole revision path keeps.
func (m *Migrator) revisionRemovedByAtlasSet(
	revision MigrationRevision,
	target *Migration,
	version int64,
	retired, exactRemoved []string,
) bool {
	if !m.revisionTableFormat.isAtlas() {
		return version == 0 || revision.Version > version
	}
	key := revision.RevisionVersion()
	if slices.Contains(exactRemoved, key) {
		return true
	}
	if m.isAtlasMetadataRevisionVersion(key) {
		return false
	}
	if version == 0 {
		return true
	}
	// In text order the rows above the boundary are named in exactRemoved.
	if m.setsInTextOrder() {
		return false
	}
	return revision.Version > version && !boundaryRowKept(target, key) && !slices.Contains(retired, key)
}

// isAtlasMetadataRevisionVersion is the Go reading of whichever predicate this
// migrator's read applied, which is not one predicate.
//
// Without an exact revision map the read is [atlasMetadataRowPredicate] and
// every dot-prefixed pseudo-version is Atlas bookkeeping. With one it is
// [atlasExactIdentityRowPredicateFor], which excludes `.atlas_cloud_identifier`
// alone, because a converted directory may map a dot identity to a real
// migration -- and the version expression then maps it to a number the delete
// compares. Reading the class in that mode would leave the row deleted and the
// summary silent about it.
func (m *Migrator) isAtlasMetadataRevisionVersion(revisionVersion string) bool {
	if m.hasAtlasRevisionVersionMap() {
		return revisionVersion == atlasCloudIdentifierVersion
	}
	return strings.HasPrefix(revisionVersion, ".")
}

// unnumberedRemovedAtlasRevisions names the rows a set removes that its numeric
// predicate cannot reach.
//
// A repeatable identity such as `3R` is NULL to that predicate, so `NULL > 0`
// leaves the row where it is, while the summary resolved the same identity to
// version 3 and reported it removed. Naming those rows in the delete's explicit
// list is what makes the two agree, and it is short by construction: only a
// repeatable and an Atlas metadata row have no number, and a metadata row is
// never reported removed, because it resolves to version 0 and no boundary is
// below that.
func (m *Migrator) unnumberedRemovedAtlasRevisions(
	existing []MigrationRevision,
	migrations []*Migration,
	version int64,
	retired, exactRemoved []string,
) []string {
	target := setBoundary(migrations)
	var keys []string
	for _, revision := range existing {
		key := revision.RevisionVersion()
		if !atlasVersionNumberIsNull(key) || slices.Contains(exactRemoved, key) {
			continue
		}
		if !m.revisionRemovedByAtlasSet(revision, target, version, retired, exactRemoved) {
			continue
		}
		keys = append(keys, key)
	}
	return keys
}

// setsInTextOrder reports whether a revision set orders versions as text,
// byte for byte, as Atlas does: under it 10 sorts between 1 and 2, and v1
// above every number. A caller selects it with
// [Migrator.WithAtlasStringLinearity], over an Atlas revision table of a
// directory no source tool's tokens order.
func (m *Migrator) setsInTextOrder() bool {
	return m.atlasStringLinearity && m.revisionTableFormat.isAtlas() && !m.hasAtlasRevisionVersionMap()
}

// setMigrations returns the migrations a revision set to version records as
// applied, the boundary last. In text order they are the migrations whose
// version sorts at or below the boundary's version as text; otherwise they are
// [Migrator.migrationsAtOrBelow].
func (m *Migrator) setMigrations(version int64) []*Migration {
	target := m.migrationByVersion(version)
	if !m.setsInTextOrder() || version == 0 || target == nil {
		return m.migrationsAtOrBelow(version)
	}
	bound := target.RevisionVersion()
	var out []*Migration
	for _, migration := range m.migrationProvider.Migrations() {
		if migration.RevisionVersion() <= bound {
			out = append(out, migration)
		}
	}
	slices.SortStableFunc(out, func(a, b *Migration) int { return strings.Compare(a.RevisionVersion(), b.RevisionVersion()) })
	return out
}

// textOrderRemoved names the rows a revision set in text order removes: every
// recorded migration whose version sorts above the boundary's version as text.
// Atlas metadata rows are never removed.
func (m *Migrator) textOrderRemoved(existing []MigrationRevision, target *Migration) []string {
	if !m.setsInTextOrder() || target == nil {
		return nil
	}
	var removed []string
	for _, revision := range existing {
		key := revision.RevisionVersion()
		if key > target.RevisionVersion() && !m.isAtlasMetadataRevisionVersion(key) {
			removed = append(removed, key)
		}
	}
	return removed
}

// setBoundary names the migration a `set` leaves as the new head: the last one
// at or below the requested version.
//
// It answers nil for version 0, and that is the whole of what makes zero work.
// Zero names the state where no migration is applied, so the boundary is below
// every migration in the directory, there is no head row to keep, and every
// revision is above it. Each caller below says what nil means where it reads
// it; none of them may index this slice directly, which is what indexing the
// last element of an empty selection would do.
func setBoundary(migrations []*Migration) *Migration {
	if len(migrations) == 0 {
		return nil
	}
	return migrations[len(migrations)-1]
}

// boundaryRowKept reports whether this revision version is the row the set
// leaves as the new head. A set to version 0 has no head, so nothing is kept
// and every revision above the boundary is reported removed.
func boundaryRowKept(target *Migration, key string) bool {
	return target != nil && key == target.RevisionVersion()
}

func (m *Migrator) unownedExactAtlasRevisionsAbove(
	existing []MigrationRevision,
	target *Migration,
) ([]string, error) {
	if !m.hasExactAtlasRevisionOrder() {
		return nil, nil
	}
	owned := make(map[string]struct{}, len(m.migrationProvider.Migrations()))
	for _, migration := range m.migrationProvider.Migrations() {
		owned[migration.RevisionVersion()] = struct{}{}
	}
	removed := make(map[string]struct{})
	for _, revision := range existing {
		key := revision.RevisionVersion()
		_, isOwned := owned[key]
		if isOwned {
			continue
		}
		if target == nil {
			// The boundary is below every migration, so every unowned
			// revision is above it and no comparator is needed to say so.
			removed[key] = struct{}{}
			continue
		}
		if m.atlasRevisionCompare == nil {
			return nil, retiredAtlasRevisionOrderError(key, target.RevisionVersion())
		}
		order, ok := m.atlasRevisionCompare(
			AtlasRevisionOrderIdentity{
				RevisionVersion: key,
				AtlasType:       revision.AtlasType,
				OperatorVersion: revision.OperatorVersion,
			},
			AtlasRevisionOrderIdentity{
				RevisionVersion: target.RevisionVersion(),
				AtlasType:       target.revisionType(),
				OperatorVersion: target.atlasOperatorVersion(),
				Repeatable:      target.isAtlasRepeatable(),
			},
		)
		if !ok {
			return nil, retiredAtlasRevisionOrderError(key, target.RevisionVersion())
		}
		if order > 0 {
			removed[key] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(removed)), nil
}

func retiredAtlasRevisionOrderError(revision, target string) error {
	return fmt.Errorf(
		"cannot set Atlas revision: source order between retired exact identity %q and target %q is ambiguous",
		revision,
		target,
	)
}

func (m *Migrator) retiredAtlasRevisionVersions() []string {
	source, ok := m.migrationProvider.(interface {
		atlasRevisionVersionMap() map[int64]string
	})
	if !ok {
		return nil
	}
	owned := make(map[string]struct{})
	for _, migration := range m.migrationProvider.Migrations() {
		if migration.atlasRevisionVersionMapped {
			owned[migration.RevisionVersion()] = struct{}{}
		}
	}
	retired := make(map[string]struct{})
	for _, revision := range source.atlasRevisionVersionMap() {
		if _, exists := owned[revision]; !exists {
			retired[revision] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(retired))
}

type setRevisionIndex struct {
	byVersion map[int64]MigrationRevision
	byExact   map[string]MigrationRevision
}

func newSetRevisionIndex(revisions []MigrationRevision) setRevisionIndex {
	index := setRevisionIndex{
		byVersion: make(map[int64]MigrationRevision, len(revisions)),
		byExact:   make(map[string]MigrationRevision, len(revisions)),
	}
	for _, revision := range revisions {
		index.byVersion[revision.Version] = revision
		index.byExact[revision.RevisionVersion()] = revision
	}
	return index
}

func (i setRevisionIndex) find(migration *Migration) (MigrationRevision, bool) {
	if migration.atlasRevisionVersionMapped {
		revision, ok := i.byExact[migration.RevisionVersion()]
		return revision, ok
	}
	revision, ok := i.byVersion[migration.Version]
	return revision, ok
}

func (m *Migrator) writeAtlasSetRevisionRows(
	ctx context.Context,
	tx *sql.Tx,
	existing []MigrationRevision,
	migrations []*Migration,
	version int64,
	exactRemoved []string,
) error {
	target := setBoundary(migrations)
	deleteSQL, deleteArgs := m.deleteAtlasSetRevisionsAbove(
		m.retiredAtlasRevisionVersions(),
		exactRemoved,
		version,
		target,
	)
	if _, err := tx.ExecContext(
		ctx,
		sqlutil.Rebind(m.conn.Info().Dialect, deleteSQL),
		deleteArgs...,
	); err != nil {
		return fmt.Errorf("failed to remove Atlas revisions above %d: %w", m.versionText(version), err)
	}

	revisions := newSetRevisionIndex(existing)

	insertSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.insertAtlasRevisionSQL())
	setAppliedSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.setAtlasRevisionAppliedSQL())
	for _, migration := range migrations {
		revision, exists := revisions.find(migration)
		if exists && revision.State == RevisionStateApplied {
			continue
		}
		if exists {
			revisionType := migration.manuallySetRevisionType()
			if _, err := tx.ExecContext(
				ctx,
				setAppliedSQL,
				revisionType.sqlArg(),
				migrationRevisionHash(migration),
				m.nullableText(setOperatorVersion(migration, revision.OperatorVersion)),
				revision.RevisionVersion(),
			); err != nil {
				return fmt.Errorf("failed to mark dirty Atlas revision %d applied: %w", m.versionText(revision.Version), err)
			}
			continue
		}
		if err := m.writeAtlasManuallySetMigrationRow(ctx, tx, insertSQL, migration); err != nil {
			return err
		}
	}
	return nil
}

// setOperatorVersion returns the operator a set leaves on an existing Atlas
// row that recorded one. It keeps the operator of an up attempt, and replaces
// the marker of a rollback, which would keep the row dirty.
func setOperatorVersion(migration *Migration, recorded string) string {
	if atlasRevisionDirection(recorded) == MigrationDirectionDown {
		return migration.atlasOperatorVersion()
	}
	return recorded
}

// writePtahSetRevisionRows is the ptah-layout counterpart of
// writeAtlasSetRevisionRows: rows above version are removed, dirty rows at or
// below version are marked applied, and missing rows are inserted as applied.
func (m *Migrator) writePtahSetRevisionRows(
	ctx context.Context,
	tx *sql.Tx,
	existing []MigrationRevision,
	migrations []*Migration,
	version int64,
) error {
	deleteSQL := m.deleteRevisionsAboveSQL()
	deleteArgs := []any{m.revisionVersionArg(version)}
	if version == 0 {
		deleteSQL = fmt.Sprintf("DELETE FROM %s", m.qualifiedMigrationsTable())
		deleteArgs = nil
	}
	if _, err := tx.ExecContext(ctx, sqlutil.Rebind(m.conn.Info().Dialect, deleteSQL), deleteArgs...); err != nil {
		return fmt.Errorf("failed to remove revisions above %d: %w", m.versionText(version), err)
	}

	revisionsByVersion := make(map[int64]MigrationRevision, len(existing))
	for _, revision := range existing {
		revisionsByVersion[revision.Version] = revision
	}

	insertSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.beginMigrationSQL())
	updateSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.setPtahRevisionAppliedSQL())
	for _, migration := range migrations {
		revision, exists := revisionsByVersion[migration.Version]
		if exists && revision.State == RevisionStateApplied {
			continue
		}
		if exists {
			if _, err := tx.ExecContext(
				ctx,
				updateSQL,
				RevisionStateApplied,
				migrationRevisionHash(migration),
				revision.Version,
			); err != nil {
				return fmt.Errorf("failed to mark dirty revision %d applied: %w", m.versionText(revision.Version), err)
			}
			continue
		}
		total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
		if _, err := tx.ExecContext(
			ctx,
			insertSQL,
			migration.Version,
			migration.Description,
			nativeRevisionTimestamp(time.Now()),
			RevisionStateApplied,
			total,
			total,
			m.nullableText(""),
			m.nullableText(""),
			0,
			migrationRevisionHash(migration),
		); err != nil {
			return fmt.Errorf("failed to record manually set revision %d: %w", m.versionText(migration.Version), err)
		}
	}
	return nil
}

// setPtahRevisionAppliedSQL marks one ptah-layout revision row applied while
// keeping its recorded error diagnostics, as [Migrator.setAtlasRevisionAppliedSQL]
// does in the Atlas layout.
func (m *Migrator) setPtahRevisionAppliedSQL() string {
	return fmt.Sprintf(
		`UPDATE %s SET state = ?, applied = total, checksum = ? WHERE version = ?`,
		m.qualifiedMigrationsTable(),
	)
}

// RepairMigration clears dirty migration metadata after an operator has fixed
// the database manually, or resumes the migration from a specific statement.
// It holds the configured migration advisory lock across revision inspection,
// resumed SQL, safety checks, and the final metadata write.
//
// The revision's recorded direction decides which body --resume-from runs and
// what a finished resume leaves behind. A row an up migration left dirty
// resumes the up body and is then recorded applied; a row a rollback left
// dirty resumes the down body and the revision is deleted, because a completed
// rollback means the migration is no longer applied.
//
// On PostgreSQL the revision is not recorded while an index the migration
// creates is still unusable -- the residue a failed CREATE INDEX CONCURRENTLY
// leaves behind. The repair is refused instead, so an unenforced constraint
// cannot be signed off as applied. Force does not relax this refusal: it
// relaxes a condition on the revision row, and an unusable index is a fact
// about the database. Rebuild it with REINDEX INDEX CONCURRENTLY first.
func (m *Migrator) RepairMigration(ctx context.Context, opts RepairMigrationOptions) error {
	if opts.Version <= 0 {
		return fmt.Errorf("repair version must be greater than zero")
	}
	return m.withMigrationLock(ctx, "repair migration", func(ctx context.Context) error {
		return m.repairMigrationLocked(ctx, opts)
	})
}

func (m *Migrator) repairMigrationLocked(ctx context.Context, opts RepairMigrationOptions) error {
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	migration := m.migrationByVersion(opts.Version)
	if migration == nil {
		return fmt.Errorf("migration %d not found", m.versionText(opts.Version))
	}
	revision, err := m.getMigrationRevision(ctx, migration)
	if err != nil {
		return err
	}
	if revision == nil && !opts.Force {
		return fmt.Errorf("migration %d has no revision row; rerun with --force to mark it applied", m.versionText(opts.Version))
	}
	if revision != nil && !revision.Dirty && !opts.Force {
		return fmt.Errorf("migration %s is not dirty; rerun with --force to rewrite it", m.VersionLabel(opts.Version))
	}
	direction := repairMigrationDirection(revision)
	own, err := m.validateRepairMigrationSQL(migration, revision, opts, direction)
	if err != nil {
		return err
	}
	return m.logRepair(ctx, migration, revision, opts, func() error {
		if direction == MigrationDirectionDown {
			return m.repairRolledBackMigration(ctx, migration, revision, opts, own)
		}
		return m.repairUpMigration(ctx, migration, revision, opts, own)
	})
}

func repairMigrationDirection(revision *MigrationRevision) MigrationDirection {
	if revision != nil && revision.Direction == MigrationDirectionDown {
		return MigrationDirectionDown
	}
	return MigrationDirectionUp
}

// validateRepairMigrationSQL refuses a repair that would read or run the body
// of direction in a way the body cannot be run, and returns how the body runs
// its own transactions, which a repair over committed progress reads the
// committed statements by.
//
// A repair that runs no statement of the body and reads none of its committed
// statements reads nothing, and is not refused here. Every other repair reads
// the body one statement at a time, outside any transaction, the way a resume
// runs it, unless the migrator was loaded with [WithOwnTransactions] and the
// body opens its own transactions. Such a body is read with those
// transactions, and only a resume is refused, because it would run the rest of
// the body outside them.
func (m *Migrator) validateRepairMigrationSQL(
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	direction MigrationDirection,
) (ownTransactionRun, error) {
	txMode, err := m.resolveRepairMigrationTxMode(migration, direction)
	if err != nil {
		return ownTransactionRun{}, err
	}
	committedProgress := revision != nil && revision.Dirty && revision.Applied > 0
	readsBody := opts.ResumeFrom > 0 || txMode == MigrationTxModeNone || committedProgress
	own, err := m.ownTransactionMode(migration, txMode, direction)
	if !readsBody {
		// What is wrong with the body does not stop a repair that reads none of
		// it. A refusal still has to say whether the body can be resumed.
		return own, nil
	}
	if err != nil {
		return ownTransactionRun{}, fmt.Errorf("migration %d cannot be repaired safely: %w", m.versionText(migration.Version), err)
	}
	if !own.blocks.Empty() {
		if opts.ResumeFrom > 0 {
			return ownTransactionRun{}, ownTransactionsResumeError(migration, revision, direction, m.recoverySelection())
		}
		return own, nil
	}
	if err := m.validateNoTransactionSQL(migration, direction); err != nil {
		return ownTransactionRun{}, m.unwrappedRepairError(migration, direction, err)
	}
	return own, nil
}

// revisionProvesNothingRan reports whether this dirty revision is evidence that
// no statement of the migration reached the database, rather than evidence only
// that none was recorded.
//
// Applied is zero, the run was an up run, and the outcome of no statement is
// in doubt. That is proof on every engine. A file's transaction takes back
// everything it held. Where a server commits schema statements inside one, as
// the MySQL family does, a witness in the row counts what stayed. Outside a
// transaction, which is how every file runs where the engine has none to give
// ([Migrator.effectiveTxMode]), each statement or query unit is marked in
// flight before it runs and counted after, so a body that ran leaves a mark or
// a count. The exception is a first statement that can commit a part of its
// work before it fails ([Migrator.RevisionMayHaveCommittedPart]).
func (m *Migrator) revisionProvesNothingRan(revision *MigrationRevision) bool {
	return revision != nil && revision.Dirty && isZeroProgressUpFailure(*revision) &&
		!m.RevisionMayHaveCommittedPart(*revision)
}

func (m *Migrator) repairUpMigration(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	own ownTransactionRun,
) error {
	if opts.ResumeFrom > 0 {
		return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
			if err := scoped.resumeUpMigrationFrom(ctx, migration, revision, opts); err != nil {
				return err
			}
			if err := scoped.refuseRepairOverUnsafeIndex(ctx, migration); err != nil {
				return err
			}
			return scoped.forceAppliedMigration(ctx, migration)
		})
	}
	if revision != nil && revision.Dirty && revision.Applied == revision.Total && revision.Total > 0 {
		return m.repairCompletedUpMigration(ctx, migration, revision, opts, own)
	}
	// What is left here would be recorded applied without running. Require an
	// explicit force for an incomplete body, after the operator has reconciled
	// its SQL by hand.
	if m.revisionProvesNothingRan(revision) && !opts.Force {
		return &RepairNothingAppliedError{Version: migration.Version, versionLabel: m.versionText(migration.Version).label}
	}
	if revision != nil && revision.Dirty && revision.Applied < revision.Total && !opts.Force {
		if resumesUnknownUnit(migration, revision) {
			return unknownUnitRepairError(migration, revision)
		}
		if revision.StatementOutcomeUnknown() {
			return unknownOutcomeRepairError(migration, revision, own)
		}
		if m.RevisionMayHaveCommittedPart(*revision) {
			return partlyCommittedRepairError(migration, revision, own)
		}
		if !own.blocks.Empty() {
			return ownTransactionsUpRepairError(migration, revision)
		}
		return fmt.Errorf(
			"migration %d recorded %d of %d applied statements; repair without --resume-from would mark the rest applied without running them: rerun with --resume-from %d to run the rest, or with --force only after running them yourself",
			m.versionText(migration.Version),
			revision.Applied,
			revision.Total,
			revision.Applied+1,
		)
	}
	if err := m.refuseRepairOverUnsafeIndex(ctx, migration); err != nil {
		return err
	}
	return m.forceAppliedMigration(ctx, migration)
}

func (m *Migrator) resolveRepairMigrationTxMode(
	migration *Migration,
	direction MigrationDirection,
) (MigrationTxMode, error) {
	if direction == MigrationDirectionDown {
		return m.resolveDownMigrationTxMode(migration)
	}
	return m.resolveUpMigrationTxMode(migration)
}

// repairCompletedUpMigration records applied a migration whose every statement
// committed. Where the index guard has to read what the body left, the session
// the committed statements left is restored first, read the way the body runs
// its own transactions (own), as a retry restores it.
func (m *Migrator) repairCompletedUpMigration(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	own ownTransactionRun,
) error {
	err := m.verifyCommittedPrefix(*revision, migration, MigrationDirectionUp, "finalize the migration")
	if err := settleUnprovenPrefix(err, opts, completedFlags); err != nil {
		return err
	}
	if !m.needsPostgresIndexPostcheck(migration, MigrationDirectionUp) {
		return m.forceAppliedMigration(ctx, migration)
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		if err := scoped.restoreSessionPrefix(
			ctx,
			migration,
			MigrationDirectionUp,
			revision.Total+1,
			revision.Total,
			own,
		); err != nil {
			return err
		}
		if err := scoped.refuseRepairOverUnsafeIndex(ctx, migration); err != nil {
			return err
		}
		return scoped.forceAppliedMigration(ctx, migration)
	})
}

func (m *Migrator) resumeUpMigrationFrom(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
) error {
	flags := ""
	if revision != nil {
		flags = upRepairFlags("--force ", *revision, ownTransactionRun{})
		if err := refuseUnknownStatementOutcomeResume(migration, revision, opts, flags); err != nil {
			return err
		}
	}
	if err := m.refuseUpResumeOverRecordedRollback(migration, revision, opts); err != nil {
		return err
	}
	if revision != nil {
		err := m.verifyCommittedPrefix(*revision, migration, MigrationDirectionUp, "resume the migration")
		if err := settleUnprovenPrefix(err, opts, flags); err != nil {
			return err
		}
	}
	return m.resumeMigrationDirectionOnSession(ctx, migration, revision, opts.ResumeFrom, MigrationDirectionUp)
}

// refuseUnknownStatementOutcomeResume refuses a --resume-from over a revision
// whose last statement has an unknown outcome. Resuming would either repeat SQL
// that already committed or skip SQL that never ran, and the row cannot say
// which. The operator who looked at the database can, and says so with --force
// beside the statement to resume from. A unit of a native format is resumed
// from itself; see [resumesUnknownUnit]. A transaction whose rollback may have left
// some statements in place is resumed, by force, from its first statement alone:
// an operator can find that nothing stayed, and no other statement is a place to
// go on from. flags words the flags of the repairs that end the row.
func refuseUnknownStatementOutcomeResume(
	migration *Migration, revision *MigrationRevision, opts RepairMigrationOptions, flags string,
) error {
	if !revision.StatementOutcomeUnknown() {
		return nil
	}
	if resumesUnknownUnit(migration, revision) {
		return refuseResumeAwayFromUnknownUnit(migration, revision, opts.ResumeFrom)
	}
	if opts.Force && (opts.ResumeFrom == 1 || !revision.RollbackLeftUnknown()) {
		return nil
	}
	if revision.RollbackLeftUnknown() {
		return fmt.Errorf(
			"migration %d stopped and the rollback of its transaction may have left some statements in place; "+
				"inspect the database, then rerun with --force --resume-from 1 if nothing of the migration stayed, or "+
				"omit --resume-from, because no other statement is the place to resume from",
			migration.versionText(),
		)
	}
	if revision.LacksFailureNote() {
		return fmt.Errorf(
			"migration %d has an unknown outcome for the statement %q, so a resume could repeat it or skip it; "+
				"inspect the database, then rerun with %s", migration.versionText(), revision.ErrorStatement, flags)
	}
	return fmt.Errorf(
		"migration %d has an unknown outcome for statement %d of %d, %q, so a resume could repeat it or skip it; "+
			"inspect the database, then rerun with %s",
		migration.versionText(), revision.Applied+1, revision.Total, revision.ErrorStatement, flags,
	)
}

// unknownOutcomeRepairError refuses to record applied, with neither --force nor
// a statement to resume from, a file that stopped in a statement of unknown
// outcome, or whose transaction may have left some statements in place.
func unknownOutcomeRepairError(migration *Migration, revision *MigrationRevision, own ownTransactionRun) error {
	if revision.RollbackLeftUnknown() {
		return fmt.Errorf(
			"migration %d stopped and the rollback of its transaction may have left some statements in place; "+
				"repair would record unverified SQL as applied without running it: inspect the database, then rerun with "+
				"--force --resume-from 1 if nothing of the migration stayed, or with --force alone once you have finished "+
				"the migration yourself",
			migration.versionText(),
		)
	}
	statement := fmt.Sprintf("statement %d of %d", revision.Applied+1, revision.Total)
	if revision.LacksFailureNote() {
		statement = "the statement that failed"
	}
	return fmt.Errorf(
		"migration %d has an unknown outcome for %s; repair without --resume-from would record "+
			"unverified SQL as applied without running it: inspect the database, then rerun with %s",
		migration.versionText(), statement, upRepairFlags("--force ", *revision, own),
	)
}

func (m *Migrator) migrationByVersion(version int64) *Migration {
	for _, migration := range m.migrationProvider.Migrations() {
		if migration.Version == version {
			return migration
		}
	}
	return nil
}

// resumeMigrationDirectionOnSession runs the statements of direction's body
// from resumeFrom to the end. revision is the row the repair read, and nil
// where the revision table has none, which only a forced repair resumes over.
// The row is then inserted before the first statement runs, with the
// statements before it counted as applied, so that a resume that stops leaves
// the record a run leaves.
func (m *Migrator) resumeMigrationDirectionOnSession(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	resumeFrom int,
	direction MigrationDirection,
) error {
	// A body a run would refuse before its first statement is refused here
	// too, before the resumed statements run: the split below counts the
	// statements of a body it cannot split, but never runs them correctly.
	if err := m.refuseUnsplittableMigrations(ctx, []*Migration{migration}, direction); err != nil {
		return err
	}
	if err := m.refuseUnsplitBody(migration, direction, MigrationTxModeNone); err != nil {
		return err
	}
	// A resume runs the body as a run does, one statement at a time outside a
	// transaction, so the run's validator reads the whole body before the
	// first statement: the committed prefix replays the session state it set.
	if err := m.refuseWhatTheValidatorRefuses(migration, direction, ownTransactionRun{}); err != nil {
		return err
	}
	executionConn := m.noTransactionConnection()
	statements := grammarFor(executionConn).statements(migration.body(direction))
	if resumeFrom < 1 || resumeFrom > len(statements) {
		return fmt.Errorf("resume-from must be between 1 and %d", len(statements))
	}
	timeouts, err := m.effectiveTimeouts(migration, direction)
	if err != nil {
		return err
	}
	boundedCtx, restoreTimeouts, err := m.applySessionTimeouts(ctx, migration, timeouts)
	if err != nil {
		return err
	}
	if revision == nil {
		plan := upRetryPlan{readNoRow: true, resumeFrom: resumeFrom}
		if err := m.beginMigrationRevisionOn(ctx, m.conn, migration, time.Now(), plan); err != nil {
			err = fmt.Errorf("failed to record the resumed migration %d: %w", m.versionText(migration.Version), err)
			return m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
		}
	}
	ran := 0
	if revision != nil {
		ran = revision.Applied
	}
	resume := func(ctx context.Context, _ sensitivesql.Marks) error {
		return m.resumeStatementsOnSession(ctx, migration, statements, resumeFrom, ran, direction)
	}
	if err := hidingSensitive(boundedCtx, m.connectionDialect(), migration.body(direction).Text, resume); err != nil {
		return m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
	}
	return m.restoreTimeouts(ctx, migration.Version, restoreTimeouts)
}

// resumeStatementsOnSession runs a migration's statements from resumeFrom on,
// each outside a transaction, after replaying the session state the committed
// prefix set, of which a run finished the first ran statements.
func (m *Migrator) resumeStatementsOnSession(
	ctx context.Context,
	migration *Migration,
	statements []string,
	resumeFrom, ran int,
	direction MigrationDirection,
) error {
	if err := m.restoreSessionPrefix(ctx, migration, direction, resumeFrom, ran, ownTransactionRun{}); err != nil {
		return err
	}
	startedAt := time.Now()
	ledger := m.newStatementLedger(migration, startedAt, direction)
	return ledger.close(ctx, m.runResumedStatements(ctx, ledger, migration, statements, resumeFrom, startedAt, direction))
}

// runResumedStatements runs statements from resumeFrom on and records each in
// ledger.
func (m *Migrator) runResumedStatements(
	ctx context.Context,
	ledger *statementLedger,
	migration *Migration,
	statements []string,
	resumeFrom int,
	startedAt time.Time,
	direction MigrationDirection,
) error {
	executionConn := m.noTransactionConnection()
	operation := "migration"
	if direction == MigrationDirectionDown {
		operation = "rollback"
	}
	for i := resumeFrom - 1; i < len(statements); i++ {
		stmt := strings.TrimSpace(statements[i])
		if stmt == "" {
			continue
		}
		event := StatementEvent{Statement: stmt, Index: i + 1, Total: len(statements)}
		if err := migrationLockLost(ctx); err != nil {
			return err
		}
		if !m.conn.Writer().IsDryRun() && m.grammar().commitsWithCheckpoint(migration.body(direction), event.Index) {
			if err := ledger.settle(ctx); err != nil {
				return fmt.Errorf("failed to record resumed %s %d: %w", operation, m.versionText(migration.Version), err)
			}
			if err := m.commitDataQuery(ctx, migration, startedAt, event, direction); err != nil {
				return m.failResumedMigrationDirection(ctx, migration, startedAt, err, event, direction)
			}
			continue
		}
		if err := ledger.before(ctx, event); err != nil {
			return fmt.Errorf("failed to record resumed %s %d at statement %d: %w", operation, m.versionText(migration.Version), event.Index, err)
		}
		if err := m.executeResumedStatement(ctx, executionConn, migration, direction, event); err != nil {
			return m.failResumedMigrationDirection(ctx, migration, startedAt, markedResumeFailure(ctx, executionConn, event.Statement, err), event, direction)
		}
		if err := ledger.after(ctx, event); err != nil {
			return fmt.Errorf("failed to record resumed %s %d at statement %d: %w", operation, m.versionText(migration.Version), event.Index, err)
		}
		if migration.nativeFormat != "" {
			continue
		}
		if err := m.observePostgresIndexStatement(ctx, executionConn, stmt); err != nil {
			return fmt.Errorf("failed to observe resumed %s %d at statement %d: %w", operation, m.versionText(migration.Version), event.Index, err)
		}
	}
	return nil
}

// executeResumedStatement runs event's statement of a resumed body, or, for a
// body of a native migration format, the unit the provider split at its
// position.
func (m *Migrator) executeResumedStatement(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	direction MigrationDirection,
	event StatementEvent,
) error {
	if migration.nativeFormat == "" {
		return executeSQLOn(ctx, conn, event.Statement)
	}
	units, err := grammarFor(conn).split(migration.body(direction))
	if err != nil {
		return err
	}
	return executeNativeOn(ctx, conn, units[event.Index-1].native)
}

func (m *Migrator) failResumedMigrationDirection(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	failure error,
	event StatementEvent,
	direction MigrationDirection,
) error {
	marks := m.marksOf(migration, direction)
	execErr := sentStatementError(fmt.Errorf("failed to execute SQL statement: %w", marks.Error(failure)), event.Statement, event.Index, event.Total)
	if migration.nativeFormat != "" {
		execErr = sentStatementError(fmt.Errorf("failed to execute migration unit: %w", failure), event.Statement, event.Index, event.Total)
		execErr.unit = true
	}
	execErr.hide(marks)
	if direction == MigrationDirectionDown {
		return m.failRollbackWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			execErr,
			fmt.Sprintf("failed to resume rollback of migration %d", m.versionText(migration.Version)),
			MigrationTxModeNone,
		)
	}
	return m.failMigrationWithDirtyStateWithMode(
		ctx,
		migration,
		startedAt,
		execErr,
		fmt.Sprintf("failed to resume migration %d", m.versionText(migration.Version)),
		MigrationTxModeNone,
		MigrationDirectionUp,
	)
}

func migrationSQLForDirection(migration *Migration, direction MigrationDirection) string {
	if direction == MigrationDirectionDown {
		return migration.DownSQL
	}
	return migration.UpSQL
}

func (m *Migrator) dirtyRevisionChecksum(
	migration *Migration,
	direction MigrationDirection,
	applied int,
) string {
	body := migration.body(direction)
	if hashes := m.prefixHashes(body, applied); hashes != nil {
		return nativeDirtyChecksumPrefix + hashes[applied-1]
	}
	if direction == MigrationDirectionDown {
		return migrationChecksum(body.Text)
	}
	return migrationRevisionHash(migration)
}

func atlasOperatorVersionForMigration(migration *Migration, direction MigrationDirection) string {
	if direction == MigrationDirectionDown {
		return ptahDownOperatorVersion
	}
	return migration.atlasOperatorVersion()
}

func (m *Migration) atlasOperatorVersion() string {
	if m.atlasRevisionVersionMapped {
		return revisiontable.SourceIdentityOperatorVersion
	}
	return ptahOperatorVersion
}

// forceAppliedMigration records migration applied, whatever its row says now.
//
// The write is one statement on every engine: an upsert where the engine has
// one, and otherwise an update of the row there is or the insert of one there
// is not. The row it replaces is the only record of statements that ran, so
// no step of the write may leave the table without it. It does not stop on a
// cancellation, because the body may have run by now.
func (m *Migrator) forceAppliedMigration(ctx context.Context, migration *Migration) error {
	ctx, cancel := durableRevisionWriteContext(ctx)
	defer cancel()
	if handled, err := m.forceAppliedProviderRevision(ctx, migration); handled {
		return err
	}
	if !m.forceAppliedReplacesRow() {
		revision, err := m.getMigrationRevision(ctx, migration)
		if err != nil {
			return err
		}
		if revision != nil {
			return m.forceAppliedExistingRow(ctx, migration)
		}
	}
	if m.revisionTableFormat.isAtlas() {
		return m.forceAppliedAtlasMigration(ctx, migration)
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.forceAppliedMigrationSQL())
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		migration.Version,
		migration.Description,
		nativeRevisionTimestamp(time.Now()),
		RevisionStateApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		0,
		migrationRevisionHash(migration),
	)
}

func (m *Migrator) forceAppliedAtlasMigration(ctx context.Context, migration *Migration) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.forceAppliedMigrationSQL())
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		migration.RevisionVersion(),
		migration.atlasFilenameDescription(),
		migration.revisionType().sqlArg(),
		total,
		total,
		m.atlasRevisionTimestamp(time.Now()),
		int64(0),
		migrationRevisionHash(migration),
		m.atlasNullJSONValue(),
		migration.atlasOperatorVersion(),
	)
}

func (m *Migrator) writeAtlasManuallySetMigrationRow(
	ctx context.Context,
	tx *sql.Tx,
	query string,
	migration *Migration,
) error {
	if _, err := tx.ExecContext(
		ctx,
		query,
		migration.RevisionVersion(),
		migration.atlasFilenameDescription(),
		migration.manuallySetRevisionType().sqlArg(),
		0,
		0,
		m.atlasRevisionTimestamp(time.Now()),
		int64(0),
		migrationRevisionHash(migration),
		m.atlasNullJSONValue(),
		migration.atlasOperatorVersion(),
	); err != nil {
		return fmt.Errorf("failed to record manually set Atlas revision %d: %w", m.versionText(migration.Version), err)
	}
	return nil
}

// nativeRevisionTimestamp is the instant a native revision row records, in
// UTC as the Atlas and provider-owned histories already record theirs. The
// column has no zone on PostgreSQL, so a driver that binds the wall clock
// stored the writer's local time, and every reader took it as UTC.
func nativeRevisionTimestamp(at time.Time) time.Time {
	return at.UTC().Round(0)
}

// atlasRevisionTimestamp is the executed_at value an Atlas revision row binds.
//
// Where the engine keeps the column as text, the row records the writer's
// local time with its offset, in the layout the pinned community binary v1.3.0
// writes and reads back unchanged: run under TZ=Asia/Tokyo it stores
// `2026-11-18 14:59:32.08399+09:00`, and `migrate status` prints that offset
// whatever zone the reader runs in. Elsewhere the column holds an instant and
// UTC is bound, so no driver can store the wall clock of another zone.
func (m *Migrator) atlasRevisionTimestamp(at time.Time) any {
	if m.revisionTable().TimeAsText {
		return at.Round(0).Format(atlasRevisionTimeLayout)
	}
	return at.UTC().Round(0)
}

func (m *Migrator) atlasNullJSONValue() any {
	return m.atlasJSONValue(atlasNullJSON)
}

// atlasJSONValue binds one JSON document the way the column that holds it was
// declared: a plain string where the column is text, and a []byte JSON
// document everywhere the engine has a real JSON type.
func (m *Migrator) atlasJSONValue(document string) any {
	if m.revisionTable().JSONAsText {
		return document
	}
	return []byte(document)
}

// forceAppliedExistingRow is [Migrator.forceAppliedMigration] for a row the
// revision table holds: it updates the row in place.
func (m *Migrator) forceAppliedExistingRow(ctx context.Context, migration *Migration) error {
	if m.revisionTableFormat.isAtlas() {
		return m.forceAppliedExistingAtlasRow(ctx, migration)
	}
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.forceAppliedPtahUpdateSQL())
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		migration.Description,
		nativeRevisionTimestamp(time.Now()),
		RevisionStateApplied,
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		0,
		migrationRevisionHash(migration),
		migration.Version,
	)
}

func (m *Migrator) forceAppliedExistingAtlasRow(ctx context.Context, migration *Migration) error {
	query := sqlutil.Rebind(m.conn.Info().Dialect, m.forceAppliedAtlasUpdateSQL())
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	return executeSQLOn(
		ctx,
		m.conn,
		query,
		migration.atlasFilenameDescription(),
		migration.revisionType().sqlArg(),
		total,
		total,
		m.atlasRevisionTimestamp(time.Now()),
		int64(0),
		migrationRevisionHash(migration),
		m.atlasNullJSONValue(),
		migration.atlasOperatorVersion(),
		migration.RevisionVersion(),
	)
}

func (m *Migrator) revisionVersionArg(version int64) any {
	if m.revisionTableFormat.isAtlas() {
		return strconv.FormatInt(version, 10)
	}
	return version
}

func (m *Migrator) migrationRevisionVersionArg(migration *Migration) any {
	if m.revisionTableFormat.isAtlas() {
		return migration.RevisionVersion()
	}
	return migration.Version
}

// SetRevisionIfRecorded moves the history boundary only if at least one
// revision exists. The history check and update share the migration lock.
// The boolean reports whether the history contained any revision.
func (m *Migrator) SetRevisionIfRecorded(ctx context.Context, version int64) (AtlasRevisionSetResult, bool, error) {
	var result AtlasRevisionSetResult
	var recorded bool
	err := m.withMigrationLock(ctx, "set Atlas revision", func(ctx context.Context) error {
		if err := m.Initialize(ctx); err != nil {
			return err
		}
		revisions, err := m.GetRevisions(ctx)
		if err != nil {
			return err
		}
		for _, revision := range revisions {
			if !m.revisionTableFormat.isAtlas() || !m.isAtlasMetadataRevisionVersion(revision.RevisionVersion()) {
				recorded = true
				break
			}
		}
		if !recorded {
			return nil
		}
		result, err = m.setRevisionLocked(ctx, version)
		if err == nil {
			m.logRevisionSet(ctx, result)
		}
		return err
	})
	if err == nil && result.CurrentVersion != 0 {
		result.CurrentRevisionVersion = m.VersionLabel(result.CurrentVersion)
	}
	return result, recorded, err
}
