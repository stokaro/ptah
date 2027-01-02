// Package seeder applies environment-scoped SQL seed files and records which
// files have already run.
//
// A seed file is named NNN_description.env.sql. The env segment names the
// environment the file belongs to, and env "all" runs in every environment.
// Applied seeds are recorded by path together with a SHA-256 checksum in a
// schema_seeds table the seeder creates in the target database, or in the
// ledger of an engine whose seed service keeps its own, as an executable
// provider's does, so a re-run skips every recorded file and refuses one whose
// bytes changed with a [ChecksumMismatchError] rather than reporting it
// skipped. Protected
// environments ("prod" and "production" unless [Options.ProtectedEnvs] says
// otherwise) and protected tables refuse a run unless [Options.AllowProd] is
// set.
//
// [Discover], [Select] and [Apply] form the pipeline; [Apply] runs all three
// against a live [dbschema.DatabaseConnection].
package seeder

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/dataext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/projectedvolume"
	"ptah.run/internal/protectedtable"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/servercode"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/internal/tableref"
	"ptah.run/internal/txcontrol"
)

const (
	allEnv = "all"
	// trackerName is the ledger every reader leaves out, so a plan never
	// drops it; see revisiontable.Seeds.
	trackerName = revisiontable.Seeds
)

var seedFilenameRE = regexp.MustCompile(`^([0-9]+)_(.+)\.([A-Za-z0-9_-]+)\.sql$`)

// SeedFile is one discovered seed SQL file.
type SeedFile struct {
	// Path is the file's path relative to the discovered filesystem's root,
	// which is the identity the tracker records.
	Path string
	// Filename is the base name, NNN_description.env.sql.
	Filename string
	// Version is the leading NNN parsed as a number, so 005 sorts before 010.
	Version int
	// Description is the middle segment of the filename.
	Description string
	// Env is the filename's env segment, lowercased.
	Env string
	// Checksum is the hex SHA-256 of the file's bytes.
	Checksum string
}

// Options controls seed execution.
type Options struct {
	// Env is the environment to seed and is required. It is lowercased and
	// trimmed, then matched against each seed file's env segment.
	Env string
	// ProtectedEnvs lists environments that refuse a run unless AllowProd is
	// set. Empty means [DefaultProtectedEnvs].
	ProtectedEnvs []string
	// ProtectedTables marks the target database as off limits by content: when
	// any listed table exists there (matched case-insensitively), [Apply]
	// refuses the run unless AllowProd is set.
	ProtectedTables []string
	// Force re-applies a seed the tracker already records, and is also the
	// answer to a [ChecksumMismatchError]: it re-runs the edited file and
	// records the new checksum.
	Force bool
	// Idempotent tolerates duplicate-key conflicts: a file whose statements hit
	// one (see [IsConflictError]) is rolled back as a unit and the run
	// continues, with the seed still recorded as applied. Any other failure
	// still fails the run. [Apply] refuses the option on ClickHouse, which has
	// no transaction to roll back to. YDB has no savepoint, and a conflict ends
	// the transaction it ran in; there the whole transaction is rolled back and
	// the seed is recorded in a transaction of its own.
	Idempotent bool
	// AllowProd disables both protections: the protected-environment refusal
	// and the protected-tables probe.
	AllowProd bool
}

// ChecksumMismatchError reports that a seed file changed after it was applied.
//
// A seed is recorded by path, and re-running the command skips every path the
// tracker already holds. Without the checksum being read back, an edited seed
// file is indistinguishable from an unedited one: the run reports it skipped,
// leaves the database holding whatever the old file wrote, and says nothing --
// output identical to the run that genuinely had nothing to do.
//
// It mirrors what the migrator does with an edited migration: the drift is
// refused rather than applied, and re-applying is a decision the caller makes
// explicitly with [Options.Force].
type ChecksumMismatchError struct {
	// Path is the seed's path relative to the seeds directory, which is the
	// identity the tracker stores.
	Path string
	// Stored is the checksum recorded when the seed was applied.
	Stored string
	// Computed is the checksum of the file on disk now.
	Computed string
}

func (e *ChecksumMismatchError) Error() string {
	return fmt.Sprintf(
		"seed %s changed after it was applied: recorded checksum %s, current %s; "+
			"add a new seed file with the change, or pass --force to re-apply this one",
		e.Path, e.Stored, e.Computed,
	)
}

// Result summarizes one seed command run.
type Result struct {
	// AvailableEnvironments lists the distinct environments when no seeds match.
	AvailableEnvironments []string
	// Env is the normalized environment the run targeted.
	Env string
	// Total counts the seeds selected for Env, applied and skipped alike.
	Total int
	// Applied holds the seeds this run executed and recorded, in run order.
	Applied []SeedFile
	// Skipped holds the seeds the tracker already recorded unchanged.
	Skipped []SeedFile
}

// Discover scans fsys recursively for seed files matching
// NNN_description.env.sql.
//
// Files without a .sql suffix are ignored, but a .sql file that does not match
// the pattern fails discovery with an error naming it, so a typo cannot
// silently drop a seed. The result is sorted by Version and then by Path, and
// two runs over the same tree produce the same slice. Each [SeedFile] carries
// its fsys-relative Path, its Env lowercased, and the hex SHA-256 Checksum of
// the file's bytes.
func Discover(fsys fs.FS) ([]SeedFile, error) {
	visible, err := projectedvolume.Visible(fsys)
	if err != nil {
		return nil, fmt.Errorf("scan seeds: %w", err)
	}
	var seeds []SeedFile
	err = fs.WalkDir(visible, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !strings.EqualFold(filepath.Ext(entry.Name()), ".sql") {
			return nil
		}

		seed, ok, err := parseSeedPath(visible, path)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("invalid seed filename %q: expected NNN_description.env.sql", path)
		}
		seeds = append(seeds, seed)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan seeds: %w", err)
	}

	slices.SortFunc(seeds, func(a, b SeedFile) int {
		if a.Version != b.Version {
			return a.Version - b.Version
		}
		return strings.Compare(a.Path, b.Path)
	})
	return seeds, nil
}

// Select filters seed files for the requested environment, preserving input
// order. A seed whose Env is "all" is selected for every environment. The env
// argument is lowercased and trimmed before the comparison; the seeds'
// own Env values are compared as they are, which is the lowercased form
// [Discover] produces.
func Select(seeds []SeedFile, env string) []SeedFile {
	env = normalizeEnv(env)
	selected := make([]SeedFile, 0, len(seeds))
	for _, seed := range seeds {
		if seed.Env == allEnv || seed.Env == env {
			selected = append(selected, seed)
		}
	}
	return selected
}

func parseSeedPath(fsys fs.FS, path string) (SeedFile, bool, error) {
	filename := filepath.Base(path)
	matches := seedFilenameRE.FindStringSubmatch(filename)
	if matches == nil {
		return SeedFile{}, false, nil
	}

	version, err := strconv.Atoi(matches[1])
	if err != nil {
		return SeedFile{}, false, fmt.Errorf("parse seed version from %q: %w", path, err)
	}

	data, err := fs.ReadFile(fsys, path)
	if err != nil {
		return SeedFile{}, false, fmt.Errorf("read seed file %q: %w", path, err)
	}
	sum := sha256.Sum256(data)
	return SeedFile{
		Path:        path,
		Filename:    filename,
		Version:     version,
		Description: matches[2],
		Env:         normalizeEnv(matches[3]),
		Checksum:    hex.EncodeToString(sum[:]),
	}, true, nil
}

// ValidateOptions returns an error if the command options would be unsafe: an
// empty Env, or a protected environment named without AllowProd. An empty
// ProtectedEnvs list is read as [DefaultProtectedEnvs] for the check; the
// caller's opts value is not modified.
func ValidateOptions(opts Options) error {
	if normalizeEnv(opts.Env) == "" {
		return fmt.Errorf("environment is required")
	}
	if len(opts.ProtectedEnvs) == 0 {
		opts.ProtectedEnvs = DefaultProtectedEnvs()
	}
	if isProtectedEnv(opts.Env, opts.ProtectedEnvs) && !opts.AllowProd {
		return fmt.Errorf("refusing to seed protected environment %q without --allow-prod", opts.Env)
	}
	return nil
}

func checkSeedSupport(dialect string, owned dataext.Seeds, opts Options) error {
	described, _ := platform.Lookup(dialect)
	if described.Seeds.ByOwner && owned == nil {
		return fmt.Errorf("seeds on %s run through the engine's seed service, and the connection has none",
			described.Name)
	}
	if opts.Idempotent && owned == nil &&
		(!described.Seeds.Transactional || described.Savepoint.Create == "") {
		return fmt.Errorf("--idempotent is not supported for %s seeds because transactions and savepoints are unavailable", described.Name)
	}
	return nil
}

// Apply applies all matching seed files and records successful runs.
//
// Apply validates opts (see [ValidateOptions]), refuses a target holding any
// of the [Options.ProtectedTables], creates the schema_seeds tracker table if
// it is absent, and applies each seed selected for opts.Env (see [Select]) in
// [Discover] order, each file in its own transaction -- except on ClickHouse,
// where seeds run without one, so a failed file there can leave its earlier
// statements applied. A transactional file cannot control the transaction.
// On MySQL and MariaDB, DDL can commit earlier changes. Idempotent mode
// refuses such files before the first statement. The run also stops before
// applying any file if the ledger collation merges distinct seed paths.
// On YDB a file runs in one serializable transaction
// together with the row that records it, run again when YDB aborts it for a
// conflicting transaction, and a file holding a statement YDB runs only
// outside a transaction -- a scheme statement, or BATCH UPDATE and BATCH
// DELETE -- is refused before it runs. So is a SQL Server file that leaves
// untold where the body of a procedure or a trigger ends; see
// [sqlutil.VerifyRoutineBodiesEnd]. A connection whose owner runs seed
// files itself (dbschema.DatabaseConnection.Seeds), an executable provider's
// session, runs each file through that service, which keeps its own ledger
// and creates it, so Apply creates no tracker table there. A seed already
// recorded with a matching checksum is skipped; a recorded seed whose file changed stops the run with a
// *[ChecksumMismatchError], retrieved with [errors.As]; [Options.Force]
// re-applies both. An environment no seed matches is not an error: Apply
// applies nothing and returns an empty Result.
//
// The returned Result may be nil when the run fails before any seed is
// applied, so a caller that inspects it on the error path checks for nil.
// Once seeds are running, a failure returns the Result alongside the error,
// reporting what was applied and skipped before it.
func Apply(ctx context.Context, conn *dbschema.DatabaseConnection, fsys fs.FS, opts Options) (*Result, error) {
	opts.Env = normalizeEnv(opts.Env)
	if len(opts.ProtectedEnvs) == 0 {
		opts.ProtectedEnvs = DefaultProtectedEnvs()
	}
	if err := ValidateOptions(opts); err != nil {
		return nil, err
	}
	owned := conn.Seeds()
	if err := checkSeedSupport(conn.Info().Dialect, owned, opts); err != nil {
		return nil, err
	}
	if err := ensureSafeTarget(ctx, conn, opts); err != nil {
		return nil, err
	}

	visible, err := projectedvolume.Visible(fsys)
	if err != nil {
		return nil, fmt.Errorf("scan seeds: %w", err)
	}
	seeds, err := Discover(visible)
	if err != nil {
		return nil, err
	}
	selected := Select(seeds, opts.Env)
	result := &Result{Env: opts.Env, Total: len(selected)}
	if len(selected) == 0 {
		for _, seed := range seeds {
			result.AvailableEnvironments = append(result.AvailableEnvironments, seed.Env)
		}
		slices.Sort(result.AvailableEnvironments)
		result.AvailableEnvironments = slices.Compact(result.AvailableEnvironments)
		return result, nil
	}

	applied, err := readApplied(ctx, conn)
	if err != nil {
		return nil, err
	}

	if owned == nil {
		if err := checkSeedPaths(ctx, conn, selected, applied); err != nil {
			return nil, err
		}
	}
	for _, seed := range selected {
		if !opts.Force {
			stored, recorded := applied[seed.Path]
			if recorded && stored != seed.Checksum {
				return result, &ChecksumMismatchError{
					Path:     seed.Path,
					Stored:   stored,
					Computed: seed.Checksum,
				}
			}
			if recorded {
				result.Skipped = append(result.Skipped, seed)
				continue
			}
		}
		if err := runSeedFile(ctx, conn, visible, seed, opts); err != nil {
			return result, err
		}
		result.Applied = append(result.Applied, seed)
	}

	return result, nil
}

// A file can change session settings such as search_path or foreign key
// checks. Return a clean session for the next file even if this file fails.
// Providers with a seed service manage their own execution and ledger.
func runSeedFile(ctx context.Context, conn *dbschema.DatabaseConnection, fsys fs.FS, seed SeedFile, opts Options) error {
	if conn.Seeds() != nil {
		return applySeed(ctx, conn, fsys, seed, opts)
	}
	return conn.WithSessionOrCurrent(ctx, func(session *dbschema.DatabaseConnection) error {
		return applySeed(ctx, session, fsys, seed, opts)
	})
}

func applySeed(ctx context.Context, conn *dbschema.DatabaseConnection, fsys fs.FS, seed SeedFile, opts Options) error {
	data, err := fs.ReadFile(fsys, seed.Path)
	if err != nil {
		return fmt.Errorf("read seed file %q: %w", seed.Path, err)
	}
	described, _ := platform.Lookup(conn.Info().Dialect)
	if conn.Seeds() != nil {
		return applySeedByOwner(ctx, conn, dataext.Seed{
			Path: seed.Path, Filename: seed.Filename, Checksum: seed.Checksum, Text: string(data), Env: opts.Env,
		}, opts)
	}
	// A SQL Server file that leaves untold where a routine's body ends would
	// have the statement after the routine stored in the body, and the seed
	// recorded.
	if err := sqlutil.VerifyRoutineBodiesEnd(string(data), conn.Info().Dialect); err != nil {
		return fmt.Errorf("apply seed %s: %w", seed.Filename, err)
	}
	// Split with the connection's dialect so a semicolon inside a backslash-
	// escaped string literal (valid on MySQL/MariaDB/ClickHouse) is not
	// mis-split into a separately-executed statement.
	statements := sqlutil.SplitStatementsWithoutCommentsForDialect(string(data), conn.Info().Dialect)

	if !described.Seeds.Transactional {
		return applySeedWithoutTransaction(ctx, conn, seed, statements, opts)
	}

	if err := checkSeedStatements(statements, described.Name, opts); err != nil {
		return fmt.Errorf("apply seed %s: %w", seed.Filename, err)
	}
	tx, err := sqliterebuild.BeginDataTransaction(ctx, conn, statements)
	if err != nil {
		return fmt.Errorf("begin seed transaction %s: %w", seed.Filename, err)
	}
	txConn := conn.WithExecutor(tx)
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	savepoint := savepointStatements(conn.Info().Dialect)
	if opts.Idempotent {
		if err := txConn.Writer().ExecuteSQL(ctx, savepoint.create); err != nil {
			return fmt.Errorf("create seed savepoint %s: %w", seed.Filename, err)
		}
	}

	if err := executeStatements(ctx, txConn, statements); err != nil {
		if !opts.Idempotent || !IsConflictError(err) {
			return fmt.Errorf("apply seed %s: %w", seed.Filename, err)
		}
		if rbErr := txConn.Writer().ExecuteSQL(ctx, savepoint.rollback); rbErr != nil {
			return fmt.Errorf("rollback idempotent seed %s: %w", seed.Filename, rbErr)
		}
	} else if opts.Idempotent && savepoint.release != "" {
		if err := txConn.Writer().ExecuteSQL(ctx, savepoint.release); err != nil {
			return fmt.Errorf("release seed savepoint %s: %w", seed.Filename, err)
		}
	}

	if err := recordSeed(ctx, txConn, seed, opts); err != nil {
		return fmt.Errorf("record seed %s: %w", seed.Filename, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit seed %s: %w", seed.Filename, err)
	}
	committed = true
	return nil
}

// applySeedByOwner runs a seed file through the connection's seed service,
// for an engine whose seed files do not run as split statements: one whose
// descriptor says so (descriptor.Seeds.ByOwner), and an executable provider's.
// The service runs the file and its record in one
// transaction, so a file that fails leaves nothing of itself applied. YDB has
// no savepoint, and a conflict ends the transaction it ran in, so with
// [Options.Idempotent] a file that hits a duplicate key is rolled back whole
// and the seed is recorded in a transaction of its own: nothing of the file
// is applied, as on the engines that roll back to a savepoint.
func applySeedByOwner(ctx context.Context, conn *dbschema.DatabaseConnection, seed dataext.Seed, opts Options) error {
	seeds := conn.Seeds()
	err := seeds.Apply(ctx, conn, seed)
	if err == nil {
		return nil
	}
	if !opts.Idempotent || !IsConflictError(err) {
		return fmt.Errorf("apply seed %s: %w", seed.Filename, err)
	}
	if err := seeds.Record(ctx, conn, seed); err != nil {
		return fmt.Errorf("record seed %s: %w", seed.Filename, err)
	}
	return nil
}

func applySeedWithoutTransaction(ctx context.Context, conn *dbschema.DatabaseConnection, seed SeedFile, statements []string, opts Options) error {
	if err := executeStatements(ctx, conn, statements); err != nil {
		return fmt.Errorf("apply seed %s: %w", seed.Filename, err)
	}
	if err := recordSeed(ctx, conn, seed, opts); err != nil {
		return fmt.Errorf("record seed %s: %w", seed.Filename, err)
	}
	return nil
}

func executeStatements(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) error {
	for _, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if err := conn.Writer().ExecuteSQL(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func ensureTracker(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	// Deliberately outside the seed writer: the tracker table is metadata that
	// must exist before either transactional or no-transaction seed execution
	// starts, and this statement is not user-provided SQL.
	_, err := conn.ExecContext(ctx, trackerDDL(conn.Info().Dialect, trackerTable(conn)))
	if err == nil {
		return nil
	}
	if kept, connected, apart := ledgerSchemaApart(conn); apart {
		return fmt.Errorf("create %s table in schema %q, where Ptah keeps its tables when the URL names no schema; "+
			"for a user that cannot create tables there, add schema=%s to the URL: %w", trackerName, kept, connected, err)
	}
	return fmt.Errorf("create %s table: %w", trackerName, err)
}

// trackerTable is the tracker table as the seeder's statements name it:
// schema_seeds, quoted as [revisiontable.SQLName] writes every bookkeeping
// table, so a reader finds it under the name as written, and qualified by the
// schema the connection keeps Ptah's tables in where it names one
// (catalog.ServerInfo.MetadataSchema). On SQL Server that
// is the URL's schema parameter, else dbo, so every account that seeds one
// database reads and writes one ledger, whatever its default schema. Left
// unqualified there, the ledger is created in the default schema of the first
// account that seeds, and an account with another default schema creates a
// second one and applies every seed again.
func trackerTable(conn *dbschema.DatabaseConnection) string {
	info := conn.Info()
	// Connection metadata describes the original target even after the seed
	// issues USE or SET search_path on its transaction.
	return trackerTableIn(info.Dialect, cmp.Or(info.MetadataSchema, info.Schema))
}

// trackerTableIn is [trackerTable] for a connection to a dialect server that
// keeps Ptah's tables in metadataSchema, or in its default schema when that is
// empty.
func trackerTableIn(dialect, metadataSchema string) string {
	return revisiontable.SQLName(dialect, metadataSchema, trackerName)
}

// refuseStrandedLedger refuses a run that would read an empty ledger in the
// schema the connection keeps Ptah's tables in while a ledger stands in the
// default schema of the connection's user, as one does after that user seeded
// through a URL naming its schema. Reading the empty ledger would apply every
// seed again. Naming the schema or moving the table is the operator's choice,
// so this refuses rather than picking one. The fresh ledger it offers last
// suits a second project in the same database; for this one it applies every
// seed again, and the refusal says so.
//
// The two schemas are asked different questions. The default schema counts
// only a table with the ledger's columns ([ledgerColumns]): a table of that
// name without them belongs to another tool and records no seed, so the run
// starts its ledger where it keeps it. The schema the run keeps the ledger in
// counts any table of that name, as the migrator counts its own table there.
// A table there without the columns is the one the run would read and write,
// so the run goes on and the read fails on the missing column, rather than
// refusing with remedies that name the wrong table.
func refuseStrandedLedger(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	kept, connected, apart := ledgerSchemaApart(conn)
	if !apart {
		return nil
	}
	inKept, err := ledgerNamedIn(ctx, conn, kept, trackerName)
	if err != nil || inKept {
		return err
	}
	inConnected, err := ledgerHeldIn(ctx, conn, connected, trackerName)
	if err != nil || !inConnected {
		return err
	}
	return fmt.Errorf("found seed ledger %q in schema %q, the default schema of the connection's user, and none in "+
		"schema %q, where this run keeps and reads it: add schema=%s to the URL to keep using the ledger where it is; "+
		"move the table into schema %q; or add schema=%s to the URL to start a new ledger in schema %q, which "+
		"applies every seed again",
		trackerName, connected, kept, connected, kept, kept, kept)
}

// refuseFoldedLedger refuses a run that would start a second ledger beside
// one an unquoted name created. On an engine that stores a bare name folded
// (descriptor.Identifiers.UnquotedFold), CREATE TABLE schema_seeds written
// without quotes makes SCHEMA_SEEDS on Oracle, and the quoted table this run
// keeps and reads ([trackerTable]) is another table. Creating it would leave
// the records of the first one unread, apply every seed again, and leave the
// first table to a plan, which drops it as a table no declaration has. So
// where the quoted ledger is absent and the folded name holds a table with
// the ledger's columns ([ledgerHeldIn]), the run stops before it applies
// anything and names the rename that keeps the records, as seed-data.md
// documents it.
func refuseFoldedLedger(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	info := conn.Info()
	described, _ := platform.Lookup(info.Dialect)
	folded := identifier.Fold(described.Identifiers.UnquotedFold).Apply(trackerName)
	if folded == trackerName {
		return nil
	}
	named, err := ledgerNamedIn(ctx, conn, info.MetadataSchema, trackerName)
	if err != nil || named {
		return err
	}
	held, err := ledgerHeldIn(ctx, conn, info.MetadataSchema, folded)
	if err != nil || !held {
		return err
	}
	return foldedLedgerRefusal(info.Dialect, info.MetadataSchema, folded)
}

// foldedLedgerRefusal is the refusal of [refuseFoldedLedger] for the ledger
// folded found in schema, the schema the connection keeps Ptah's tables in,
// or the connection's own schema where that is empty. Both tables are named
// in schema where the connection names one, since a statement run elsewhere
// renames nothing. The new name of a RENAME TO stays unqualified: it names a
// table in the schema of the one renamed, and Oracle refuses a qualified one.
func foldedLedgerRefusal(dialect, schema, folded string) error {
	found := folded
	if schema != "" {
		found = sqlident.Quote(dialect, schema) + "." + folded
	}
	return fmt.Errorf("found seed ledger %s, which an unquoted name created, and no %s, where this run keeps and "+
		"reads it: rename the table with ALTER TABLE %s RENAME TO %s to keep using its records; or drop it to start "+
		"a new ledger, which applies every seed again",
		found, trackerTableIn(dialect, schema), found, sqlident.Quote(dialect, trackerName))
}

// ledgerColumns are the columns of the tracker table, in the order the record
// of a seed names them.
var ledgerColumns = []string{"seed_path", "env", "checksum", "applied_at"}

// ledgerSchemaApart reports the schema the connection keeps Ptah's tables in
// and the schema it works in, where the two differ.
func ledgerSchemaApart(conn *dbschema.DatabaseConnection) (kept, connected string, apart bool) {
	info := conn.Info()
	kept, connected = info.MetadataSchema, info.Schema
	return kept, connected, kept != "" && connected != "" && kept != connected
}

// ledgerNamedIn reports whether schema holds a table named name, as the
// catalog stores it, asking the catalog query the migrator asks about its own
// tables.
func ledgerNamedIn(ctx context.Context, conn *dbschema.DatabaseConnection, schema, name string) (bool, error) {
	dialect := conn.Info().Dialect
	catalog := builtin.Lookup(dialect).Catalog
	if catalog == nil {
		return false, fmt.Errorf("look for the %s table: no catalog query for %s", name, dialect)
	}
	query, args, err := catalog.PresenceQuery(migratorext.Table{
		ConfiguredSchema: schema,
		ConnectionSchema: conn.Info().Schema,
		Name:             name,
		Quote:            func(name string) string { return sqlident.Quote(dialect, name) },
	})
	if err != nil {
		return false, fmt.Errorf("look for the %s table in %q: %w", name, schema, err)
	}
	var count int64
	if err := conn.QueryRowContext(ctx, sqlutil.Rebind(query, dialect), args...).Scan(&count); err != nil {
		return false, fmt.Errorf("look for the %s table in %q: %w", name, schema, err)
	}
	return count > 0, nil
}

// ledgerHeldIn reports whether schema holds a table named name with every
// column of the tracker table, asking the catalog rather than the table, which
// may belong to another tool.
func ledgerHeldIn(ctx context.Context, conn *dbschema.DatabaseConnection, schema, name string) (bool, error) {
	named, err := ledgerNamedIn(ctx, conn, schema, name)
	if err != nil || !named {
		return false, err
	}
	catalog := builtin.Lookup(conn.Info().Dialect).Catalog
	described := migratorext.Table{ConfiguredSchema: schema, ConnectionSchema: conn.Info().Schema, Name: name}
	for _, column := range ledgerColumns {
		held, err := catalog.ColumnExists(ctx, conn, described, column)
		if err != nil || !held {
			return false, err
		}
	}
	return true, nil
}

// trackerDDL is the statement that creates the tracker table when it is absent.
// It runs on every Apply, so it has to succeed against a table that exists.
//
// The checksum column holds the hex SHA-256 of the seed file's bytes as they
// were when the seed ran, and it is read on the next run: a file whose bytes no
// longer hash to the recorded value is refused with a [ChecksumMismatchError]
// rather than reported as already applied.
//
// portableTrackerDDL is the spelling most dialects take. A dialect that refuses
// it states its own in its descriptor (descriptor.Seeds.Tracker): ClickHouse
// needs a table engine and its own type names, SQL Server has no IF NOT EXISTS
// on CREATE TABLE and no TIMESTAMP that holds a time, Oracle 21 refuses IF NOT
// EXISTS, and Spanner's PostgreSQL interface has neither CHAR nor TIMESTAMP.
// The internal/builtindialects
// file of each engine records the measurement behind its statement.
//
// table is the tracker table as [trackerTable] names it, and every guard
// looks for the table under that name, so it looks where the CREATE TABLE and
// every later tracker statement write.
func trackerDDL(dialect, table string) string {
	statement := portableTrackerDDL
	if described, _ := platform.Lookup(dialect); described.Seeds.Tracker != "" {
		statement = described.Seeds.Tracker
	}
	return strings.NewReplacer(
		descriptor.TrackerTable, table,
		descriptor.TrackerTableText, strings.ReplaceAll(table, "'", "''"),
	).Replace(statement)
}

const portableTrackerDDL = `CREATE TABLE IF NOT EXISTS ` + descriptor.TrackerTable + ` (
    seed_path VARCHAR(512) PRIMARY KEY,
    env VARCHAR(128) NOT NULL,
    checksum CHAR(64) NOT NULL,
    applied_at TIMESTAMP NOT NULL
)`

// readApplied returns the checksum recorded for each applied seed path: from
// the seed service's own ledger where it keeps one ([dataext.SeedLedger]), and
// otherwise from the schema_seeds tracker table, which it creates first.
func readApplied(ctx context.Context, conn *dbschema.DatabaseConnection) (map[string]string, error) {
	if ledger, ok := conn.Seeds().(dataext.SeedLedger); ok {
		applied, err := ledger.Ledger(ctx, conn)
		if err != nil {
			return nil, fmt.Errorf("read the seed ledger: %w", err)
		}
		return applied, nil
	}
	if err := refuseStrandedLedger(ctx, conn); err != nil {
		return nil, err
	}
	if err := refuseFoldedLedger(ctx, conn); err != nil {
		return nil, err
	}
	if err := ensureTracker(ctx, conn); err != nil {
		return nil, err
	}
	return appliedSeeds(ctx, conn)
}

// appliedSeeds returns the checksum recorded for each applied seed path.
//
// The rows are read oldest first so the newest row for a path wins. On every
// dialect but one that ordering is redundant -- seed_path is the tracker's
// primary key, so a path has one row. The ClickHouse tracker is a MergeTree
// whose ORDER BY key constrains nothing, so a second row for a path is a shape
// the table permits, and reading in applied_at order is what decides which of
// them the checksum comparison uses. See [trackerDDL] for both tables.
func appliedSeeds(ctx context.Context, conn *dbschema.DatabaseConnection) (map[string]string, error) {
	rows, err := conn.QueryContext(ctx, "SELECT seed_path, checksum FROM "+trackerTable(conn)+" ORDER BY applied_at")
	if err != nil {
		return nil, fmt.Errorf("query applied seeds: %w", err)
	}
	defer rows.Close()

	applied := make(map[string]string)
	for rows.Next() {
		var filename, checksum string
		if err := rows.Scan(&filename, &checksum); err != nil {
			return nil, fmt.Errorf("scan applied seed: %w", err)
		}
		applied[filename] = checksum
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied seeds: %w", err)
	}
	return applied, nil
}

func recordSeed(ctx context.Context, conn *dbschema.DatabaseConnection, seed SeedFile, opts Options) error {
	deleteSQL := sqlutil.Rebind("DELETE FROM "+trackerTable(conn)+" WHERE seed_path = ?", conn.Info().Dialect)
	if err := conn.Writer().ExecuteSQL(ctx, deleteSQL, seed.Path); err != nil {
		return err
	}

	insertSQL := sqlutil.Rebind("INSERT INTO "+trackerTable(conn)+" ("+strings.Join(ledgerColumns, ", ")+") VALUES (?, ?, ?, ?)",
		conn.Info().Dialect)
	return conn.Writer().ExecuteSQL(ctx, insertSQL, seed.Path, opts.Env, seed.Checksum, time.Now())
}

func ensureSafeTarget(ctx context.Context, conn *dbschema.DatabaseConnection, opts Options) error {
	protected := protectedtable.New(opts.ProtectedTables)
	if opts.AllowProd || protected.Empty() {
		return nil
	}

	existing, err := existingTables(ctx, conn)
	if err != nil {
		return err
	}

	// The tables are listed from the connection's schema, so a qualified
	// entry such as main.extra names one of them by that schema. Asked with no
	// schema, the entry would match only a table named "main.extra".
	schema := conn.Info().Schema
	var matches []string
	for _, table := range existing {
		// The target's own tables, so the question is whether one of them is
		// fenced rather than whether a change touches it; the entry grammar is
		// shared and the question is not.
		if entry, fenced := protected.Entry(schema, table); fenced {
			matches = append(matches, entry)
		}
	}
	slices.Sort(matches)
	if len(matches) > 0 {
		return fmt.Errorf("refusing to seed target database because protected tables exist: %s; pass --allow-prod to override", strings.Join(matches, ", "))
	}
	return refuseOtherSchemaEntries(opts.ProtectedTables, schema)
}

// refuseOtherSchemaEntries refuses a protected entry qualified by a schema
// other than schema, the connection's, which is the one schema the fence lists
// tables from, and an entry that names no table at all. Neither can ever fence
// a table, and accepting one would seed a target that holds the table it
// means: `app2.extra` beside a connection to public would seed although
// app2.extra exists. An entry is read as [tableref.Parse] reads it, the way
// [protectedtable.New] does, so `"public".extra` and `"tenant.one".extra`
// name the schema inside their quotes; see [sameSchema] for how the schema is
// compared. An entry that matched a table by its bare name, such as a table
// named with a dot, has already refused the run.
func refuseOtherSchemaEntries(entries []string, schema string) error {
	var other, unread []string
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		ref, ok := tableref.Parse(entry)
		switch {
		case !ok:
			unread = append(unread, strconv.Quote(entry))
		case ref.Qualified && !sameSchema(entry, ref.Schema, schema):
			other = append(other, strconv.Quote(entry))
		}
	}
	if len(unread) > 0 {
		subject := "the protected table entry " + unread[0] + " is"
		if len(unread) > 1 {
			subject = "the protected table entries " + strings.Join(unread, ", ") + " are"
		}
		return fmt.Errorf("refusing to seed target database: %s not a table name, bare or qualified by one schema; "+
			"quote a name that holds a dot", subject)
	}
	if len(other) == 0 {
		return nil
	}
	subject := "the protected table entry " + other[0] + " names"
	if len(other) > 1 {
		subject = "the protected table entries " + strings.Join(other, ", ") + " name"
	}
	if schema == "" {
		return fmt.Errorf("refusing to seed target database: %s a schema, and the fence checks the tables of the "+
			"connection's own schema alone, which it does not name; name the table without a schema", subject)
	}
	return fmt.Errorf("refusing to seed target database: %s a schema other than %q, and the fence checks the "+
		"tables of %q alone; name the table without a schema, or qualified by %q", subject, schema, schema, schema)
}

// sameSchema reports whether qualifier, the schema part of entry, names schema,
// the connection's. A quoted part names its schema exactly, as SQL reads it:
// on PostgreSQL `"App2".extra` names the schema App2, which a connection to
// app2 does not read, and accepted case-insensitively it would seed although
// App2.extra exists. A bare part is compared case-insensitively. That leaves
// the bare spelling of a case twin accepted: `Tw.extra` beside a connection to
// "Tw" names tw on PostgreSQL, which folds an unquoted name to lower case, and
// telling the two apart needs the fold of the target's engine, which the
// fence does not know.
func sameSchema(entry, qualifier, schema string) bool {
	qualifier = strings.TrimSpace(qualifier)
	if qualifier == schema {
		return true
	}
	quoted := strings.IndexAny(strings.TrimSpace(entry), "\"`[") == 0
	return !quoted && strings.EqualFold(qualifier, schema)
}

// existingTables lists the base tables of the connection's schema, with the
// query the dialect's descriptor names (descriptor.Seeds.TablesQuery), or the
// portable information_schema query bound to the schema. A dialect whose seeds
// run through the connection's seed service lists them through it.
func existingTables(ctx context.Context, conn *dbschema.DatabaseConnection) ([]string, error) {
	if owned := conn.Seeds(); owned != nil {
		return owned.TableNames(ctx, conn, conn.Info().Schema)
	}
	described, _ := platform.Lookup(conn.Info().Dialect)
	query := described.Seeds.TablesQuery
	var args []any
	if query == "" {
		query = sqlutil.Rebind("SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE'", conn.Info().Dialect)
		args = append(args, conn.Info().Schema)
	}

	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query target tables: %w", err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, fmt.Errorf("scan target table: %w", err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate target tables: %w", err)
	}
	return tables, nil
}

// DefaultProtectedEnvs returns the environment names protected when
// [Options.ProtectedEnvs] is empty: "prod" and "production". Each call returns
// a fresh slice the caller may modify.
func DefaultProtectedEnvs() []string {
	return []string{"prod", "production"}
}

func isProtectedEnv(env string, protected []string) bool {
	env = normalizeEnv(env)
	for _, value := range protected {
		if normalizeEnv(value) == env {
			return true
		}
	}
	return false
}

func normalizeEnv(env string) string {
	return strings.ToLower(strings.TrimSpace(env))
}

// seedSavepoint is how one engine brackets a single seed file, so a duplicate
// row can be rolled back without losing the files already applied in the same
// transaction.
//
// release is empty where the engine has no statement for it, which is not the
// same as not needing one: the savepoint simply lives until the transaction
// ends.
type seedSavepoint struct {
	create   string
	rollback string
	release  string
}

// savepointStatements names those statements for a dialect, from the keywords
// its descriptor states (descriptor.Dialect.Savepoint).
//
// Two engines do not take the portable spelling, and `ptah seed --idempotent`
// failed on the first seed file for both (stokaro/ptah#3330): SQL Server
// spells them SAVE TRANSACTION and ROLLBACK TRANSACTION and has no release,
// and Oracle answers RELEASE SAVEPOINT with ORA-00900. A dialect with no
// savepoint, such as ClickHouse, which has no transactions either, is refused
// an idempotent run before any seed runs.
func savepointStatements(dialect string) seedSavepoint {
	const name = "ptah_seed_file"
	described, _ := platform.Lookup(dialect)
	keywords := described.Savepoint
	statement := func(keyword string) string {
		if keyword == "" {
			return ""
		}
		return keyword + " " + name
	}
	return seedSavepoint{
		create:   statement(keywords.Create),
		rollback: statement(keywords.Rollback),
		release:  statement(keywords.Release),
	}
}

// IsConflictError reports a duplicate key identified by a driver code or a
// seed service's [dataext.ErrKeyConflict]. Error text can include the SQL
// itself, so "ON DUPLICATE KEY" cannot identify the cause of a failure.
func IsConflictError(err error) bool {
	return errors.Is(err, dataext.ErrKeyConflict) || servercode.UniqueViolation(err)
}

// A DELETE by seed_path must never remove a different file's ledger row.
// Check paths across the selected files and the existing ledger before
// running any seed, including when Force bypasses checksum checks.
type seedPathChecker interface {
	CheckSeedPaths(ctx context.Context, q migratorext.Queryer, table string, paths []string) error
}

func checkSeedPaths(ctx context.Context, conn *dbschema.DatabaseConnection, selected []SeedFile, applied map[string]string) error {
	checker, ok := builtin.Lookup(conn.Info().Dialect).Catalog.(seedPathChecker)
	if !ok {
		return nil
	}
	paths := slices.Collect(maps.Keys(applied))
	for _, seed := range selected {
		if _, recorded := applied[seed.Path]; !recorded {
			paths = append(paths, seed.Path)
		}
	}
	slices.Sort(paths)
	return checker.CheckSeedPaths(ctx, conn, trackerTable(conn), paths)
}

func checkSeedStatements(statements []string, dialect string, opts Options) error {
	for i, stmt := range statements {
		if txcontrol.Controls(stmt, dialect) {
			return fmt.Errorf("statement %d controls transaction state. Remove the transaction control and let Ptah manage the transaction", i+1)
		}
		if opts.Idempotent && txcontrol.MayEndSavepoint(stmt, dialect) {
			return fmt.Errorf("statement %d may commit implicitly and discard the --idempotent savepoint. Move schema changes to a migration", i+1)
		}
	}
	return nil
}
