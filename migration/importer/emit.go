package importer

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// maxPtahVersion is the largest version Ptah's exactly-10-digit file-name format
// can represent (migration/migrator/util.go fileNameRe uses \d{10}).
const maxPtahVersion int64 = 9999999999

// emptyDownSQL is written for the down file of a source migration that has no
// rollback, so every imported migration is a complete Ptah up/down pair. Rolling
// back through it is refused until someone writes the rollback or states that it
// has none: the source did not say which, and the import cannot decide for it.
const emptyDownSQL = "-- No rollback was provided by the source migration.\n"

// statedEmptyDownSQL is the down file of a source migration that states it has no
// rollback.
const statedEmptyDownSQL = "-- +ptah " + migrationfile.DirectiveEmptyRollback + "\n" +
	"-- The source migration states that it has no rollback.\n"

// fallbackMigrationName is used when a source name sanitizes to empty (Ptah
// rejects an empty description).
const fallbackMigrationName = "migration"

// descSanitizeRE mirrors the character class GenerateMigrationFileName strips, so
// the importer can tell in advance when a source name would sanitize to empty.
var descSanitizeRE = regexp.MustCompile(`[^a-z0-9_]`)

// EmitResult reports the files an import wrote (or, in dry-run, would write).
type EmitResult struct {
	// Files are the migration file names written into the output directory, in
	// apply order (each migration contributes an up and a down file).
	Files []string
	// SumFile is the integrity file name refreshed after writing (empty in
	// dry-run).
	SumFile string
	// Remapped reports whether source versions were reassigned to sequential
	// Ptah versions because at least one did not fit the 10-digit format.
	Remapped bool
	// Declined are the source files the import did not convert, in path order.
	// An import that declined anything is not a faithful copy of the source,
	// and the caller has to say so.
	Declined []DeclinedFile
	// Skipped are the changesets left out because the source tool never runs
	// them. [Import] fills it from the parse; [Emit] never sees a changeset.
	Skipped []SkippedChangeset
}

type plannedFile struct {
	name    string
	content []byte
}

// downFileSQL is what a migration's down file holds: its rollback, the statement
// that it has none, or the placeholder for a source that said neither.
func downFileSQL(migration SourceMigration) string {
	switch {
	case migration.DownSQL != "":
		return migration.DownSQL
	case migration.EmptyRollback:
		return statedEmptyDownSQL
	default:
		return emptyDownSQL
	}
}

// Emit writes each migration as a Ptah NNNNNNNNNN_description.up.sql / .down.sql
// pair into outDir and refreshes ptah.sum. Migrations must already be Normalized.
//
// Source versions are preserved when every version fits Ptah's 10-digit format;
// if any is too wide (for example a 14-digit golang-migrate timestamp), all
// migrations are reassigned to sequential Ptah versions in their existing order,
// carrying the original version into the description so history stays traceable.
// A source name that sanitizes to empty falls back to "migration". A repeatable
// source migration is imported as opts.Repeatables says: by default as a
// one-time migration ordered after every versioned one, named
// "repeatable_<name>", and under [RepeatablesOnChange] as a Ptah repeatable
// migration, R__<identity>.sql, with no down file. A
// source whole-migration no-transaction mode is translated onto both Ptah
// directions so importing never loses its execution semantics.
//
// The whole plan is validated (every generated file name round-trips through
// Ptah's reader) BEFORE any file is written, and a mid-write failure removes the
// files already written, so a failed import never leaves an unreadable,
// retry-blocking half-result. With opts.DryRun it returns the planned file names
// and writes nothing. It refuses to overwrite an existing target file, and a dry
// run refuses the same outDir.
//
// An outDir that has a ptah.sum must match it. Emit writes ptah.sum again over
// the whole directory, so a file changed since the last hash would come out
// verified; the refusal names that file, and nothing is written. A directory
// without a ptah.sum has nothing to match.
//
// A non-dry-run Emit also refuses a partial import: when declined holds files
// that carry SQL ([BlockingDeclines]) and opts.AllowPartial is false, it returns
// a *[PartialImportError] before creating or writing anything, so ptah.sum is
// never written over a subset of the source; errors.As is how a caller picks it
// out. A dry run does not refuse: the declines come back in
// [EmitResult.Declined], so a caller can preview a partial import before
// deciding.
func Emit(outDir string, migrations []SourceMigration, declined []DeclinedFile, opts Options) (*EmitResult, error) {
	onChange, err := importsRepeatablesOnChange(opts.Repeatables)
	if err != nil {
		return nil, err
	}
	remap := needsVersionRemap(migrations)
	result := &EmitResult{Remapped: remap, Declined: declined}

	planned := make([]plannedFile, 0, len(migrations)*2)
	repeatables := make(repeatableIdentities)
	var maxVersion int64 // highest output version assigned so far (versioned sort first)
	for index, migration := range migrations {
		if migration.Repeatable && onChange {
			file, err := repeatables.plan(migration)
			if err != nil {
				return nil, err
			}
			planned = append(planned, file)
			result.Files = append(result.Files, file.name)
			continue
		}
		// Preserve the source version when it fits Ptah's 10-digit format;
		// otherwise reassign sequentially (order is already normalized), folding
		// the original version into the description so history stays traceable.
		version := migration.Version
		description := migration.Name
		switch {
		case migration.Repeatable:
			// Imported once, as a one-time migration ordered after every
			// versioned one (Normalize sorts repeatables last). A later content
			// change in the source becomes a new Ptah migration rather than a
			// re-run.
			maxVersion++
			version = maxVersion
			description = "repeatable_" + migration.Name
		case remap:
			version = int64(index + 1)
			description = fmt.Sprintf("v%d_%s", migration.Version, migration.Name)
			maxVersion = version
		default:
			maxVersion = max(maxVersion, version)
		}
		if sanitizedDescriptionIsEmpty(description) {
			description = fallbackMigrationName
		}
		up, down, err := plannedPair(migration, version, description)
		if err != nil {
			return nil, err
		}
		planned = append(planned, up, down)
		result.Files = append(result.Files, up.name, down.name)
	}

	// An import that left files behind must not come out checksum-clean and
	// indistinguishable from a complete one. ptah.sum over the surviving subset
	// is the laundering stokaro/ptah#1095 closed for tampered source
	// directories, reached through a different door: the directory validates
	// clean and the missing SQL leaves no trace (stokaro/ptah#2231).
	// A dry run answers with the declines instead.
	if blocking := BlockingDeclines(declined); len(blocking) > 0 && !opts.AllowPartial && !opts.DryRun {
		return nil, &PartialImportError{Declined: blocking}
	}

	if err := checkTarget(outDir, planned); err != nil {
		return nil, err
	}
	if opts.DryRun {
		return result, nil
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, fmt.Errorf("create output directory: %w", err)
	}
	written := make([]string, 0, len(planned))
	for _, file := range planned {
		path := filepath.Join(outDir, file.name)
		if err := os.WriteFile(path, file.content, 0o644); err != nil { // #nosec G306 -- migration files are shared, 0644 like the rest
			cleanupFiles(outDir, written)
			return nil, fmt.Errorf("write %q: %w", file.name, err)
		}
		written = append(written, file.name)
	}

	if _, err := migratesum.WriteWithFormat(outDir, migrationfile.DirFormatPtah); err != nil {
		cleanupFiles(outDir, written)
		return nil, fmt.Errorf("write integrity file: %w", err)
	}
	sumName, err := migratesum.FileNameForFormat(migrationfile.DirFormatPtah)
	if err != nil {
		return nil, err
	}
	result.SumFile = sumName
	return result, nil
}

// checkTarget refuses an outDir that cannot take planned. It writes nothing, so a
// dry run gives the same answer as the import.
func checkTarget(outDir string, planned []plannedFile) error {
	if err := verifyTarget(outDir); err != nil {
		return err
	}
	for _, file := range planned {
		if _, err := os.Stat(filepath.Join(outDir, file.name)); err == nil {
			return fmt.Errorf("refusing to overwrite existing migration file %q in %s", file.name, outDir)
		}
	}
	return nil
}

// verifyTarget refuses an output directory whose files do not match its
// ptah.sum. A directory that does not exist or has no ptah.sum passes.
func verifyTarget(outDir string) error {
	result, hashed, err := migratesum.VerifyHashed(os.DirFS(outDir), migrationfile.DirFormatPtah)
	if err != nil {
		return fmt.Errorf("verify output directory %s: %w", outDir, err)
	}
	if hashed && !result.OK() {
		return fmt.Errorf("refusing to import into %s, because writing ptah.sum again would hide this:\n%s",
			outDir, result.Describe())
	}
	return nil
}

// importsRepeatablesOnChange reads [Options.Repeatables], refusing a value it
// does not define.
func importsRepeatablesOnChange(mode RepeatableImport) (bool, error) {
	switch mode {
	case "", RepeatablesOnce:
		return false, nil
	case RepeatablesOnChange:
		return true, nil
	default:
		return false, fmt.Errorf("unknown repeatable import mode %q: use %q or %q",
			mode, RepeatablesOnce, RepeatablesOnChange)
	}
}

// repeatableIdentityUnsafeRE matches each character a repeatable identity
// does not take.
var repeatableIdentityUnsafeRE = regexp.MustCompile(`[^A-Za-z0-9_-]`)

// plannedPair is the up and down file of one versioned migration at version
// under description.
func plannedPair(migration SourceMigration, version int64, description string) (up, down plannedFile, err error) {
	upName := migrationfile.FileName(version, description, "up")
	downName := migrationfile.FileName(version, description, "down")
	// Ptah's reader is strict (exactly 10 digits, non-empty name); confirm the
	// generated names round-trip before committing to writing anything.
	for _, name := range []string{upName, downName} {
		if _, err := migrationfile.ParseFileName(name); err != nil {
			return plannedFile{}, plannedFile{}, fmt.Errorf(
				"cannot import migration %q as Ptah file %q: %w", migration.Name, name, err)
		}
	}
	downSQL := downFileSQL(migration)
	upSQL := migration.UpSQL
	if migration.UpNoTransaction {
		upSQL = addImportedNoTransactionDirective(upSQL)
	}
	if migration.DownNoTransaction {
		downSQL = addImportedNoTransactionDirective(downSQL)
	}
	return plannedFile{upName, []byte(terminatedSQL(upSQL))}, plannedFile{downName, []byte(terminatedSQL(downSQL))}, nil
}

// repeatableIdentities maps each Ptah repeatable identity an import planned,
// folded to lower case, to the source name that produced it.
type repeatableIdentities map[string]string

// plan is migration as a Ptah repeatable file. Two source names that differ
// only in a replaced character or in letter case would land on one identity,
// and the second write would replace the first, so the second is refused.
func (r repeatableIdentities) plan(migration SourceMigration) (plannedFile, error) {
	file, err := plannedRepeatableFile(migration)
	if err != nil {
		return plannedFile{}, err
	}
	folded := strings.ToLower(file.name)
	if previous, ok := r[folded]; ok {
		return plannedFile{}, fmt.Errorf("cannot import repeatable migrations %q and %q: both become %s",
			previous, migration.Name, file.name)
	}
	r[folded] = migration.Name
	return file, nil
}

// plannedRepeatableFile is a source repeatable migration as a Ptah repeatable
// file. A repeatable migration has no rollback, so a source one that carries
// one is refused rather than imported without it.
func plannedRepeatableFile(migration SourceMigration) (plannedFile, error) {
	if migration.DownSQL != "" {
		return plannedFile{}, fmt.Errorf(
			"cannot import repeatable migration %q as a Ptah repeatable migration: it carries a rollback, "+
				"and a Ptah repeatable migration has none", migration.Name)
	}
	name := migrationfile.RepeatableFileName(repeatableIdentityUnsafeRE.ReplaceAllString(migration.Name, "_"))
	if _, err := migrationfile.ParseRepeatableFileName(name); err != nil {
		return plannedFile{}, fmt.Errorf("cannot import repeatable migration %q: %w", migration.Name, err)
	}
	upSQL := migration.UpSQL
	if migration.UpNoTransaction {
		upSQL = addImportedNoTransactionDirective(upSQL)
	}
	return plannedFile{name, []byte(terminatedSQL(upSQL))}, nil
}

// terminatedSQL gives a migration body the line terminator a text file's last
// line has.
//
// Where the body comes from decides whether it already has one. golang-migrate
// and Flyway hand over whole files, which end with a newline because an editor
// wrote them. Goose and dbmate hand over a section carved out of a larger file,
// and the section ends wherever its last statement did -- at `END;` for a
// statement block, with nothing after it. Written verbatim that is a file git
// reports as "\ No newline at end of file", and one that every line-oriented
// reader has to special-case: `cat` of it runs into whatever comes next.
//
// Nothing is collapsed. A body that already ends with one newline or several
// keeps exactly what it had, so this changes only the files that were missing
// a terminator.
func terminatedSQL(body string) string {
	if body == "" || strings.HasSuffix(body, "\n") {
		return body
	}
	return body + "\n"
}

func addImportedNoTransactionDirective(sql string) string {
	return "-- +ptah " + migrationfile.DirectiveNoTransaction + "\n" + sql
}

// needsVersionRemap reports whether any non-repeatable version falls outside
// Ptah's representable 10-digit range, forcing a sequential reassignment.
func needsVersionRemap(migrations []SourceMigration) bool {
	for _, migration := range migrations {
		if migration.Repeatable {
			continue
		}
		if migration.Version < 1 || migration.Version > maxPtahVersion {
			return true
		}
	}
	return false
}

func sanitizedDescriptionIsEmpty(name string) bool {
	sanitized := descSanitizeRE.ReplaceAllString(strings.ReplaceAll(strings.ToLower(name), " ", "_"), "")
	return sanitized == ""
}

func cleanupFiles(dir string, names []string) {
	for _, name := range names {
		_ = os.Remove(filepath.Join(dir, name))
	}
}
