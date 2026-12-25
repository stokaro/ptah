// Package atlasmigrateimport converts migration directories from
// Atlas-supported tools (golang-migrate, Goose, Flyway, Liquibase, dbmate) to
// Atlas single-file migration layout.
//
// It is the shared format-loading layer for both apply-side and import-side
// Atlas commands. LoadFS converts a caller-owned filesystem snapshot into
// in-memory Atlas single-file entries; LoadDir securely snapshots a local
// directory first. Import writes converted entries plus atlas.sum. Conventional
// Liquibase formatted-SQL names require an import-only adapter that splits each
// changeset into a numbered Atlas migration; direct foreign-format apply keeps
// its existing per-file behavior. Because Atlas single-file migrations are
// up-only, conversion keeps each migration's up SQL and cannot carry its
// down/rollback section; [Result.DroppedRollbacks] names each rollback left
// behind, so the loss is reported rather than silent.
package atlasmigrateimport

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"ptah.run/atlascompat"
	"ptah.run/internal/dbmatesql"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/goosesql"
	"ptah.run/internal/lexer"
	"ptah.run/internal/liquibaserun"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlscript"
	"ptah.run/migration/importer"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Format is a supported source migration directory format.
type Format string

const (
	FormatAtlas         Format = "atlas"
	FormatGolangMigrate Format = "golang-migrate"
	FormatGoose         Format = "goose"
	FormatFlyway        Format = "flyway"
	FormatLiquibase     Format = "liquibase"
	FormatDBMate        Format = "dbmate"
)

// Options configures a migration directory import.
type Options struct {
	FromURL   string
	ToURL     string
	DirFormat string
	// Now is the time of the import, which decides the file names: every name
	// sorts before the version a new migration gets at that time. The zero
	// value reads the clock when the import writes.
	Now time.Time
}

// Result describes the files written by Import.
type Result struct {
	Files   []string
	SumFile string
	// DroppedRollbacks names each rollback the conversion could not carry, in
	// directory order, and a Liquibase changeset's in changelog order within
	// its file.
	//
	// An Atlas single-file migration is up-only, so a source layout's undo file
	// or down section has nowhere to go. Dropping it is the conversion's
	// documented shape; dropping it in silence would leave an operator no way
	// to learn their undo scripts stayed behind (stokaro/ptah#3116,
	// stokaro/ptah#3753).
	DroppedRollbacks []DroppedRollback
	// SkippedChangesets are the Liquibase changesets left out because their
	// `ignore` is true. Liquibase never runs or records such a changeset, so
	// leaving it out keeps the history; the caller still names each one.
	SkippedChangesets []importer.SkippedChangeset
	// RenumberedVersions names each source version the import wrote with another
	// spelling, in the order the migrations run.
	RenumberedVersions []RenumberedVersion
}

type localDirURL struct {
	Dir   string
	Query url.Values
}

// Entry is one migration file converted to Atlas single-file layout. Name is
// the Atlas file name (for example "1_init.sql") and Data is the normalized,
// up-only SQL body.
type Entry struct {
	Name string
	Data []byte
	// Source is the path of the file the entry was converted from, relative
	// to the source directory, such as "1_init.up.sql" for a golang-migrate
	// file, and SourceData is that file as read. Both are empty for an entry
	// imported from a serialized Liquibase changelog, which is one changeset
	// rather than one file; a Liquibase formatted SQL file is one entry and
	// sets both.
	Source     string
	SourceData []byte
}

// DroppedRollback is one rollback an import into the Atlas single-file layout
// could not carry.
type DroppedRollback struct {
	// Path is the source file that held the rollback, relative to the source
	// directory.
	Path string
	// Changeset is the Liquibase changeset the rollback belongs to, as
	// author:id. It is empty for the other layouts, whose rollback belongs to
	// a whole file.
	Changeset string
}

// Loaded is a source migration directory read and converted to in-memory Atlas
// single-file entries. It is produced by LoadFS or LoadDir and shared by the
// import (write) path and the apply (in-memory execution) path.
type Loaded struct {
	// Format is the resolved source format the entries were converted from.
	Format Format
	// Dir is the resolved source directory the entries were read from.
	Dir string
	// Entries are the converted Atlas single-file migrations, sorted by name.
	Entries []Entry
	// Skipped are the Liquibase changesets left out because Liquibase never
	// runs them. Only the import reads a changelog changeset by changeset, so
	// only it fills this.
	Skipped []importer.SkippedChangeset
	// DroppedRollbacks are the rollbacks the entries do not carry. Only the
	// import reports them, so only it fills this.
	DroppedRollbacks []DroppedRollback
	// RenumberedVersions are the source versions the entries spell in another
	// way. Only the import names files anew, so only it fills this.
	RenumberedVersions []RenumberedVersion
}

// RenamedSources maps the name of each converted entry to the file it was
// converted from, for the entries whose name differs from that file's: a
// golang-migrate `1_a.up.sql` executes as `1_a.sql`, and a Flyway
// `V1.5__b.sql` as a numeric Atlas file. A report names such a file as the
// directory holds it. It returns nil when the conversion renamed nothing.
func (l *Loaded) RenamedSources() map[string]string {
	var renamed map[string]string
	for _, entry := range l.Entries {
		if entry.Source == "" || entry.Source == entry.Name {
			continue
		}
		if renamed == nil {
			renamed = make(map[string]string)
		}
		renamed[entry.Name] = entry.Source
	}
	return renamed
}

// FS returns an in-memory fs.FS containing the converted Atlas single-file
// migrations. The result is suitable for migrator.NewFSMigrator with
// migrationfile.DirFormatAtlas. It contains no atlas.sum, which is correct:
// external source formats carry no Atlas integrity file, so the Atlas migrator
// derives each revision checksum from the converted up SQL instead.
func (l *Loaded) FS() fs.FS {
	return newMemFS(l.Entries)
}

// Atlas CE identifies a Flyway migration by an opaque version STRING — the
// token between the prefix letter and the "__" separator — and orders the
// directory by that token scored into numeric components. Ptah's migrator
// identifies a migration by an int64, so converting a Flyway directory means
// projecting CE's version space onto int64. The projection below is the whole
// reason the two cannot be identical, and every constant in it was chosen
// against the pinned oracle:
//
//   - CE emits the surviving baseline FIRST, ahead of version order, so a
//     baseline is not orderable against the survivors by its own components.
//     B10__base.sql runs before V2__x.sql. Bands, not arithmetic, carry that.
//   - CE gives EVERY repeatable the empty version, whatever its token: R__a.sql,
//     R1__a.sql and Rfoo.sql all execute as version "". Two of them in one
//     directory is a duplicate CE cannot execute, so one reserved slot at the
//     top is exactly the right shape.
//   - CE distinguishes version tokens that score to the same components —
//     Vx__a.sql and Vy__b.sql both score {0} and both execute, ordered by walk
//     position. No function of a single file can reproduce that, so the
//     ordering key carries a small tie budget filled in walk order.
const (
	// flywayComponentSlot is the fixed width of one trailing version component.
	// 0 encodes "this component is absent" and 1..100 encode the values 0..99.
	// The absent code is what keeps V1 ordered strictly BEFORE V1.0: CE compares
	// components element-wise and then by count, so zero-extending the shorter
	// token would collapse a pair the oracle keeps distinct and ordered.
	flywayComponentSlot = 101
	// flywayMaxComponents is how many components the ordering key carries.
	flywayMaxComponents = 3
	// flywayTieSlots is how many files sharing one ordering key can still be
	// told apart, filled in the walk order CE breaks such ties by. Only the
	// pathological class needs it — tokens that score identically without being
	// equal, such as "x" and "y", or "1" and "01".
	flywayTieSlots = 4
	// flywayBandSize splits int64 into a baseline band and a versioned band, so
	// the baseline sorts below every survivor regardless of its own version.
	flywayBandSize = math.MaxInt64 / 2
	// flywayVersionedBand is where non-baseline versioned migrations start.
	flywayVersionedBand = flywayBandSize
	// flywayRepeatableVersion is the reserved slot every repeatable lands on, at
	// the very top because CE emits repeatables after every versioned file.
	flywayRepeatableVersion = math.MaxInt64
	// flywayMaxTrailingKey is the largest contribution the two trailing slots can
	// make to an ordering key, both holding component 99.
	flywayMaxTrailingKey = (flywayComponentSlot-1)*flywayComponentSlot + (flywayComponentSlot - 1)
	// flywayMaxLeadingComponent is what is left for the leading component once
	// the bands, the trailing slots and the tie budget are taken out. It stays
	// above 99999999999999, so the 14-digit yyyyMMddHHmmss timestamps Flyway
	// projects commonly use are all representable.
	//
	// The bound accounts for the trailing slots and the tie budget rather than
	// only for the band width. Dropping either term lets a leading component
	// just under the limit push the whole key past flywayBandSize, and a
	// versioned migration one band up from there overflows int64 into a negative
	// version — silently, since nothing else range-checks the result.
	flywayMaxLeadingComponent = ((flywayBandSize-flywayTieSlots)/flywayTieSlots-flywayMaxTrailingKey)/
		(flywayComponentSlot*flywayComponentSlot) - 1
)

var (
	// golangMigrateFileRe takes the names golang-migrate runs, whose description
	// may be empty: 3_.up.sql is version 3, and 3.up.sql is not a migration.
	golangMigrateFileRe = regexp.MustCompile(`^([0-9]+)_(.*)\.(up|down)\.sql$`)
	gooseGoFileRe       = regexp.MustCompile(`^[0-9]+_.+\.go$`)
	liquibaseRootRe     = regexp.MustCompile(`(?m)<databaseChangeLog|"databaseChangeLog"|^\s*databaseChangeLog\s*:`)
	// numberedSQLFileRe takes a version with or without a description:
	// 20240101120000.sql is a migration to dbmate, and to the community binary in
	// every layout.
	numberedSQLFileRe = regexp.MustCompile(`^([0-9]+)(?:_(.*))?\.sql$`)
	unsafeNameRe      = regexp.MustCompile(`[^A-Za-z0-9_.-]`)
)

var liquibaseChangelogExtensions = map[string]bool{
	".json": true,
	".xml":  true,
	".yaml": true,
	".yml":  true,
}

// CapturedImport is an import whose source directory has been resolved and
// snapshotted, but not yet converted or written.
//
// It exists so a caller can verify the SOURCE directory's integrity file
// between the read and the write. `ptah-compat migrate import` gates on
// atlas.sum the way every other verb that reads a migration directory does
// (stokaro/ptah#1095), and the gate is only worth anything if it runs before
// [CapturedImport.Write] creates the target directory: a conversion that has
// already written the destination and hashed it launders the tampered source
// into a directory that verifies clean.
//
// Source is the immutable snapshot, so the bytes that are verified are the same
// bytes that are converted. Re-reading the directory after the gate would leave
// the window between the two reads open.
type CapturedImport struct {
	// Format is the resolved source layout, which decides both the files the
	// source's atlas.sum covers and how they convert.
	Format Format
	// FromDir is the resolved local source directory.
	FromDir string
	// ToDir is the resolved local target directory.
	ToDir string
	// Source is the captured source directory: every file the format's Atlas
	// integrity file covers, plus everything the converter reads.
	Source fsnapshot.Snapshot
	// now is [Options.Now].
	now time.Time
}

// Import converts a local source migration directory to Atlas single-file
// migrations and writes atlas.sum in the target directory.
//
// It is [CaptureImport] followed immediately by [CapturedImport.Write], with
// nothing in between. A caller that enforces source integrity must call the two
// halves itself and gate between them; see [CapturedImport].
func Import(ctx context.Context, opts Options) (*Result, error) {
	if ctx == nil {
		return nil, errors.New("migration import requires a context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	captured, err := CaptureImport(opts)
	if err != nil {
		return nil, err
	}
	return captured.Write(ctx)
}

// CaptureImport resolves an import's source URL, target URL and source format,
// then captures the source directory once. It opens no target directory and
// writes nothing, so a caller may refuse the import after it returns without
// having left anything behind.
func CaptureImport(opts Options) (*CapturedImport, error) {
	from, err := parseLocalDirURL(defaultString(opts.FromURL, "file://migrations"))
	if err != nil {
		return nil, fmt.Errorf("import --from: %w", err)
	}
	to, err := parseLocalDirURL(defaultString(opts.ToURL, "file://migrations"))
	if err != nil {
		return nil, fmt.Errorf("import --to: %w", err)
	}
	format, err := sourceFormat(from.Query.Get("format"), opts.DirFormat)
	if err != nil {
		return nil, err
	}
	// Importing a directory that is already in the target format is a no-op
	// dressed as work: it copies files and writes a fresh sum over a directory
	// whose previous contents nothing verified.
	//
	// Measured on the pinned community binary, which refuses it with this
	// wording. Both spellings that resolve to atlas -- the default with no
	// format given, and an explicit `?format=atlas` -- exit 1 there and exited
	// 0 here, which is the direction that lets a mistake pass silently.
	//
	// It stays AHEAD of the capture. The community binary opens the source
	// first, so a tampered atlas-format source is refused there for its checksum
	// and here for its format; both exit 1 and neither writes anything, and
	// moving the capture ahead of this line would only trade one refusal message
	// for another while changing what a nonexistent --from reports.
	if format == FormatAtlas {
		return nil, fmt.Errorf("cannot import a migration directory already in %q format", string(FormatAtlas))
	}

	snapshot, err := captureDir(from.Dir, format)
	if err != nil {
		return nil, err
	}
	return &CapturedImport{
		Format:  format,
		FromDir: from.Dir,
		ToDir:   to.Dir,
		Source:  snapshot,
		now:     opts.Now,
	}, nil
}

// Write converts the captured source and writes the Atlas single-file
// migrations plus atlas.sum into the target directory. It reads only the
// captured bytes, never the source directory again.
// A missing or canceled context is refused before conversion starts; cancellation
// during conversion is checked again before creating the target directory.
func (c *CapturedImport) Write(ctx context.Context) (*Result, error) {
	if ctx == nil {
		return nil, errors.New("migration import requires a context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := c.now
	if now.IsZero() {
		now = time.Now()
	}
	loaded, err := loadCapturedForImport(ctx, c.Source, c.FromDir, c.Format, now)
	if err != nil {
		return nil, err
	}
	entries := loaded.Entries
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(c.ToDir, 0o755); err != nil {
		return nil, fmt.Errorf("create target migration directory %s: %w", c.ToDir, err)
	}

	if err := preflightTarget(c.FromDir, c.ToDir, c.Format, entries); err != nil {
		return nil, err
	}

	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		target := filepath.Join(c.ToDir, entry.Name)
		// Migration files are committed and shared, so 0644 matches generated
		// migration/sum files elsewhere in Ptah.
		if err := os.WriteFile(target, entry.Data, 0o644); err != nil { // #nosec G306 -- migration files are intended to be shared.
			return nil, fmt.Errorf("write imported migration %s: %w", target, err)
		}
		files = append(files, target)
	}
	sum, err := atlascompat.WriteSum(c.ToDir, migrationfile.DirFormatAtlas)
	if err != nil {
		return nil, err
	}
	sumFile := filepath.Join(c.ToDir, atlascompat.AtlasSumFileName)
	if len(sum.Entries) != len(entries) {
		return nil, fmt.Errorf("atlas.sum contains %d entries, want %d", len(sum.Entries), len(entries))
	}
	return &Result{
		Files:              files,
		SumFile:            sumFile,
		DroppedRollbacks:   loaded.DroppedRollbacks,
		SkippedChangesets:  loaded.Skipped,
		RenumberedVersions: loaded.RenumberedVersions,
	}, nil
}

// droppedRollbackFiles names the source files carrying a rollback the Atlas
// single-file conversion leaves behind, for the layouts other than Liquibase,
// whose rollback belongs to a whole file. A Liquibase rollback belongs to a
// changeset, and the Liquibase readings name it themselves.
//
// It asks each layout's own recognizer rather than a second table of markers:
// the goose pragma parser, the dbmate directive parser, the Flyway sum-file
// classifier and the golang-migrate name pattern all already answer "what is
// this line, or this file". Only the accumulation is new.
func droppedRollbackFiles(fsys fs.FS, format Format) ([]DroppedRollback, error) {
	files, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read source migration directory: %w", err)
	}
	var dropped []DroppedRollback
	for _, file := range files {
		if file.IsDir() {
			continue
		}
		carries, err := fileCarriesDroppedRollback(fsys, file.Name(), format)
		if err != nil {
			return nil, err
		}
		if carries {
			dropped = append(dropped, DroppedRollback{Path: file.Name()})
		}
	}
	slices.SortFunc(dropped, func(a, b DroppedRollback) int { return strings.Compare(a.Path, b.Path) })
	return dropped, nil
}

// fileCarriesDroppedRollback answers the question for one source file.
func fileCarriesDroppedRollback(fsys fs.FS, name string, format Format) (bool, error) {
	switch format {
	case FormatGolangMigrate:
		match := golangMigrateFileRe.FindStringSubmatch(name)
		return match != nil && match[3] == "down", nil
	case FormatFlyway:
		parsed, ok := parseFlywaySumFile(name)
		return ok && parsed.kind == flywaySumUndo, nil
	case FormatGoose, FormatDBMate:
		if !numberedSQLFileRe.MatchString(name) {
			return false, nil
		}
		data, err := readRawImportSQLFile(fsys, name)
		if err != nil {
			return false, err
		}
		return sourceBodyCarriesRollback(string(data), format), nil
	default:
		return false, nil
	}
}

// sourceBodyCarriesRollback reports whether a file body holds rollback SQL, as
// its own layout marks one.
//
// Blank sections do not count. A goose file whose `-- +goose Down` section is
// empty loses nothing on conversion, and reporting it would teach an operator to
// ignore the report.
func sourceBodyCarriesRollback(body string, format Format) bool {
	switch format {
	case FormatGoose:
		return gooseBodyCarriesRollback(body)
	case FormatDBMate:
		// A file Split refuses is one the conversion refuses as well.
		sections, _ := dbmatesql.Split(body)
		return slices.ContainsFunc(sections, func(section dbmatesql.Section) bool {
			return section.Direction == dbmatesql.Down && strings.TrimSpace(section.SQL) != ""
		})
	default:
		return false
	}
}

func gooseBodyCarriesRollback(body string) bool {
	inRollback := false
	for line := range strings.SplitSeq(body, "\n") {
		pragma, ok := goosePragmaOf(line)
		switch {
		case pragma == goosePragmaDown:
			inRollback = true
		case pragma == goosePragmaUp:
			inRollback = false
		case !ok && inRollback && strings.TrimSpace(line) != "":
			return true
		}
	}
	return false
}

// liquibaseNumberedRollbacks names the changesets of the numbered
// formatted-SQL files, copied whole, whose rollback the copy leaves out: one
// that runs something, SQL or another changeset's changes. A rollback of
// "empty" or "not required" runs nothing, and a copy that leaves it out loses
// nothing.
func liquibaseNumberedRollbacks(fsys fs.FS, names []string) ([]DroppedRollback, error) {
	var dropped []DroppedRollback
	for _, name := range slices.Sorted(slices.Values(names)) {
		data, err := readRawImportSQLFile(fsys, name)
		if err != nil {
			return nil, err
		}
		changelog, err := liquibaserun.ReadFormattedSQL(name, string(data))
		if err != nil {
			return nil, err
		}
		for _, changeset := range changelog.Changesets {
			kind := changeset.Rollback.Kind()
			if kind == liquibaserun.SQLRollback || kind == liquibaserun.ChangesetRollback {
				dropped = append(dropped, DroppedRollback{Path: name, Changeset: changeset.Name()})
			}
		}
	}
	return dropped, nil
}

// liquibaseSplitRollbacks names the changesets whose rollback the changeset
// parser read and the Atlas migration it became leaves out. The down is what
// Liquibase runs to roll the changeset back, written or derived, and it is
// empty when that is nothing.
func liquibaseSplitRollbacks(migrations []importer.SourceMigration) []DroppedRollback {
	var dropped []DroppedRollback
	for _, migration := range migrations {
		if migration.DownSQL != "" {
			dropped = append(dropped, DroppedRollback{Path: migration.Path, Changeset: migration.Changeset})
		}
	}
	return dropped
}

// loadCapturedForImport reads the source as an import does, and names the result
// with [nameImported]. A direct apply keeps the names [LoadFS] gives.
//
// It also adds the one format adapter that belongs only to the persisted Atlas
// output. A conventional Liquibase SQL name carries no numeric migration version,
// so every covered SQL file must be parsed as formatted SQL and each changeset
// assigned a version in changelog order. Direct foreign-format apply continues
// through loadCaptured and preserves its per-file behavior.
func loadCapturedForImport(
	ctx context.Context,
	snapshot fsnapshot.Snapshot,
	dir string,
	format Format,
	now time.Time,
) (*Loaded, error) {
	read, err := readForImport(ctx, snapshot, dir, format)
	if err != nil {
		return nil, err
	}
	entries, renumbered, err := nameImported(read.migrations, now)
	if err != nil {
		return nil, err
	}
	return &Loaded{
		Format: format, Dir: dir, Entries: entries,
		Skipped: read.skipped, DroppedRollbacks: read.dropped, RenumberedVersions: renumbered,
	}, nil
}

// importReading is what the import reading of a source directory produced.
type importReading struct {
	migrations []importedMigration
	skipped    []importer.SkippedChangeset
	dropped    []DroppedRollback
}

func readForImport(ctx context.Context, snapshot fsnapshot.Snapshot, dir string, format Format) (importReading, error) {
	if format == FormatLiquibase {
		return readLiquibaseForImport(ctx, snapshot, dir)
	}
	var read importReading
	var err error
	if format == FormatFlyway {
		read.migrations, err = flywayImported(snapshot)
	} else {
		read.migrations, err = importedFiles(snapshot, dir, format)
	}
	if err != nil {
		return importReading{}, err
	}
	if len(read.migrations) == 0 {
		return importReading{}, noImportableMigrations(dir, format)
	}
	// The SOURCE snapshot, not the converted entries: those are up-only, so they
	// carry no rollback at all.
	read.dropped, err = droppedRollbackFiles(snapshot, format)
	if err != nil {
		return importReading{}, err
	}
	return read, nil
}

// importedFiles is the migrations of a layout with one migration per file.
func importedFiles(snapshot fsnapshot.Snapshot, dir string, format Format) ([]importedMigration, error) {
	loaded, err := loadCaptured(snapshot, dir, format)
	if err != nil {
		return nil, err
	}
	return importedFromEntries(loaded.Entries, format), nil
}

func readLiquibaseForImport(ctx context.Context, snapshot fsnapshot.Snapshot, dir string) (importReading, error) {
	// Serialized changelogs are converted HERE rather than in loadCaptured,
	// which is also the direct-apply reading and deliberately keeps one entry
	// per file. A changelog carries no version in its file name, so only the
	// import path -- which assigns versions anyway -- can read one
	// (stokaro/ptah#1629).
	//
	// This runs before the covered-name check because SumFileNames lists only
	// *.sql: a directory of nothing but changelogs covers no file at all, and
	// would otherwise fall through to the direct reading and be refused.
	changelogs, err := snapshotLiquibaseChangelogNames(snapshot)
	if err != nil {
		return importReading{}, err
	}
	if len(changelogs) > 0 {
		return readLiquibaseChangelogs(ctx, snapshot, changelogs)
	}
	covered, err := SumFileNames(snapshot, FormatLiquibase)
	if err != nil {
		return importReading{}, err
	}
	if !slices.ContainsFunc(covered, func(name string) bool {
		return !numberedSQLFileRe.MatchString(name)
	}) {
		migrations, err := importedFiles(snapshot, dir, FormatLiquibase)
		if err != nil {
			return importReading{}, err
		}
		dropped, err := liquibaseNumberedRollbacks(snapshot, covered)
		if err != nil {
			return importReading{}, err
		}
		return importReading{migrations: migrations, dropped: dropped}, nil
	}
	return readConventionalLiquibase(ctx, snapshot, covered)
}

func noImportableMigrations(dir string, format Format) error {
	return fmt.Errorf("no importable migration files found in %s for format %q", dir, format)
}

func readConventionalLiquibase(
	ctx context.Context,
	snapshot fsnapshot.Snapshot,
	covered []string,
) (importReading, error) {
	// A directory holding a serialized changelog never reaches this path: it is
	// taken by the changelog branch of readLiquibaseForImport, which refuses a
	// directory mixing the two shapes rather than reading half of it.
	parser, err := importer.ParserByName(string(FormatLiquibase))
	if err != nil {
		return importReading{}, err
	}

	var read importReading
	for _, name := range covered {
		singleFile, err := fsnapshot.CaptureMatching(snapshot, func(candidate string, _ fs.DirEntry) bool {
			return candidate == name
		})
		if err != nil {
			return importReading{}, fmt.Errorf("isolate liquibase source file %s: %w", name, err)
		}
		parsed, err := parser.Parse(ctx, singleFile)
		if err != nil {
			return importReading{}, fmt.Errorf("parse liquibase source file %s: %w", name, err)
		}
		if err := read.addChangesets(parsed, name); err != nil {
			return importReading{}, err
		}
	}
	return read, nil
}

// addChangesets adds the changesets of parsed, which was read from source. A
// changeset has no version: its identity becomes the description, and
// [nameImported] numbers it.
func (r *importReading) addChangesets(parsed *importer.ParseResult, source string) error {
	r.skipped = append(r.skipped, parsed.Skipped...)
	r.dropped = append(r.dropped, liquibaseSplitRollbacks(parsed.Migrations)...)
	for _, migration := range parsed.Migrations {
		identity := sanitizeName(migration.Name)
		if identity == "" {
			return fmt.Errorf(
				"liquibase changeset identity %q in %s cannot be represented in an Atlas migration file name",
				migration.Name, source,
			)
		}
		r.migrations = append(r.migrations, importedMigration{
			description: identity, data: liquibaseMigrationSQL(migration),
		})
	}
	return nil
}

// liquibaseMigrationSQL is the Atlas file body for one Liquibase changeset: its
// up SQL, marked as a no-transaction migration when the changeset set
// runInTransaction to false.
func liquibaseMigrationSQL(migration importer.SourceMigration) []byte {
	data := normalizeSQL([]byte(migration.UpSQL))
	if migration.UpNoTransaction && data != nil {
		return addAtlasNoTransactionDirective(data)
	}
	return data
}

// LoadDir securely snapshots the source migration directory at dir and
// converts it to in-memory Atlas single-file entries. A source that yields no
// importable migration is an error here, because the only caller is the import
// (write) path: importing nothing would write an empty target directory and
// report success.
func LoadDir(dir string, format Format) (*Loaded, error) {
	snapshot, err := captureDir(dir, format)
	if err != nil {
		return nil, err
	}
	return loadCaptured(snapshot, dir, format)
}

// captureDir securely snapshots the source migration directory at dir. It is
// the read half of [LoadDir], split out so the import path can verify the
// snapshot's integrity file before anything converts or writes it.
func captureDir(dir string, format Format) (fsnapshot.Snapshot, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fsnapshot.Snapshot{}, fmt.Errorf("read source migration directory %s: %w", dir, err)
	}
	snapshot, captureErr := CaptureFS(root.FS(), format)
	closeErr := root.Close()
	if captureErr != nil {
		if closeErr != nil {
			captureErr = errors.Join(captureErr, fmt.Errorf("close source migration directory: %w", closeErr))
		}
		return fsnapshot.Snapshot{}, fmt.Errorf("read source migration directory %s: %w", dir, captureErr)
	}
	if closeErr != nil {
		return fsnapshot.Snapshot{}, fmt.Errorf("close source migration directory: %w", closeErr)
	}
	return snapshot, nil
}

// loadCaptured converts an already-captured source snapshot, refusing a source
// that yields no importable migration. It takes a source whose file names do not
// sort in the order of its versions, because the import names the files anew.
func loadCaptured(snapshot fsnapshot.Snapshot, dir string, format Format) (*Loaded, error) {
	loaded, err := convertFS(snapshot, dir, format)
	if err != nil {
		return nil, err
	}
	if len(loaded.Entries) == 0 {
		return nil, noImportableMigrations(dir, format)
	}
	return loaded, nil
}

// CaptureFS captures the files that define a source directory in format:
// the root-level files the converter reads, plus everything the format's Atlas
// integrity file covers. Unsupported Goose and Liquibase inputs remain in the
// immutable snapshot so LoadFS can reject them instead of silently ignoring
// them.
//
// The snapshot is also what an apply-time integrity gate verifies, which is why
// it holds both halves rather than only what conversion consumes. Two files it
// captures are read by nothing else:
//
//   - atlas.sum. A directory written by another migration tool still carries
//     the Atlas integrity file beside its own migrations, and a snapshot
//     without it has nothing to verify against.
//   - For Flyway, nested *.sql files. Flyway is the one format whose covered
//     set reaches below the top level (see [SumFileNames]); Atlas CE hashes
//     sub/V2__nested.sql, so a snapshot missing it would recompute a smaller
//     set than the oracle recorded and refuse a directory Atlas CE applies.
//
// The nested selection is deliberately a superset of the covered set — every
// non-hidden nested *.sql rather than only the V/B/R-prefixed ones. A capture
// that is narrower than the selection fails to read a covered file; a wider one
// only carries bytes nothing hashes.
func CaptureFS(fsys fs.FS, format Format) (fsnapshot.Snapshot, error) {
	if fsys == nil {
		return fsnapshot.Snapshot{}, fmt.Errorf("source migration filesystem is required")
	}
	if format == FormatAtlas {
		return migrationsnapshot.CaptureStable(fsys)
	}
	if err := validateExternalFormat(format); err != nil {
		return fsnapshot.Snapshot{}, err
	}
	include := func(name string, _ fs.DirEntry) bool {
		return captureIncluded(format, name)
	}
	first, err := fsnapshot.CaptureMatching(fsys, include)
	if err != nil {
		return fsnapshot.Snapshot{}, err
	}
	second, err := fsnapshot.CaptureMatching(fsys, include)
	if err != nil {
		return fsnapshot.Snapshot{}, err
	}
	if !first.Equal(second) {
		return fsnapshot.Snapshot{}, migrationsnapshot.ErrChangedDuringCapture
	}
	return second, nil
}

func validateExternalFormat(format Format) error {
	switch format {
	case FormatGolangMigrate, FormatGoose, FormatFlyway, FormatLiquibase, FormatDBMate:
		return nil
	case FormatAtlas:
		return nil
	default:
		return fmt.Errorf("unknown migration import format %q", format)
	}
}

// captureIncluded reports whether a source path belongs in the captured
// snapshot of a directory read as format. name is a slash path relative to the
// directory root.
func captureIncluded(format Format, name string) bool {
	if path.Dir(name) != "." {
		return sumCoversNestedFile(format, name)
	}
	if name == atlascompat.AtlasSumFileName {
		return true
	}
	return sourceExtensionIncluded(format, strings.ToLower(path.Ext(name)))
}

func sourceExtensionIncluded(format Format, extension string) bool {
	switch format {
	case FormatGoose:
		return extension == ".sql" || extension == ".go"
	case FormatLiquibase:
		return extension == ".sql" || liquibaseChangelogExtensions[extension]
	case FormatGolangMigrate, FormatFlyway, FormatDBMate:
		return extension == ".sql"
	case FormatAtlas:
		return false
	}
	return false
}

// LoadFS converts one caller-owned migration filesystem into in-memory Atlas
// single-file entries for the given format. It never opens a pathname, writes
// to disk, or opens a database connection. Unknown formats, malformed layouts,
// and unsupported migrations return an error.
//
// A source with NOTHING TO CONVERT is not an error: it returns a Loaded with no
// entries, which executes as "No migration files to execute", exit 0, matching
// the pinned community binary v1.3.0 on an empty directory, one holding only a
// README, and one whose only SQL sits in a subdirectory — with and without
// atlas.sum, all six rows measured (stokaro/ptah#980).
//
// "Nothing to convert" is keyed on the COVERED SET being empty, not on the
// converted entries being empty. A Goose directory holding `1_a.sql` and
// `foo.sql` has a covered set of both files: the community binary applies the
// second one as version "foo", while Ptah has no version to run it under. Leaving
// it out would let apply exit 0 and status report OK for a directory with a
// migration nobody ran, so a covered file that does not convert refuses the whole
// directory by name.
//
// A converted directory runs in file-name order, so LoadFS also refuses a
// golang-migrate or Goose directory whose names do not sort in the order those
// tools run them.
//
// [LoadDir], which feeds the import (write) path, refuses an empty result
// outright: importing nothing would write an empty target and report success.
func LoadFS(fsys fs.FS, display string, format Format) (*Loaded, error) {
	loaded, err := convertFS(fsys, display, format)
	if err != nil {
		return nil, err
	}
	if err := checkNameOrderIsVersionOrder(loaded.Entries, display, format); err != nil {
		return nil, err
	}
	return loaded, nil
}

// convertFS is [LoadFS] without the check of the order.
func convertFS(fsys fs.FS, display string, format Format) (*Loaded, error) {
	if fsys == nil {
		return nil, fmt.Errorf("source migration filesystem is required")
	}
	entries, err := loadEntries(fsys, display, format)
	if err != nil {
		return nil, err
	}
	if err := checkEveryCoveredFileConverts(fsys, display, format, entries); err != nil {
		return nil, err
	}
	// External formats convert each source file to a single up-only Atlas
	// migration whose version is the leading number of the file name. Distinct
	// source names can still collapse to the same Atlas version (for example
	// goose 1_x.sql and 01_x.sql), which the Atlas migrator would otherwise only
	// reject after opening the database. Catch it here, before any database work.
	// The native Atlas format is skipped: it legitimately pairs up/down files
	// under one version and is validated by the migrator's own loader.
	if format != FormatAtlas {
		if err := checkDuplicateConvertedVersions(entries); err != nil {
			return nil, err
		}
	}
	return &Loaded{Format: format, Dir: display, Entries: entries}, nil
}

// checkEveryCoveredFileConverts refuses a directory with a file atlas.sum covers
// and entries do not hold.
func checkEveryCoveredFileConverts(fsys fs.FS, display string, format Format, entries []Entry) error {
	covered, err := SumFileNames(fsys, format)
	if err != nil {
		return err
	}
	converted := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		converted[entry.Source] = struct{}{}
	}
	left := slices.DeleteFunc(covered, func(name string) bool {
		_, ok := converted[name]
		return ok
	})
	if len(left) == 0 {
		return nil
	}
	pattern, remedy := "<number>_<name>.sql", "rename it"
	switch format {
	case FormatGolangMigrate:
		pattern = "<number>_<name>.up.sql"
	case FormatLiquibase:
		remedy = "rename it, or convert the directory with `migrate import`, which reads each changeset"
	}
	return fmt.Errorf("cannot read %s in %s for format %q: a migration file is named %s, and atlas.sum covers this one, "+
		"so it is not left out; %s", strings.Join(left, ", "), display, format, pattern, remedy)
}

// checkNameOrderIsVersionOrder refuses entries that would run in another order
// than the source tool runs them. golang-migrate and Goose read a version as a
// number, and 10_c.sql sorts in front of 2_b.sql.
func checkNameOrderIsVersionOrder(entries []Entry, display string, format Format) error {
	ordered := importedFromEntries(entries, format)
	for i, migration := range ordered {
		if migration.source == entries[i].Source {
			continue
		}
		return fmt.Errorf("cannot run %s in the order of its versions: %s runs %s before %s, and a directory runs here in "+
			"file-name order, which puts %s first; give every version the same number of digits, or convert the "+
			"directory with `migrate import`, which does so",
			display, format, migration.source, entries[i].Source, entries[i].Source)
	}
	return nil
}

func checkDuplicateConvertedVersions(entries []Entry) error {
	seen := make(map[int64]string, len(entries))
	for _, entry := range entries {
		file, err := migrationfile.ParseAtlasFileName(entry.Name)
		if err != nil {
			return fmt.Errorf("converted migration %s is not a valid Atlas migration file name: %w", entry.Name, err)
		}
		if prev, ok := seen[file.Version]; ok {
			return fmt.Errorf("migration files %s and %s map to the same version %d", prev, entry.Name, file.Version)
		}
		seen[file.Version] = entry.Name
	}
	return nil
}

func preflightTarget(fromDir, toDir string, format Format, entries []Entry) error {
	if sameLocalDir(fromDir, toDir) {
		return fmt.Errorf("import --to must be different from --from for format %q", format)
	}
	if err := ensureEmptyMigrationTarget(toDir); err != nil {
		return err
	}

	seenNames := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry.Name == "" {
			return fmt.Errorf("import produced an empty migration file name")
		}
		if _, ok := seenNames[entry.Name]; ok {
			return fmt.Errorf("import produced duplicate migration file name %s", entry.Name)
		}
		seenNames[entry.Name] = struct{}{}
	}
	return nil
}

func ensureEmptyMigrationTarget(dir string) error {
	files, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read target migration directory %s: %w", dir, err)
	}
	for _, file := range files {
		if file.IsDir() {
			continue
		}
		switch {
		case file.Name() == atlascompat.AtlasSumFileName:
			return fmt.Errorf("target migration directory already contains %s: %s", atlascompat.AtlasSumFileName, filepath.Join(dir, file.Name()))
		case filepath.Ext(file.Name()) == ".sql":
			return fmt.Errorf("target migration directory already contains SQL file: %s", filepath.Join(dir, file.Name()))
		}
	}
	return nil
}

func sameLocalDir(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA == nil && errB == nil {
		return filepath.Clean(absA) == filepath.Clean(absB)
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

func parseLocalDirURL(raw string) (localDirURL, error) {
	base, rawQuery, _ := strings.Cut(raw, "?")
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return localDirURL{}, err
	}
	if strings.Contains(base, "://") && !fileurl.Is(base) {
		return localDirURL{}, fmt.Errorf("only local file:// migration directories are supported")
	}
	dir := fileurl.Trim(base)
	if dir == "" {
		dir = "."
	}
	dir, err = url.PathUnescape(dir)
	if err != nil {
		return localDirURL{}, err
	}
	return localDirURL{Dir: filepath.Clean(dir), Query: query}, nil
}

func sourceFormat(queryFormat, dirFormat string) (Format, error) {
	value := strings.TrimSpace(queryFormat)
	if value == "" {
		value = strings.TrimSpace(dirFormat)
	}
	if value == "" {
		value = string(FormatAtlas)
	}
	format := Format(strings.ToLower(value))
	switch format {
	case FormatAtlas, FormatGolangMigrate, FormatGoose, FormatFlyway, FormatLiquibase, FormatDBMate:
		return format, nil
	default:
		return "", fmt.Errorf("unknown migration import format %q", value)
	}
}

func loadEntries(fsys fs.FS, display string, format Format) ([]Entry, error) {
	files, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read source migration directory %s: %w", display, err)
	}
	switch format {
	case FormatAtlas:
		return loadAtlasEntries(fsys, files)
	case FormatGolangMigrate:
		return loadGolangMigrateEntries(fsys, files)
	case FormatGoose:
		return loadGooseEntries(fsys, files)
	case FormatDBMate:
		return loadDirectiveSectionEntries(fsys, files, dbmateUpSQL)
	case FormatLiquibase:
		return loadLiquibaseEntries(fsys, files)
	case FormatFlyway:
		// Flyway does not get the top-level listing: it is the one layout Atlas
		// CE recurses into, and its selection is a state machine over the walk.
		// See loadFlywayEntries.
		return loadFlywayEntries(fsys)
	default:
		return nil, fmt.Errorf("unknown migration import format %q", format)
	}
}

func loadGooseEntries(fsys fs.FS, files []fs.DirEntry) ([]Entry, error) {
	for _, file := range files {
		if !file.IsDir() && gooseGoFileRe.MatchString(file.Name()) {
			return nil, fmt.Errorf("Go-based Goose migration %q is not supported (SQL migrations only)", file.Name())
		}
	}
	return loadDirectiveSectionEntries(fsys, files, gooseUpSQL)
}

// loadLiquibaseEntries reads the FORMATTED-SQL shape, whose changesets are
// marked by `--changeset` directives inside .sql files.
//
// This is the DIRECT-APPLY reading, and it keeps one entry per file: a source
// file's own name is its version, which is what lets `migrate apply --dir` run a
// foreign directory without rewriting it. A serialized changelog carries no such
// name -- its order lives inside the document -- so converting one here would
// have to synthesize versions, and the same directory would then apply under one
// set of versions and import under another.
//
// So a changelog is refused here, by a message naming `migrate import`, which is
// the verb that converts it (stokaro/ptah#1629).
func loadLiquibaseEntries(fsys fs.FS, files []fs.DirEntry) ([]Entry, error) {
	if err := rejectUnsupportedLiquibaseChangelogs(fsys, files); err != nil {
		return nil, err
	}
	return loadDirectiveSectionEntries(fsys, files, liquibaseSQL)
}

// liquibaseChangelogNames lists the serialized changelogs in a source
// directory.
func liquibaseChangelogNames(fsys fs.FS, files []fs.DirEntry) []string {
	var names []string
	for _, file := range files {
		if file.IsDir() || !liquibaseChangelogExtensions[strings.ToLower(filepath.Ext(file.Name()))] {
			continue
		}
		data, err := fs.ReadFile(fsys, file.Name())
		if err != nil {
			continue
		}
		if liquibaseRootRe.Match(data) {
			names = append(names, file.Name())
		}
	}
	return names
}

// snapshotLiquibaseChangelogNames lists the serialized changelogs at the top
// level of a captured source directory.
func snapshotLiquibaseChangelogNames(fsys fs.FS) ([]string, error) {
	files, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read liquibase source directory: %w", err)
	}
	return liquibaseChangelogNames(fsys, files), nil
}

// readLiquibaseChangelogs reads XML, YAML and JSON changelogs through the shared
// parser, which converts the changesets it can, refuses the constructs it cannot
// by name, and refuses a directory mixing changelogs with formatted SQL
// (stokaro/ptah#1629).
func readLiquibaseChangelogs(ctx context.Context, fsys fs.FS, changelogs []string) (importReading, error) {
	parser, err := importer.ParserByName(string(FormatLiquibase))
	if err != nil {
		return importReading{}, err
	}
	parsed, err := parser.Parse(ctx, fsys)
	if err != nil {
		return importReading{}, err
	}
	var read importReading
	if err := read.addChangesets(parsed, strings.Join(changelogs, ", ")); err != nil {
		return importReading{}, err
	}
	return read, nil
}

func rejectUnsupportedLiquibaseChangelogs(fsys fs.FS, files []fs.DirEntry) error {
	var changelogFiles []string
	for _, file := range files {
		if file.IsDir() || !liquibaseChangelogExtensions[strings.ToLower(filepath.Ext(file.Name()))] {
			continue
		}
		data, err := fs.ReadFile(fsys, file.Name())
		if err != nil {
			return fmt.Errorf("read migration file %s: %w", file.Name(), err)
		}
		if liquibaseRootRe.Match(data) {
			changelogFiles = append(changelogFiles, file.Name())
		}
	}
	if len(changelogFiles) > 0 {
		return fmt.Errorf(
			"this path reads liquibase formatted-SQL changelogs (files beginning with %q); "+
				"found serialized changelog(s) %s, which are imported by `migrate import`",
			"--liquibase formatted sql",
			strings.Join(changelogFiles, ", "),
		)
	}
	return nil
}

func loadAtlasEntries(fsys fs.FS, files []fs.DirEntry) ([]Entry, error) {
	var entries []Entry
	for _, file := range files {
		if file.IsDir() || filepath.Ext(file.Name()) != ".sql" {
			continue
		}
		raw, err := readRawImportSQLFile(fsys, file.Name())
		if err != nil {
			return nil, err
		}
		entries = append(entries, Entry{Name: file.Name(), Data: normalizeSQL(raw), Source: file.Name(), SourceData: raw})
	}
	sortEntries(entries)
	return entries, nil
}

func loadGolangMigrateEntries(fsys fs.FS, files []fs.DirEntry) ([]Entry, error) {
	var entries []Entry
	for _, file := range files {
		match := golangMigrateFileRe.FindStringSubmatch(file.Name())
		if file.IsDir() {
			continue
		}
		if match == nil {
			continue
		}
		if match[3] != "up" {
			continue
		}
		raw, err := readRawImportSQLFile(fsys, file.Name())
		if err != nil {
			return nil, err
		}
		entries = append(entries, Entry{
			Name:       atlasEntryName(match[1], match[2]),
			Data:       normalizeSQL(raw),
			Source:     file.Name(),
			SourceData: raw,
		})
	}
	sortEntries(entries)
	return entries, nil
}

// loadDirectiveSectionEntries reads directive-sectioned migration files (goose,
// dbmate, liquibase) and keeps only their up SQL. extract owns the whole
// decision: it returns the up SQL, or an error naming why the file cannot be
// converted. Each format's rules differ enough that a shared "is the marker
// present" flag could not express them — see [gooseUpSQL] and [dbmateUpSQL].
//
// extract receives the file's RAW bytes, not normalized ones. That matters for
// the one case where the community binary preserves a file verbatim (a goose
// file carrying no directives): normalizing before extraction would drop blank
// lines between statements, changing the converted bytes and therefore the
// atlas.sum entry, so the two tools would disagree about a directory both call
// clean. Every extractor normalizes what it returns.
//
// An empty up section is an entry, not a skip. An intentionally empty migration
// is a legitimate thing to write, and the community binary records it as an
// applied revision with 0 statements; dropping it here removed it from the
// converted directory AND from atlas_schema_revisions while still exiting 0,
// so a later run would never apply it. Measured on goose, dbmate and liquibase
// alike (community binary v1.3.0).
func loadDirectiveSectionEntries(
	fsys fs.FS,
	files []fs.DirEntry,
	extract func(name string, data []byte) ([]byte, error),
) ([]Entry, error) {
	var entries []Entry
	for _, file := range files {
		match := numberedSQLFileRe.FindStringSubmatch(file.Name())
		if file.IsDir() || match == nil {
			continue
		}
		data, err := readRawImportSQLFile(fsys, file.Name())
		if err != nil {
			return nil, err
		}
		up, err := extract(file.Name(), data)
		if err != nil {
			return nil, err
		}
		entries = append(entries, Entry{
			Name: atlasEntryName(match[1], match[2]), Data: up, Source: file.Name(), SourceData: data,
		})
	}
	sortEntries(entries)
	return entries, nil
}

// loadFlywayEntries converts exactly the files a Flyway directory's atlas.sum
// covers, in the order Atlas CE executes them.
//
// It shares [flywayCoveredFiles] with [SumFileNames] rather than filtering the
// directory itself, which is what makes "everything executed was covered by the
// checksum that was verified" a structural property instead of a claim two
// separate rules have to keep agreeing on. #982 is what the claim was worth: a
// superseded baseline and a lowercase-prefixed file both executed on a
// directory whose atlas.sum covered neither, and which both tools called clean.
//
// The remaining work is projection, not selection. Atlas CE keys a migration on
// an opaque version STRING, Ptah's migrator on an int64, and the mapping between
// them is the band-and-slot encoding documented above flywayComponentSlot. It
// refuses rather than truncates when a version cannot be represented, because
// silently reusing a slot would execute a migration under another one's
// identity.
func loadFlywayEntries(fsys fs.FS) ([]Entry, error) {
	covered, err := flywayCoveredFiles(fsys)
	if err != nil {
		return nil, err
	}

	if err := rejectDuplicateFlywayVersions(covered); err != nil {
		return nil, err
	}

	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}

	entries := make([]Entry, 0, len(covered))
	for i, file := range covered {
		raw, err := readRawImportSQLFile(fsys, file.name)
		if err != nil {
			return nil, err
		}
		entries = append(entries, Entry{
			Name:       flywayEntryName(versions[i], file.description),
			Data:       normalizeSQL(raw),
			Source:     file.name,
			SourceData: raw,
		})
	}
	return entries, nil
}

// flywayConvertedVersions assigns each covered file its int64 Atlas version,
// positionally aligned with covered. It is the single place the tie index is
// counted, so the versions the importer executes under and the versions
// [LegacyFlywayAtlasVersions] reports cannot disagree.
func flywayConvertedVersions(covered []flywaySumFile) ([]int64, error) {
	versions := make([]int64, len(covered))
	var previous *flywaySumFile
	tie := 0
	for i := range covered {
		file := covered[i]
		// Files whose tokens score to the same components arrive adjacent, in
		// the walk order CE ranks them by, because flywaySumFiles stable-sorts
		// the survivors. So the tie index is the position within that run.
		if previous != nil && file.kind == previous.kind && slices.Equal(file.components, previous.components) {
			tie++
		} else {
			tie = 0
		}
		previous = &covered[i]

		version, err := flywayAtlasVersion(file, tie)
		if err != nil {
			return nil, err
		}
		versions[i] = version
	}
	return versions, nil
}

// rejectDuplicateFlywayVersions refuses two covered files that carry the same
// Atlas CE version. Atlas CE does not report such a directory: it executes the
// migrations up to the collision and then panics with an index-out-of-range, so
// V1__a.sql beside V1__b.sql leaves table a behind and exits 2. Refusing before
// the database is touched is strictly safer, not merely different.
//
// The check is on CE's version STRING, and that operand is the whole point.
// Scoring the tokens into components instead would merge V1.5__a.sql with
// V1_5__b.sql and Vx__a.sql with Vy__b.sql, both of which CE runs — two pairs
// the previous implementation refused. Comparing the strings separates
// "identical to Atlas CE" from "merely ordered identically", and only the
// second one is a tie for flywayAtlasVersion to break.
func rejectDuplicateFlywayVersions(covered []flywaySumFile) error {
	seen := make(map[string]string, len(covered))
	for _, file := range covered {
		version := flywayCEVersion(file)
		if previous, ok := seen[version]; ok {
			if version == "" {
				// Reached by two repeatables, and by a repeatable beside a file
				// whose own token is empty such as V.sql, so the message names
				// the empty version rather than either file's role.
				return fmt.Errorf("Flyway migrations %s and %s both carry the empty Atlas version and cannot be executed together", previous, file.name)
			}
			return fmt.Errorf("Flyway migrations %s and %s both carry the Atlas version %q", previous, file.name, version)
		}
		seen[version] = file.name
	}
	return nil
}

// flywayCEVersion is the version string Atlas CE gives a covered file. A
// repeatable gets the empty string whatever its own token: R__a.sql, R1__a.sql
// and Rfoo.sql all execute as version "", which is why two repeatables collide
// with each other and with a file whose token is genuinely empty, such as V.sql.
func flywayCEVersion(file flywaySumFile) string {
	if file.kind == flywaySumRepeatable {
		return ""
	}
	return file.version
}

// FlywayMigrationVersion pairs a Flyway source file with the int64 Atlas
// version it converts to.
//
// Both halves are needed by every caller: the version is what a revision row
// can be tested against, and the file name is the only one of the two an
// operator can find in their directory. A refusal that names 4611686018427510315
// tells them nothing they can act on.
type FlywayMigrationVersion struct {
	// Source is the file name, relative to the migration directory.
	Source string
	// Version is the Atlas version that file converts to.
	Version int64
}

// FlywayBaseline describes the surviving baseline of a Flyway directory.
type FlywayBaseline struct {
	// Source is the baseline file name, relative to the migration directory.
	Source string
	// Version is the version token Atlas CE keys the file on: "10" for
	// B10__base.sql. It is the operand CE's own pending-ness comparison uses,
	// so the refusal quotes it rather than the int64 below.
	Version string
	// AtlasVersion is the converted version the entry executes and records
	// under. It sits in the band below every survivor.
	AtlasVersion int64
	// SameVersion are the migrations in this directory whose version TOKEN is
	// the baseline's own, byte for byte, each paired with the Atlas version a
	// database that ran it recorded. It answers "has a migration of this very
	// version already been applied here?", which the baseline's own band
	// position cannot. See flywaySameVersionMigrations for why the operand is
	// the token and not the ordering key.
	SameVersion []FlywayMigrationVersion
	// Covered are every OTHER covered file and its converted version, so a
	// caller can ask which of them a database has already recorded.
	//
	// Leaving the baseline itself out is a statement of the contract rather
	// than something a caller can currently observe, and no mutation covers it:
	// the apply path only asks this about versions a database has recorded, and
	// it asks only when the baseline is still pending, so including it would
	// answer the same either way. It becomes observable the moment a caller
	// asks about a baseline that has already run.
	Covered []FlywayMigrationVersion
}

// FlywaySurvivingBaseline returns the surviving baseline of a Flyway directory,
// or nil when it holds none.
//
// The caller is the apply path, and it needs this for two decisions. The
// converted version encodes Atlas CE's SUM order, in which a surviving baseline
// comes FIRST whatever its own version — measured, and measured to hold across
// runs, not only within one conversion. So the baseline is placed in a band
// below every survivor, and on a database that already has migrations recorded
// it therefore sorts below all of them. That LOOKS like a migration authored
// before what is already applied, and it is not: it is an artifact of projecting
// a sum order onto an int64, which is why the version is exempted from the
// linear guard. Whether the baseline may then run at all is a second question,
// answered by checkFlywayBaselineHistory in internal/cli/atlas.
//
// It shares flywaySumFiles and flywayConvertedVersions with the importer, so
// the version reported here is the one the entry is actually executed under. The
// walk is done here rather than through flywayCoveredFiles because the raw names
// are needed a second time, to re-run the selection without this baseline.
func FlywaySurvivingBaseline(fsys fs.FS, format Format) (*FlywayBaseline, error) {
	if format != FormatFlyway {
		return nil, nil
	}
	names, err := treeNames(fsys, skipHiddenDir)
	if err != nil {
		return nil, err
	}
	covered := flywaySumFiles(names)
	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}
	for i, file := range covered {
		if file.kind != flywaySumBaseline {
			continue
		}
		// flywaySumFiles emits at most one baseline, and always first.
		return &FlywayBaseline{
			Source:       file.name,
			Version:      file.version,
			AtlasVersion: versions[i],
			SameVersion:  flywaySameVersionMigrations(names, file),
			Covered:      flywayMigrationVersions(slices.Concat(covered[:i], covered[i+1:]), slices.Concat(versions[:i], versions[i+1:])),
		}, nil
	}
	return nil, nil
}

// flywaySameVersionMigrations reports the migrations in this directory that
// carry the baseline's OWN version token, and the Atlas version each converts to
// when the baseline is not there to squash it.
//
// IDENTITY AND ORDER ARE DIFFERENT QUESTIONS, and this is the identity one. Do
// not answer it with flywayOrderingKey. That key deliberately collapses tokens
// that must ORDER together — "2", "02" and "002" all score to components {2},
// which is correct, because Atlas CE runs them in that one position, and the tie
// budget in flywayAtlasVersion exists precisely because tokens that score
// identically still have to be told apart by walk position. Projecting the
// baseline's token through that key and comparing the result to a revision row
// asks "does this sort where something applied sorts?" while the caller needs
// "is this the same migration?". Atlas CE answers identity by comparing the
// version TOKENS as strings — measured, its own stdout for V02 applied plus
// B2__base.sql is `Migrating to version 2 from 02`, and it executes the baseline
// — and so does the comparison below.
//
// The domain is this directory WITHOUT the surviving baseline, because that is
// the only shape a revision row can have come from. A versioned file carrying
// the baseline's exact token is squashed out of the covered set by construction
// (flywaySumFiles drops it on `file.version <= baseline.version`, which holds on
// equality), so its converted version is not among the covered ones; re-running
// the selection with the baseline removed puts it back at the tie slot it was
// recorded under, rather than assuming slot 0.
//
// A pre-baseline directory this build cannot convert yields nothing, because no
// build could have applied it either and so no revision row of its making
// exists. Reporting the conversion error instead would fail an apply over a file
// set that is not the one being executed.
func flywaySameVersionMigrations(names []string, baseline flywaySumFile) []FlywayMigrationVersion {
	before := flywaySumFiles(slices.DeleteFunc(slices.Clone(names), func(name string) bool {
		return name == baseline.name
	}))
	sameVersion := func(file flywaySumFile) bool {
		return file.kind == flywaySumVersioned && file.version == baseline.version
	}
	if !slices.ContainsFunc(before, sameVersion) {
		return nil
	}
	versions, err := flywayConvertedVersions(before)
	if err != nil {
		return nil
	}

	var out []FlywayMigrationVersion
	for i, file := range before {
		if sameVersion(file) {
			out = append(out, FlywayMigrationVersion{Source: file.name, Version: versions[i]})
		}
	}
	return out
}

// flywayMigrationVersions zips a covered selection with its converted versions.
func flywayMigrationVersions(files []flywaySumFile, versions []int64) []FlywayMigrationVersion {
	out := make([]FlywayMigrationVersion, len(files))
	for i, file := range files {
		out[i] = FlywayMigrationVersion{Source: file.name, Version: versions[i]}
	}
	return out
}

// FlywaySourceVersions reports the Flyway version TOKEN every converted
// migration was projected from, keyed by the int64 Atlas version it executes
// and is recorded under. It returns nil for every other layout.
//
// It exists because two different comparisons decide two different questions
// about the same directory, and Ptah answered both with the first
// (stokaro/ptah#1098):
//
//   - ORDER, for atlas.sum and for execution, is NUMERIC on the version
//     components: V2 runs before V10. [flywayOrderingKey] reproduces exactly
//     that, and it is measured to match — a fresh apply of a directory holding
//     V2__a.sql and V10__b.sql runs version 2 then version 10 on the pinned
//     community binary v1.3.0.
//   - LINEARITY, "was this file added after everything already applied", is
//     decided on the version token as a STRING. `"10" < "2"`, so a V10 added
//     beside an applied V2 is refused on the same binary with
//     `migration file V10__y.sql was added out of order`.
//
// Keying the linear guard on the ordering int64 answers the second question
// with the first one's answer, which is how a Flyway project's tenth migration
// came to apply here at exit 0 where the oracle exits 1. The token is therefore
// carried ALONGSIDE the executed version rather than replacing it: renumbering
// would strand every revision row already recorded, which is a cost
// [LegacyFlywayAtlasVersions] exists to document.
//
// The value is Atlas CE's version string for the file, so a repeatable reports
// the empty string whatever its own token — see [flywayCEVersion]. That is not
// a gap in the map: CE compares the empty string like any other token, which is
// why it refuses an `R__r.sql` added to a database that has already applied
// `V2__x.sql`, and reproducing the token faithfully reproduces that answer too.
//
// The map also carries the tokens of the migrations a surviving baseline has
// SQUASHED out of this directory, because the caller's question is about a
// database's recorded history and those rows are still in it. See
// flywaySquashedSourceVersions.
//
// It shares flywayCoveredFiles and flywayConvertedVersions with the importer,
// so the token reported for a version belongs to the entry actually executed
// under it.
func FlywaySourceVersions(fsys fs.FS, format Format) (map[int64]string, error) {
	if format != FormatFlyway {
		return nil, nil
	}
	names, err := treeNames(fsys, skipHiddenDir)
	if err != nil {
		return nil, err
	}
	covered := flywaySumFiles(names)
	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}
	sources := make(map[int64]string, len(covered))
	for i, file := range covered {
		sources[versions[i]] = flywayCEVersion(file)
	}
	// The executed mapping is authoritative and is written first, so a version
	// this directory still executes never takes a squashed file's token.
	for version, source := range flywaySquashedSourceVersions(names, covered) {
		if _, ok := sources[version]; !ok {
			sources[version] = source
		}
	}
	return sources, nil
}

// FlywaySourceChecksums maps each converted execution-order key to the h1 hash
// the SOURCE directory's atlas.sum records for the file it came from.
//
// It is the checksum half of [FlywaySourceVersions], and it exists for the same
// reason. Converting a Flyway directory rebuilds it as up-only Atlas migrations
// with no integrity file, so by the time the migrator sees it the source hashes
// are gone and a revision row falls back to the hex SHA-256 of the up SQL. A
// history the community binary wrote stores the atlas.sum h1 instead, and the
// two never compare equal -- which is what stopped Ptah continuing that history
// (stokaro/ptah#1209).
//
// Reading the hashes here rather than after conversion is the whole point: this
// runs against the captured SOURCE snapshot, which still carries atlas.sum.
//
// A file the sum does not cover contributes no entry rather than an empty one,
// so a directory with no atlas.sum yields an empty map and every migration
// keeps the pre-existing hex encoding. That is what keeps a Ptah-written
// history verifying unchanged.
func FlywaySourceChecksums(fsys fs.FS, format Format) (map[int64]string, error) {
	if format != FormatFlyway {
		return nil, nil
	}
	names, err := treeNames(fsys, skipHiddenDir)
	if err != nil {
		return nil, err
	}
	covered := flywaySumFiles(names)
	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}
	hashes, err := flywaySumHashes(fsys)
	if err != nil {
		return nil, err
	}
	checksums := make(map[int64]string, len(covered))
	for i, file := range covered {
		if hash := hashes[file.name]; hash != "" {
			checksums[versions[i]] = hash
		}
	}
	return checksums, nil
}

// flywaySumHashes reads the source directory's atlas.sum into a per-file map.
//
// A directory without one is not an error: the community binary writes it on
// `migrate hash`, and a directory that never had it is simply one whose
// migrations carry no source hash to continue.
func flywaySumHashes(fsys fs.FS) (map[string]string, error) {
	data, err := fs.ReadFile(fsys, migratesum.AtlasFileName)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return make(map[string]string), nil
		}
		return nil, fmt.Errorf("read %s: %w", migratesum.AtlasFileName, err)
	}
	sum, err := migratesum.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", migratesum.AtlasFileName, err)
	}
	hashes := make(map[string]string, len(sum.Entries))
	for _, entry := range sum.Entries {
		hashes[entry.Name] = entry.Hash
	}
	return hashes, nil
}

// CompareFlywayRevisionOrder compares a retired exact Flyway identity on the
// left with the selected provider migration on the right. The persisted file
// role is part of that relationship: a retired baseline precedes a versioned
// target even when its numeric token is larger, while versioned history a
// selected baseline squashes remains before that baseline by the raw-token cut
// Flyway uses for files reached after a baseline. The same cut orders two known
// baselines. Two versioned migrations use component order instead.
//
// A repeatable target follows both. Atlas CE rows do not always preserve the
// retired role, so missing role evidence returns false instead of reconstructing
// every retired token as a versioned file.
func CompareFlywayRevisionOrder(
	left, right migrator.AtlasRevisionOrderIdentity,
) (int, bool) {
	if left.RevisionVersion == right.RevisionVersion {
		return 0, true
	}
	leftRole, leftOK := classifyFlywayRevisionOrderRole(left)
	rightRole, rightOK := classifyFlywayRevisionOrderRole(right)
	if !leftOK || !rightOK {
		return 0, false
	}
	if rightRole == flywayRevisionOrderRepeatable {
		return -1, true
	}
	if leftRole == flywayRevisionOrderRepeatable {
		return 1, true
	}
	if leftRole == flywayRevisionOrderBaseline && rightRole == flywayRevisionOrderVersioned {
		return -1, true
	}
	if rightRole == flywayRevisionOrderBaseline {
		if leftRole != flywayRevisionOrderVersioned &&
			leftRole != flywayRevisionOrderBaseline {
			return 0, false
		}
		return strings.Compare(left.RevisionVersion, right.RevisionVersion), true
	}
	if leftRole == flywayRevisionOrderBaseline {
		return 0, false
	}
	if leftRole != flywayRevisionOrderVersioned {
		return 0, false
	}
	leftComponents, leftOK := comparableFlywayVersionComponents(left.RevisionVersion)
	rightComponents, rightOK := comparableFlywayVersionComponents(right.RevisionVersion)
	if !leftOK || !rightOK {
		return 0, false
	}
	order := compareFlywaySumVersions(leftComponents, rightComponents)
	return order, order != 0
}

type flywayRevisionOrderRole uint8

const (
	flywayRevisionOrderUnknown flywayRevisionOrderRole = iota
	flywayRevisionOrderBaseline
	flywayRevisionOrderVersioned
	flywayRevisionOrderRepeatable
)

func classifyFlywayRevisionOrderRole(
	identity migrator.AtlasRevisionOrderIdentity,
) (flywayRevisionOrderRole, bool) {
	if identity.Repeatable {
		return flywayRevisionOrderRepeatable, true
	}
	switch identity.AtlasType {
	case migrator.AtlasRevisionTypeBaseline | migrator.AtlasRevisionTypeApplied,
		migrator.AtlasRevisionTypeBaseline |
			migrator.AtlasRevisionTypeApplied |
			migrator.AtlasRevisionTypeManuallySet:
		return flywayRevisionOrderBaseline, true
	case migrator.AtlasRevisionTypeBaseline:
		if identity.OperatorVersion == revisiontable.SourceBaselineOperatorVersion {
			return flywayRevisionOrderBaseline, true
		}
	case migrator.AtlasRevisionTypeApplied,
		migrator.AtlasRevisionTypeApplied | migrator.AtlasRevisionTypeManuallySet:
		if identity.OperatorVersion == revisiontable.SourceIdentityOperatorVersion {
			return flywayRevisionOrderVersioned, true
		}
	}
	return flywayRevisionOrderUnknown, false
}

func comparableFlywayVersionComponents(version string) ([]int64, bool) {
	if version == "" {
		return nil, false
	}
	file := flywaySumFile{
		name:       "V" + version + ".sql",
		version:    version,
		components: parseFlywaySumVersion(version),
	}
	if _, err := flywayOrderingKey(file); err != nil {
		return nil, false
	}
	return file.components, true
}

// FlywayCoveredSourceVersion carries both spellings one executed Flyway
// migration has: the version token the source tool identifies it by, and the
// int64 Ptah's migrator executes and records it under.
//
// It is a list entry rather than a map key because the file name is the third
// operand and the only one an operator can find in their directory —
// 4611686018427510315 appears in no file name and in no Atlas output.
type FlywayCoveredSourceVersion struct {
	// Source is the file name, relative to the migration directory.
	Source string
	// Token is Atlas CE's version string for the file: "10" for B10__base.sql,
	// "02" for V02__q.sql, and "" for every repeatable. See [flywayCEVersion].
	Token string
	// Version is the Atlas version the converted entry executes and is
	// recorded under.
	Version int64
	// Description is Atlas CE's description for the file: what follows the
	// first "__" of its base name, as the file name spells it, so "a b" for
	// V1__a b.sql and "" for V1.sql. Conversion rewrites it into an Atlas file
	// name, and a report that prints a description has to print this one.
	Description string
}

// FlywayCoveredSourceVersions reports both spellings for every Flyway migration
// this directory would execute, in execution order. It returns nil for every
// other layout.
//
// [FlywaySourceVersions] answers the same question keyed the other way round
// and cannot be substituted here for two reasons. It is keyed BY the converted
// version, so it cannot name the file a token belongs to; and it deliberately
// also carries the tokens of migrations a surviving baseline has SQUASHED out
// of this directory, which is right for the linear guard (a squashed row still
// sets the high-water mark) and wrong for a caller asking which of the
// migrations it is about to RUN a database has already run under another name.
//
// Both share flywayCoveredFiles and flywayConvertedVersions with the importer,
// so the token reported for a version belongs to the entry actually executed
// under it.
func FlywayCoveredSourceVersions(fsys fs.FS, format Format) ([]FlywayCoveredSourceVersion, error) {
	if format != FormatFlyway {
		return nil, nil
	}
	covered, err := flywayCoveredFiles(fsys)
	if err != nil {
		return nil, err
	}
	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}
	out := make([]FlywayCoveredSourceVersion, len(covered))
	for i, file := range covered {
		out[i] = FlywayCoveredSourceVersion{
			Source:      file.name,
			Token:       flywayCEVersion(file),
			Version:     versions[i],
			Description: file.description,
		}
	}
	return out, nil
}

// FlywayCoveredRepeatableVersions reports the converted execution-order keys
// whose source files are Flyway repeatables. Conversion renders every entry as
// a numeric Atlas filename, so the exact repeatable role has to travel beside
// the converted filesystem rather than be inferred from its empty source
// token: an ordinary V.sql also owns the empty token.
func FlywayCoveredRepeatableVersions(fsys fs.FS, format Format) ([]int64, error) {
	if format != FormatFlyway {
		return nil, nil
	}
	covered, err := flywayCoveredFiles(fsys)
	if err != nil {
		return nil, err
	}
	versions, err := flywayConvertedVersions(covered)
	if err != nil {
		return nil, err
	}
	repeatable := make([]int64, 0, 1)
	for i, file := range covered {
		if file.kind == flywaySumRepeatable {
			repeatable = append(repeatable, versions[i])
		}
	}
	return repeatable, nil
}

// flywaySquashedSourceVersions reports the tokens of the migrations a surviving
// baseline has retired from this directory's covered set, keyed by the Atlas
// version a database that ran them recorded.
//
// Without them the linear comparison switches ITSELF off on exactly the
// directories a baseline has just landed in. Its mark is the highest token
// among the APPLIED versions, and once the baseline squashes their files out of
// the covered set none of those versions has a token, so the lookup reports
// "no mark" and every pending file passes. Measured on the pinned community
// binary v1.3.0, sqlite: with `V2__a2.sql` applied and `B3__nb3.sql` plus
// `R__nr.sql` added, the binary exits 1 with `migration files B3__nb3.sql,
// R__nr.sql were added out of order` while compat exited 0 and executed both —
// compat looser than the oracle, which is the one direction that is never
// allowed. Nine such cells were measured across baseline-plus-repeatable
// shapes; every one of them is a repeatable whose empty version token sorts
// below the mark that the squash had hidden.
//
// The domain is this directory WITHOUT the surviving baseline, which is the
// same domain and the same argument flywaySameVersionMigrations uses: it is the
// only shape a revision row for a squashed file can have come from, and
// re-running the selection with the baseline removed puts each file back at the
// tie slot it was recorded under rather than assuming slot 0.
//
// It only ever FILLS GAPS, so it cannot change an answer the caller already
// had. Adding a token can raise the mark and refuse more; it can never lower
// the mark, because the mark is a maximum, and it can never clear one, because
// the executed mapping is written first. Refusing more is the safe direction
// here — a file whose token does not sort strictly above the highest APPLIED
// token is one Atlas CE never executes.
//
// One removal, not a transitive reconstruction: a directory holding several
// baselines yields the tokens of the files the SURVIVING one squashed, not
// those a superseded baseline had squashed before it. That is the conservative
// half again — it can only fail to flag.
func flywaySquashedSourceVersions(names []string, covered []flywaySumFile) map[int64]string {
	// flywaySumFiles emits at most one baseline, and always first.
	if len(covered) == 0 || covered[0].kind != flywaySumBaseline {
		return nil
	}
	baseline := covered[0]
	before := flywaySumFiles(slices.DeleteFunc(slices.Clone(names), func(name string) bool {
		return name == baseline.name
	}))
	versions, err := flywayConvertedVersions(before)
	if err != nil {
		// A pre-baseline directory this build cannot convert yields nothing,
		// because no build could have applied it either, so no revision row of
		// its making exists.
		return nil
	}
	recorded := make(map[int64]string, len(before))
	for i, file := range before {
		recorded[versions[i]] = flywayCEVersion(file)
	}
	return recorded
}

// flywayEntryName is the converted name of a file of a directly applied
// directory. The migrator runs an Atlas directory in file-name order, and version
// is a number, so the name holds it with as many digits as the largest one has.
// Without the zeros a baseline, whose number is small, sorts by its first digit:
// B1.5 is 84032, and 84032_base.sql runs after 4611686018427510315_n.sql.
func flywayEntryName(version int64, description string) string {
	return atlasEntryName(fmt.Sprintf("%019d", version), sanitizeName(description))
}

// flywayAtlasVersion projects one covered Flyway file onto the int64 Atlas
// version Ptah's migrator orders and identifies migrations by. tie is the file's
// position among the covered files that share its ordering key.
//
// The projection is a function of the file alone except for tie, which is a
// function of its position. That is not a shortcut: CE itself separates such
// files only by walk position, so no per-file rule could reproduce it. Every
// file whose token scores uniquely — which is every file in a directory using
// ordinary numeric versions — keeps tie 0 and therefore a version that does not
// move when a sibling is added, so inserting a mid-sequence migration does not
// renumber the others and recorded revisions stay valid.
func flywayAtlasVersion(file flywaySumFile, tie int) (int64, error) {
	if file.kind == flywaySumRepeatable {
		// Every repeatable is version "" to Atlas CE regardless of its token, so
		// they all land on the one reserved slot and a second one is caught as a
		// collision below — which is what CE's own version space says it is.
		return flywayRepeatableVersion, nil
	}
	if tie >= flywayTieSlots {
		return 0, fmt.Errorf(
			"Flyway migration %s shares its version ordering key with more than the %d files Ptah can tell apart (version %q)",
			file.name, flywayTieSlots, file.version,
		)
	}

	key, err := flywayOrderingKey(file)
	if err != nil {
		return 0, err
	}
	version := key*flywayTieSlots + int64(tie)
	if file.kind == flywaySumBaseline {
		// The surviving baseline is emitted, and executed, ahead of every
		// survivor whatever its own version: CE runs B10__base.sql before
		// V2__x.sql. A band keeps that true without making the baseline's
		// version depend on the files around it.
		return version, nil
	}
	return flywayVersionedBand + version, nil
}

// flywayOrderingKey packs a version token's components into one integer that
// compares the way compareFlywaySumVersions compares the components themselves.
func flywayOrderingKey(file flywaySumFile) (int64, error) {
	components := file.components
	if len(components) > flywayMaxComponents {
		return 0, fmt.Errorf(
			"Flyway migration %s has version %q with more than %d components and cannot map to an int64 Atlas version",
			file.name, file.version, flywayMaxComponents,
		)
	}
	// A negative component orders below every ordinary version on the oracle
	// (V-5__x.sql runs before V2__two.sql) and there is no room below zero in a
	// positive fixed-width slot.
	if components[0] < 0 {
		return 0, fmt.Errorf("Flyway migration %s has version %q with a negative component and cannot map to an int64 Atlas version", file.name, file.version)
	}
	if components[0] > flywayMaxLeadingComponent {
		return 0, fmt.Errorf("Flyway migration %s has version %q that is too large to map to an int64 Atlas version", file.name, file.version)
	}

	key := components[0] + 1
	for i := 1; i < flywayMaxComponents; i++ {
		slot := int64(0)
		if i < len(components) {
			if components[i] < 0 || components[i] >= flywayComponentSlot-1 {
				return 0, fmt.Errorf(
					"Flyway migration %s has version %q whose component %d (%d) is outside 0..%d and cannot map to an int64 Atlas version",
					file.name, file.version, i+1, components[i], flywayComponentSlot-2,
				)
			}
			slot = components[i] + 1
		}
		key = key*flywayComponentSlot + slot
	}
	return key, nil
}

// readRawImportSQLFile reads a source migration without normalizing it: the
// caller normalizes what it converts and keeps the bytes as read for the
// entry's source. See [loadDirectiveSectionEntries].
func readRawImportSQLFile(fsys fs.FS, name string) ([]byte, error) {
	data, err := fs.ReadFile(fsys, name)
	if err != nil {
		return nil, fmt.Errorf("read source migration %s: %w", name, err)
	}
	return data, nil
}

// goosePragma is one of the four goose directives that change which section the
// parser is in.
//
// "NO TRANSACTION" is deliberately absent, and so is every other "-- +goose ..."
// line. Goose leaves them in the migration body, and because they cannot open or
// close a section, recognizing them here would change the section state:
// measured on the community binary v1.3.0, both "-- +goose NO TRANSACTION" and
// the meaningless "-- +goose Frobnicate" survive into the SQL it executes,
// whether they sit above the Up directive or inside the up section. gooseUpSQL
// separately translates the whole-file NO TRANSACTION directive into an Atlas
// txmode header, so direct apply honors the source execution semantics rather
// than treating it as only a comment.
type goosePragma string

const (
	goosePragmaUp             goosePragma = "Up"
	goosePragmaDown           goosePragma = "Down"
	goosePragmaStatementBegin goosePragma = "StatementBegin"
	goosePragmaStatementEnd   goosePragma = "StatementEnd"
)

// goosePragmaPrefix is matched case-sensitively, including its single trailing
// space. See [goosePragmaOf] for why the spacing is load-bearing.
const goosePragmaPrefix = "-- +goose "

var goosePragmas = []goosePragma{
	goosePragmaUp,
	goosePragmaDown,
	goosePragmaStatementBegin,
	goosePragmaStatementEnd,
}

const (
	gooseNoTransactionDirective = "-- +goose NO TRANSACTION"
	atlasTxModeNoneDirective    = "-- atlas:txmode none"
)

type gooseTransactionMode uint8

const (
	gooseTransactionModeDefault gooseTransactionMode = iota
	gooseTransactionModeNone
)

// gooseSection is which directive section the parser is currently inside.
type gooseSection int

const (
	gooseSectionNone gooseSection = iota
	gooseSectionUp
	gooseSectionDown
)

// goosePragmaOf reports the section-changing goose directive a line carries.
//
// The spelling rules are the community binary's, and each was measured rather
// than assumed, because every one of them decides whether a line is a directive
// or executable SQL:
//
//   - surrounding whitespace is ignored, so "  -- +goose Up  " is the Up directive;
//   - the prefix is case-sensitive, so "-- +Goose Up" is NOT a directive;
//   - the name runs to the first space, so "-- +goose Up extra" IS the Up directive;
//   - exactly one space follows "+goose", so "-- +goose  Up" is NOT a directive;
//   - the name itself is case-sensitive, so "-- +goose up" is NOT a directive.
//
// The last two are the dangerous ones: the community binary silently treats such
// a line as a comment and folds the SQL under it into the up migration. See
// [gooseNearMissPragma].
func goosePragmaOf(line string) (goosePragma, bool) {
	rest, ok := gooseDirectiveRemainder(strings.TrimSpace(line))
	if !ok {
		return "", false
	}
	name, _, _ := strings.Cut(rest, " ")
	name = strings.TrimSpace(name)
	for _, pragma := range goosePragmas {
		if string(pragma) == name {
			return pragma, true
		}
	}
	return "", false
}

// gooseNearMissPragma reports the section directive a line was evidently meant to
// be but misspells — "-- +goose down" for Down, "-- +goose  Up" for Up.
//
// This is a DELIBERATE DIVERGENCE, and the reason is that the community binary's
// handling of these lines is a defect rather than a decision. It does not
// recognize the typo, folds the line into the migration body as a comment, and
// then executes everything below it. Measured on v1.3.0: a file whose only fault
// is a lowercase "-- +goose down" has its table created and then DROPPED by its
// own rollback section, and the migration is recorded as successfully applied.
// A case error in a directive should not silently roll back a migration, so Ptah
// refuses. Refusing is stricter than the community binary, which exits 0 here, so
// this cannot make ptah-compat accept anything the community binary rejects.
//
// The guard is scoped to the four section-changing names, and requires the
// remainder to be exactly the name: "-- +goose Frobnicate" stays a comment
// because it cannot change sections, and "-- +goose up to date" stays a comment
// because it reads as prose rather than a mistyped directive. Refusing those
// would reject files the community binary runs safely, for no benefit.
//
// A line Goose itself reads as one of the four is a near miss too, such as
// "--+goose Down" with no blank after the dashes. Goose splits the file there,
// and the community binary runs the rollback under it.
func gooseNearMissPragma(line string) (goosePragma, bool) {
	if annotation, err := goosesql.AnnotationOf(line); err == nil && slices.Contains(goosePragmas, goosePragma(annotation)) {
		return goosePragma(annotation), true
	}
	rest, ok := gooseDirectiveRemainderFold(strings.TrimSpace(line))
	if !ok {
		return "", false
	}
	name := strings.TrimSpace(rest)
	for _, pragma := range goosePragmas {
		if strings.EqualFold(string(pragma), name) {
			return pragma, true
		}
	}
	return "", false
}

// gooseUpSQL extracts the up section of a goose migration.
//
// It is a state machine over the directive set above, not a line filter, because
// the community binary is one too and the difference is observable in both
// directions. Its accept/reject set was measured on v1.3.0 and is reproduced
// here:
//
//   - Up is rejected while already inside an up section (a second Up).
//   - Down is rejected before any Up has opened a section, but accepted after
//     another Down.
//   - StatementBegin is rejected outside a section; an unterminated block is fine.
//   - StatementEnd is rejected unless a StatementBegin is open.
//   - Inside a StatementBegin block only StatementEnd is accepted; a directive of
//     any other kind there is an error rather than passed-through body text.
//
// Each of those rejections is a file a line filter accepts and executes, so
// this is where the never-looser half of the parity rule is paid.
//
// A block is one statement, and its annotations are the only boundary Goose
// needs, so a block whose SQL ends in no semicolon takes one at StatementEnd.
// The community binary ends it there as well.
//
// These refusals are stricter than the community binary, which exits 0. An Up
// after a Down opens a second up section there, whose SQL it leaves out without
// a word; Goose refuses the file.
// An annotation Goose does not have, inside an open section, may be a mistyped
// Down: "-- +goose Dwon" makes the community binary run the rollback. And a
// variable in an ENVSUB section is a value the file does not hold, so the
// community binary runs the reference as literal text.
//
// The up body runs from the FILE START through the first Down, minus the
// directive lines themselves. Starting at the file start is what stops SQL
// written above the Up directive from being silently dropped.
//
// A file carrying no section directive at all is NOT an error: its whole body is
// the migration, byte for byte. That is #981. Such a file has no rollback section
// that could leak onto the apply path, so the caution that governs a MALFORMED
// directive set does not apply to a file that simply has none, and the community
// binary executes it, records it honestly, and drops nothing.
func gooseUpSQL(name string, data []byte) ([]byte, error) {
	reader := gooseUpReader{}
	for i, line := range strings.Split(string(data), "\n") {
		if err := reader.read(line); err != nil {
			return nil, fmt.Errorf("migration file %s line %d: %w", name, i+1, err)
		}
	}

	converted := normalizeSQL([]byte(strings.Join(reader.body, "\n")))
	if reader.section == gooseSectionNone && reader.transactionMode == gooseTransactionModeDefault && !reader.substituted {
		// No section directive appeared anywhere: the file IS the migration.
		// Reached only when nothing errored above, and Down, StatementBegin and
		// StatementEnd all error while the section is None, so this really does
		// mean "carries no goose directives" rather than "carries a broken set".
		converted = trimSQL(data)
	}
	return applyGooseTransactionMode(converted, reader.transactionMode), nil
}

// gooseUpReader is the state of [gooseUpSQL] between two lines.
type gooseUpReader struct {
	// body holds the lines of the up migration. A down section adds none.
	body    []string
	section gooseSection
	// inStatement reports an open StatementBegin block, which starts at
	// statementStart in body.
	inStatement    bool
	statementStart int
	// envsub reports an open ENVSUB section, and substituted that a line of one
	// differs from the file.
	envsub          bool
	substituted     bool
	transactionMode gooseTransactionMode
}

func (r *gooseUpReader) read(line string) error {
	if gooseTransactionModeOfLine(line) == gooseTransactionModeNone {
		r.transactionMode = gooseTransactionModeNone
		return nil
	}
	pragma, ok := goosePragmaOf(line)
	switch {
	case !ok:
		return r.readText(line)
	case r.inStatement:
		return r.endStatement(pragma)
	default:
		return r.changeSection(pragma)
	}
}

func (r *gooseUpReader) changeSection(pragma goosePragma) error {
	switch pragma {
	case goosePragmaUp:
		if r.section == gooseSectionUp {
			return gooseUnexpectedPragma(pragma, "an up section is already open")
		}
		if r.section == gooseSectionDown {
			return gooseUnexpectedPragma(pragma, "the up section of the file already ended")
		}
		r.section = gooseSectionUp
	case goosePragmaDown:
		if r.section == gooseSectionNone {
			return gooseUnexpectedPragma(pragma, "no up section has been opened yet")
		}
		r.section = gooseSectionDown
	case goosePragmaStatementBegin:
		if r.section == gooseSectionNone {
			return gooseUnexpectedPragma(pragma, "no up section has been opened yet")
		}
		r.inStatement = true
		r.statementStart = len(r.body)
	case goosePragmaStatementEnd:
		return gooseUnexpectedPragma(pragma, "no \"-- +goose StatementBegin\" block is open")
	}
	return nil
}

// endStatement reads a directive inside a StatementBegin block. The block ends
// only at StatementEnd, and any other directive inside one is an error, not body
// text.
func (r *gooseUpReader) endStatement(pragma goosePragma) error {
	if pragma != goosePragmaStatementEnd {
		return gooseUnexpectedPragma(pragma, "it appears inside a \"-- +goose StatementBegin\" block")
	}
	r.inStatement = false
	statement := strings.Join(r.body[r.statementStart:], "\n")
	if closed := sqlscript.Terminated("", statement); closed != statement {
		r.body = append(r.body[:r.statementStart], closed)
	}
	return nil
}

// readText reads a line that carries no section directive.
func (r *gooseUpReader) readText(line string) error {
	if near, isNear := gooseNearMissPragma(line); isNear {
		return fmt.Errorf(
			"%q is not a goose directive because directive names are case- and space-sensitive; "+
				"as written it is an ordinary comment and the SQL below it would be executed as part of the up migration. Write %q instead",
			strings.TrimSpace(line), goosePragmaPrefix+string(near),
		)
	}
	if r.section == gooseSectionDown {
		return nil
	}
	annotation, err := goosesql.AnnotationOf(line)
	switch {
	case err != nil && r.section == gooseSectionUp && !r.inStatement:
		return err
	case annotation == goosesql.EnvsubOn, annotation == goosesql.EnvsubOff:
		r.envsub = annotation == goosesql.EnvsubOn
	case r.envsub && (r.inStatement || !strings.HasPrefix(strings.TrimSpace(line), "--")):
		substituted, err := goosesql.Substitute(line)
		if err != nil {
			return err
		}
		r.substituted = r.substituted || substituted != line
		line = substituted
	}
	r.body = append(r.body, line)
	return nil
}

func gooseTransactionModeOfLine(line string) gooseTransactionMode {
	annotation, _ := goosesql.AnnotationOf(line)
	if annotation == goosesql.NoTransaction || strings.TrimSpace(line) == gooseNoTransactionDirective {
		return gooseTransactionModeNone
	}
	return gooseTransactionModeDefault
}

func applyGooseTransactionMode(data []byte, mode gooseTransactionMode) []byte {
	if mode != gooseTransactionModeNone {
		return data
	}
	return addAtlasNoTransactionDirective(data)
}

func addAtlasNoTransactionDirective(data []byte) []byte {
	out := make([]byte, 0, len(atlasTxModeNoneDirective)+2+len(data))
	out = append(out, atlasTxModeNoneDirective...)
	out = append(out, '\n', '\n')
	return append(out, data...)
}

// gooseUnexpectedPragma reports a directive that cannot appear where it does.
// The community binary refuses each of these too; naming the line and the reason
// is the only difference.
func gooseUnexpectedPragma(pragma goosePragma, reason string) error {
	return fmt.Errorf("unexpected %q directive because %s", goosePragmaPrefix+string(pragma), reason)
}

// dbmateUpSQL extracts the up SQL of a dbmate migration. A directive line is no
// part of it, options included. An up section with the option transaction:false
// carries it on as the Atlas txmode header, because a statement such as CREATE
// INDEX CONCURRENTLY cannot run in a transaction.
//
// [dbmatesql.Split] reads the directives as dbmate does. The community binary
// does not, and each difference is a DELIBERATE DIVERGENCE. Measured on v1.4.0,
// all with exit 0:
//
//   - "--migrate:down" and "-- migrate:down extra" open no section there, so the
//     rollback runs at the end of the up migration;
//   - "-- migrate:up transaction:false" opens none either, so the migration is
//     recorded with 0 statements;
//   - SQL above the first directive, and a second up section, are left out.
//
// Ptah splits the file where dbmate does, and refuses a file dbmate refuses.
//
// A file with no "-- migrate:up" directive is refused too. This is the mirror
// image of the goose decision above: there, matching the community binary was
// right; here, matching it would be wrong.
//
// Measured on v1.3.0, a dbmate file that carries no "-- migrate:up":
//
//   - migrate apply exits 0, records revision 1 with 0 of 0 statements, and
//     creates nothing. The table is permanently absent AND the migration is
//     marked done, so no later apply will ever run it.
//   - migrate import exits 0 and writes a ZERO-BYTE file where 47 authored bytes
//     were, then hashes the empty file into atlas.sum as if it were the migration.
//
// That is silently discarding what the author wrote and corrupting recorded state
// in one behavior, so Ptah keeps refusing. Note the direction: the community
// binary exits 0 and ptah-compat exits 1, so the never-looser half of the parity
// rule would PERMIT copying this — nothing forces the refusal except that
// reproducing a defect to be identical to it is the wrong answer.
//
// Unlike goose, a dbmate file cannot be read as "the body is the migration":
// dbmate's own format requires the directive, and a file that has one but leaves
// its section empty is a different, legitimate thing that IS converted (to an
// empty migration, exactly as the community binary records it).
func dbmateUpSQL(name string, data []byte) ([]byte, error) {
	sections, err := dbmatesql.Split(string(data))
	if err != nil {
		return nil, fmt.Errorf("migration file %s %w", name, err)
	}
	if len(sections) == 0 {
		return nil, fmt.Errorf(
			"migration file %s carries no %q directive, so none of its SQL would be executed; "+
				"Ptah refuses rather than recording an empty migration that can never be re-run",
			name, "-- migrate:up",
		)
	}
	var ups []string
	noTransaction := false
	for _, section := range sections {
		if section.Direction != dbmatesql.Up {
			continue
		}
		if len(ups) > 0 {
			ups[len(ups)-1] = sqlscript.Terminated("", ups[len(ups)-1])
		}
		ups = append(ups, section.SQL)
		noTransaction = noTransaction || section.NoTransaction
	}
	converted := normalizeSQL([]byte(strings.Join(ups, "\n")))
	if noTransaction {
		return addAtlasNoTransactionDirective(converted), nil
	}
	return converted, nil
}

// liquibaseSQL keeps a Liquibase formatted-SQL body, dropping the header and
// each changeset's rollback: its `--rollback` lines and its
// `/* liquibase rollback` blocks, which liquibaserun reads as Liquibase reads
// them. Liquibase has no up/down section marker, so the remainder is the up SQL.
// A block left in would be a SQL comment only by chance: Liquibase ends it at
// the first line that ends in `*/`, and SQL ends a comment at the first `*/`,
// so a `/* note */` inside the block would end the comment early and run the
// rest of the rollback as up SQL.
//
// The file is copied whole rather than split into changesets, which is what
// keeps each converted file byte for byte the one Atlas CE writes. A changeset
// attribute the copy cannot carry -- one that makes Liquibase run it on some
// databases only, run it again, or never run it -- is refused here as the
// changeset parser refuses it; liquibaserun is the one recognizer both use.
// Atlas CE copies such a file and applies it everywhere, and refusing it
// is deliberately stricter. The parser's other refusals are about splitting a
// file -- a header with no changeset, SQL before the first one -- and a copy
// loses nothing there, so they do not apply: `ptah-compat migrate new` writes a
// header-only file itself.
//
// A file whose changesets all set runInTransaction to false, which is how
// `ptah-compat migrate diff` writes a no-transaction migration in this layout,
// becomes a no-transaction Atlas migration. Atlas CE reads the attribute
// as nothing and runs such a file in a transaction, where a statement like
// VACUUM fails; this conversion carries it, and the converted bytes gain the
// Atlas directive for that reason.
//
// The copy holds only the lines Liquibase reads: an `--ignoreLines` directive
// and the lines it skips are left out. Atlas CE copies them and runs
// them, and Liquibase never does.
func liquibaseSQL(name string, data []byte) ([]byte, error) {
	scanned, err := liquibaserun.ScanFormattedSQL(name, string(data))
	if err != nil {
		return nil, err
	}
	var out []string
	for _, line := range scanned.Lines {
		if strings.TrimSpace(strings.ToLower(line)) == "--liquibase formatted sql" {
			continue
		}
		out = append(out, line)
	}
	converted := normalizeSQL([]byte(strings.Join(out, "\n")))
	if scanned.NoTransaction && converted != nil {
		return addAtlasNoTransactionDirective(converted), nil
	}
	return converted, nil
}

// trimSQL normalizes a body the way the community binary normalizes a goose file
// it found no directives in: surrounding whitespace goes, a single trailing
// newline is added, and interior blank lines are KEPT.
//
// [normalizeSQL] cannot be used for that case. It also drops blank lines between
// statements, which for a verbatim-preserved file would change the converted
// bytes and therefore its atlas.sum entry — leaving `atlas migrate import` and
// `ptah-compat migrate import` to disagree about a directory both call clean.
// Measured: a directive-free file of 83 bytes with one interior blank line is
// converted to 83 bytes by the community binary and would be 82 through
// normalizeSQL. Trailing blank lines and a missing final newline ARE normalized
// by both, which is why trimming is right and copying the bytes untouched is not.
func trimSQL(data []byte) []byte {
	sql := strings.TrimSpace(string(data))
	if sql == "" {
		return nil
	}
	return []byte(sql + "\n")
}

func normalizeSQL(data []byte) []byte {
	sql := strings.Join(dropSeparatorBlankLines(string(data)), "\n")
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return nil
	}
	return []byte(sql + "\n")
}

func dropSeparatorBlankLines(sql string) []string {
	var out []string
	state := sqlLiteralState{}
	for line := range strings.SplitSeq(sql, "\n") {
		if strings.TrimSpace(line) != "" || state.insideLiteral() {
			out = append(out, line)
		}
		state.update(line)
	}
	return out
}

type sqlLiteralState struct {
	inSingleQuote  bool
	inBlockComment bool
	dollarQuote    string
}

func (s sqlLiteralState) insideLiteral() bool {
	return s.inSingleQuote || s.inBlockComment || s.dollarQuote != ""
}

func (s *sqlLiteralState) update(line string) {
	for i := 0; i < len(line); i++ {
		if s.dollarQuote != "" {
			idx := strings.Index(line[i:], s.dollarQuote)
			if idx < 0 {
				return
			}
			i += idx + len(s.dollarQuote) - 1
			s.dollarQuote = ""
			continue
		}
		if s.inBlockComment {
			idx := strings.Index(line[i:], "*/")
			if idx < 0 {
				return
			}
			i += idx + len("*/") - 1
			s.inBlockComment = false
			continue
		}
		if s.inSingleQuote {
			if line[i] == '\'' {
				if i+1 < len(line) && line[i+1] == '\'' {
					i++
					continue
				}
				s.inSingleQuote = false
			}
			continue
		}
		next, ok := s.open(line, i)
		if !ok {
			return
		}
		i = next
	}
}

// open reads what opens at line[i], outside every literal, and returns the
// index of the last byte it read. It reports false at a line comment, which
// runs to the end of the line.
func (s *sqlLiteralState) open(line string, i int) (int, bool) {
	switch {
	case strings.HasPrefix(line[i:], "--"):
		return i, false
	case strings.HasPrefix(line[i:], "/*"):
		s.inBlockComment = true
		return i + 1, true
	case line[i] == '\'':
		s.inSingleQuote = true
		return i, true
	case lexer.NameStart(line[i]):
		// A name is read whole, so a dollar sign inside it, as in a$$b or
		// x$b$, opens no body: PostgreSQL 19 and ClickHouse 26.10 read it as
		// part of the name.
		return lexer.NameEnd(line, i) - 1, true
	}
	// The import knows no dialect, so a tag opens a body where either family
	// reads one: the heredoc rule's tags hold every tag the PostgreSQL rule
	// allows, a tag outside ASCII included, and `$1abc$` too. A body nothing
	// closes keeps its blank lines to the end of the file, as PostgreSQL reads
	// it, so no blank line inside a body is dropped. Where no tag opens, the tag
	// stopped at a byte that ends any name, so the bytes after the sign need no
	// reading of their own.
	if length, ok := lexer.HeredocDollarTags.OpeningTag(line[i:]); ok {
		s.dollarQuote = line[i : i+length]
		return i + length - 1, true
	}
	return i, true
}

func sanitizeName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.ReplaceAll(name, " ", "_")
	name = unsafeNameRe.ReplaceAllString(name, "")
	return strings.Trim(name, "_.-")
}

func sortEntries(entries []Entry) {
	slices.SortFunc(entries, func(a, b Entry) int {
		return strings.Compare(a.Name, b.Name)
	})
}

func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

// gooseDirectiveRemainder returns what follows a `-- +goose` marker, or reports
// that the line does not carry one.
//
// The separator is ANY run of whitespace, not one literal space. Requiring the
// space made a tab-separated directive invisible: the file then looked
// directive-free, and the raw-SQL path executed it whole. Measured on
// `-- +goose Up / CREATE TABLE t / -- +goose<TAB>Down / DROP TABLE t`, the
// community binary parses the Down and keeps the table at exit 0, while Ptah
// exited 0 having DROPPED it -- the same silent-rollback harm the near-miss
// guard exists to prevent, one keystroke away from it.
func gooseDirectiveRemainder(line string) (string, bool) {
	return gooseDirectiveRest(line, strings.HasPrefix)
}

// gooseDirectiveRemainderFold is [gooseDirectiveRemainder] for the near-miss
// guard, which matches the marker case-insensitively.
func gooseDirectiveRemainderFold(line string) (string, bool) {
	return gooseDirectiveRest(line, func(s, prefix string) bool {
		return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
	})
}

func gooseDirectiveRest(line string, hasPrefix func(string, string) bool) (string, bool) {
	marker := strings.TrimRight(goosePragmaPrefix, " ")
	if !hasPrefix(line, marker) {
		return "", false
	}
	rest := line[len(marker):]
	trimmed := strings.TrimLeft(rest, " \t")
	if trimmed == rest {
		// No separator at all: `-- +gooseUp` is not a directive.
		return "", false
	}
	return trimmed, true
}
