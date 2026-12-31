package migrator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"

	"ptah.run/dbschema"
	"ptah.run/internal/atlashash"
	"ptah.run/internal/projectedvolume"
	"ptah.run/internal/repaircommand"
	"ptah.run/migration/migrationfile"
)

// MigrationProvider provides a list of migrations
type MigrationProvider interface {
	// Migrations returns the migrations in the order they run. For Ptah files
	// and for migrations registered in code that is ascending version order.
	// For an Atlas directory it is the order of the file names, so version 10
	// of 10_b.sql comes before version 9 of 9_a.sql, and the last element is
	// not always the highest version.
	Migrations() []*Migration
}

// WholeHistoryProvider is implemented by a provider whose migrations are the
// entire history a database applied from it, rather than a selection its caller
// assembled.
//
// The rule that reports an applied revision with no file reads "nothing here
// holds that migration" off the provider, and only a provider that is the whole
// history can be read that way. A caller registering the one migration it wants
// applied next -- which [RegisteredMigrationProvider] exists for, and which the
// integration harness does per step -- would otherwise be reported as having
// lost every migration it did not register (stokaro/ptah#3446).
//
// [FSMigrationProvider] answers yes: it is the directory. A registered provider
// answers what its caller declared with
// [RegisteredMigrationProvider.AsWholeHistory], defaulting to no, because it
// cannot tell its two uses apart and only one of them can carry the rule.
// An embedder's own provider implements this to get the same check; it is
// exported for that reason, because a type outside this package has no other
// way to make the promise.
type WholeHistoryProvider interface {
	MigrationProvider

	// DescribesWholeHistory reports that this provider's migrations are all of
	// them. A provider that cannot promise it answers false, or does not
	// implement this interface at all. Either answer is the safe one: the rule
	// is then not asked.
	DescribesWholeHistory() bool
}

// RegisteredMigrationProvider is a simple in-memory implementation of MigrationProvider
type RegisteredMigrationProvider struct {
	mu           sync.Mutex
	migrations   []*Migration
	sorted       bool
	wholeHistory bool
}

// NewRegisteredMigrationProvider creates a new in-memory migration provider with the given migrations.
// The migrations will be sorted by version when accessed through the Migrations() method.
func NewRegisteredMigrationProvider(migrations ...*Migration) *RegisteredMigrationProvider {
	return &RegisteredMigrationProvider{
		migrations: slices.Clone(migrations),
	}
}

// AsWholeHistory declares that the migrations registered here are every
// migration a database applied from this provider, and returns the provider so
// the call can be chained onto the constructor.
//
// It is opt-in because a registered provider cannot tell the two uses apart. An
// application embedding its whole history registers all of it and wants a
// database holding a revision none of them account for to be refused -- an
// older binary in front of a database a newer release migrated is exactly that
// shape. A caller registering the one migration it wants applied next, which is
// equally what this type is for, would be refused on every run after the first
// if the same rule were applied to it.
//
// Declaring it when it is not true turns an ordinary incremental apply into a
// refusal. Declaring it when it is true is what turns the protection on.
func (p *RegisteredMigrationProvider) AsWholeHistory() *RegisteredMigrationProvider {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wholeHistory = true
	return p
}

// DescribesWholeHistory reports whether
// [RegisteredMigrationProvider.AsWholeHistory] declared these migrations to be
// the complete history. A provider straight from the constructor answers false.
func (p *RegisteredMigrationProvider) DescribesWholeHistory() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.wholeHistory
}

// Register adds a migration to the provider
func (p *RegisteredMigrationProvider) Register(migration *Migration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.migrations = append(p.migrations, migration)
	p.sorted = false
}

// Migrations returns the registered migrations in ascending version order.
func (p *RegisteredMigrationProvider) Migrations() []*Migration {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.maybeSortLocked()
	return slices.Clone(p.migrations)
}

// maybeSortLocked sorts the migrations if they are not sorted yet. The caller
// holds p.mu.
func (p *RegisteredMigrationProvider) maybeSortLocked() {
	if p.sorted {
		return
	}
	sortMigrations(p.migrations)
	p.sorted = true
}

// FSMigrationProvider is a migration provider that loads migrations from a filesystem.
// It scans the filesystem for migration files following the naming convention and
// automatically creates Migration instances from the SQL files.
type FSMigrationProvider struct {
	mu         sync.Mutex
	fsys       fs.FS
	migrations []*Migration
	hooks      statementExecutionHooks
	format     migrationfile.DirFormat
	// migrationFormats are the native migration formats the directory is
	// read with; see [WithMigrationFormats].
	migrationFormats []string
	// anyMigrationFormat reads a file of any native migration format; see
	// [WithAnyMigrationFormat].
	anyMigrationFormat     bool
	atlasTemplateData      any
	atlasRevisionVersions  map[int64]string
	atlasRevisionChecksums map[int64]string
	// atlasRevisionSources holds the up SQL as the source file of a converted
	// migration writes it; see [WithAtlasRevisionSources].
	atlasRevisionSources map[int64]string
	atlasRevisionTypes   map[int64]AtlasRevisionType
	atlasRepeatable      map[int64]bool
	// atlasSpellings is the version token each ordinary Atlas file spells, by
	// numeric version. A native revision table stores only the number, and
	// this is how a row read from one finds the key its file compares under.
	atlasSpellings map[int64]string
	// atlasPositions reports that the order key of every migration is its
	// position in execution order; see [atlasNeedsPositions].
	atlasPositions bool
	// ownTransactions marks every loaded migration as one of a directory
	// written for a runner that opens no transaction around a file; see
	// [WithOwnTransactions].
	ownTransactions bool
	// loadsRepeatables asks for the directory's repeatable migrations, which
	// repeatables then holds in execution order; see
	// [WithRepeatableMigrations].
	loadsRepeatables bool
	omitRepeatables  bool
	// atlasRepeatables reads R__<identity>.sql in a directory read in the
	// Atlas format as a repeatable migration rather than as version R; see
	// [WithAtlasRepeatableMigrations].
	atlasRepeatables bool
	// atlasVerbatimDescriptions records each Atlas file under its
	// [migrationfile.File.VerbatimDescription]; see
	// [WithAtlasVerbatimDescriptions].
	atlasVerbatimDescriptions bool
	repeatables               []*repeatableMigration
}

// FSProviderOption configures a FSMigrationProvider before it loads
// migrations.
type FSProviderOption func(*FSMigrationProvider)

type atlasParts struct {
	migration *Migration
	// upPath and downPath name the files the up and down migrations came
	// from, empty until one is loaded, so a second file for the same
	// direction is refused with both names.
	upPath   string
	downPath string
}

// WithStatementInterceptor makes every loaded migration consult the given
// interceptor for each statement (see StatementInterceptor).
func WithStatementInterceptor(interceptor StatementInterceptor) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.hooks.interceptor = interceptor
	}
}

// WithStatementValidator makes every loaded migration validate all statements
// before executing the first one.
func WithStatementValidator(validator StatementValidator) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.hooks.validator = validator
	}
}

// WithStatementObserver makes every loaded migration report successfully
// executed statements to the given observer (see StatementObserver).
func WithStatementObserver(observer StatementObserver) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.hooks.observer = observer
	}
}

// WithMigrationDirFormat selects how filesystem migrations are discovered.
// The default auto mode keeps existing Ptah-pair behavior when Ptah files are
// present and otherwise accepts Atlas single-file migrations.
func WithMigrationDirFormat(format migrationfile.DirFormat) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.format = format
	}
}

// WithMigrationFormats reads files of the native migration formats an
// engine declares, such as "docfix.json" in 0000000001_init.up.docfix.json,
// as migrations. Without it a Ptah-format directory holds SQL migrations
// only, and a file whose name has the shape of a migration in any other
// format is refused by name, never skipped; see [migrationfile.Reading]. An
// Atlas-format directory refuses such a file whatever the formats.
// [MigrationFormatsOf] returns the formats a connection's engine declares.
func WithMigrationFormats(formats ...string) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.migrationFormats = slices.Clone(formats)
	}
}

// WithAnyMigrationFormat reads a file of any native migration format as a
// migration, for a reader that resolves versions or lists the directory
// before it knows the engine. It runs nothing: a run reads the directory
// again with the formats of the engine it connected to, and a provider
// asked to split a format its engine does not declare refuses it.
func WithAnyMigrationFormat() FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.anyMigrationFormat = true
	}
}

// MigrationFormatsOf returns the native migration formats the engine conn
// serves declares, in its order: none for a nil connection, for a SQL
// engine, and for a provider engine that declares none.
func MigrationFormatsOf(conn *dbschema.DatabaseConnection) []string {
	if conn == nil {
		return nil
	}
	declares, ok := conn.SchemaWriter().(interface{ MigrationFormats() []string })
	if !ok {
		return nil
	}
	return declares.MigrationFormats()
}

// WithAtlasTemplateData supplies the data object used to render Atlas SQL
// template migrations. When omitted, templates render with AtlasTemplateData{}.
func WithAtlasTemplateData(data any) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasTemplateData = data
	}
}

// WithAtlasRevisionVersions supplies exact Atlas revision-table identities for
// migrations whose numeric [Migration.Version] is only an execution-order key.
// Keys absent from versions keep the revision identity parsed from the file
// name. A present empty value is an exact empty identity, not a fallback.
// A non-nil map also marks recorded identities that no current or historical
// mapping owns as retired source history: they remain readable and contribute
// their exact identity to source ordering without becoming pending migrations.
//
// Most callers do not need this option. It exists for adapters that convert a
// source migration layout into order-preserving numeric Atlas file names while
// retaining that source layout's opaque revision tokens.
func WithAtlasRevisionVersions(versions map[int64]string) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasRevisionVersions = maps.Clone(versions)
	}
}

// WithAtlasVerbatimDescriptions records the description of each Atlas file as
// Atlas itself records it, [migrationfile.File.VerbatimDescription], in place
// of the [migrationfile.File.RevisionDescription] Ptah records by default. The
// two differ where a separator follows the version: Atlas describes
// R__view.sql as "_view" and 1__init.sql as "_init", and Ptah as "view" and
// "init". The description reaches the revision table, the result of
// [Migrator.SetAtlasRevision] and the errors that name a revision.
//
// A caller reproducing the Atlas CLI selects it so a revision table it writes
// reads the same to Atlas. Without it the directory keeps Ptah's reading.
func WithAtlasVerbatimDescriptions() FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasVerbatimDescriptions = true
	}
}

// WithAtlasRevisionChecksums supplies the h1 hash the SOURCE directory's
// atlas.sum recorded for each converted execution-order key, so a revision row
// carries the checksum the source history uses rather than one recomputed from
// the converted bytes.
//
// Converting a foreign layout rebuilds it as up-only Atlas migrations with no
// integrity file, so such a migration has no Checksum and a revision row records
// the hex SHA-256 of its up SQL. A history the Atlas community binary wrote
// stores the atlas.sum h1 instead, and the two never compare equal, so without
// this option Ptah cannot continue such a history (stokaro/ptah#1209).
//
// Keys absent from checksums keep the pre-existing behavior, so a directory
// with no atlas.sum and every Ptah-written history are unaffected.
func WithAtlasRevisionChecksums(checksums map[int64]string) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasRevisionChecksums = maps.Clone(checksums)
	}
}

// WithAtlasRevisionSources supplies, for each converted execution-order key, the
// up SQL as the source file writes it. A revision row then records the SHA-256 of
// that text instead of the SHA-256 of the converted SQL.
//
// A conversion adds what the source layout leaves to the tool: a semicolon at the
// end of a statement block, or a directive that stands for an option. The row
// vouches for the file, and the file did not change when a converter writes such
// a line another way. A row that holds the checksum of the converted SQL still
// matches.
//
// A key absent from sources records the checksum of the converted SQL, which is
// the same value where the conversion changes nothing.
func WithAtlasRevisionSources(sources map[int64]string) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasRevisionSources = maps.Clone(sources)
	}
}

// WithAtlasRevisionTypes supplies Atlas revision-row types for migrations whose
// source format carries semantics lost by filename conversion. Keys absent from
// types retain the ordinary applied type.
func WithAtlasRevisionTypes(types map[int64]AtlasRevisionType) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasRevisionTypes = maps.Clone(types)
	}
}

// WithAtlasRepeatableVersions marks converted execution-order keys whose
// source migrations are Atlas repeatables. A compatibility adapter uses this
// when conversion preserves the SQL body and numeric order but loses the
// source file-name shape that carries repeatability.
func WithAtlasRepeatableVersions(versions []int64) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.atlasRepeatable = make(map[int64]bool, len(versions))
		for _, version := range versions {
			p.atlasRepeatable[version] = true
		}
	}
}

// atlasRevisionDescription is the description migrationFile is recorded under:
// the Atlas reading when [WithAtlasVerbatimDescriptions] selected it, and
// Ptah's otherwise.
func (p *FSMigrationProvider) atlasRevisionDescription(migrationFile migrationfile.File) string {
	if p.atlasVerbatimDescriptions {
		return migrationFile.VerbatimDescription
	}
	return migrationFile.RevisionDescription
}

// NewFSMigrationProvider creates a new filesystem-based migration provider.
// It returns an error if the filesystem cannot be scanned.
//
// In Ptah format every versioned migration needs both an up and a down file, and
// an incomplete one is an error. The provider also loads R__<identity>.sql
// unless the caller selects [WithoutRepeatableMigrations]. In Atlas format a
// migration without a down file is accepted, and rolling it back returns an
// [AtlasDownNotImplementedError].
func NewFSMigrationProvider(fsys fs.FS, opts ...FSProviderOption) (*FSMigrationProvider, error) {
	visible, err := projectedvolume.Visible(fsys)
	if err != nil {
		return nil, fmt.Errorf("failed to scan migrations directory: %w", err)
	}
	p := &FSMigrationProvider{fsys: visible}
	for _, opt := range opts {
		opt(p)
	}
	if p.format != migrationfile.DirFormatAtlas && !p.omitRepeatables {
		p.loadsRepeatables = true
	}
	p.hooks.ownTransactions = p.ownTransactions
	if err := p.load(); err != nil {
		return nil, err
	}
	if p.loadsRepeatables {
		if err := p.loadRepeatables(); err != nil {
			return nil, err
		}
	}
	for _, migration := range p.migrations {
		migration.ownTransactions = p.ownTransactions
	}
	return p, nil
}

// reading is how the provider reads the directory's files.
func (p *FSMigrationProvider) reading() migrationfile.Reading {
	return migrationfile.Reading{Format: p.format, MigrationFormats: p.migrationFormats, AnyMigrationFormat: p.anyMigrationFormat}
}

// discoverVersioned reads the directory's versioned files.
func (p *FSMigrationProvider) discoverVersioned() ([]migrationfile.File, error) {
	if !p.atlasRepeatables {
		return p.reading().Discover(p.fsys)
	}
	if err := p.refuseAtlasRepeatablesFormat(); err != nil {
		return nil, err
	}
	files, _, err := migrationfile.DiscoverAtlasRepeatables(p.fsys)
	return files, err
}

// discoverRepeatableFiles reads the directory's repeatable files.
func (p *FSMigrationProvider) discoverRepeatableFiles() ([]migrationfile.RepeatableFile, error) {
	if !p.atlasRepeatables {
		return p.reading().DiscoverRepeatables(p.fsys)
	}
	_, repeatables, err := migrationfile.DiscoverAtlasRepeatables(p.fsys)
	return repeatables, err
}

// refuseAtlasRepeatablesFormat refuses [WithAtlasRepeatableMigrations] over a
// directory not read in the Atlas format, where R__<identity>.sql already has
// the reading [WithRepeatableMigrations] gives it or none.
func (p *FSMigrationProvider) refuseAtlasRepeatablesFormat() error {
	if p.format == migrationfile.DirFormatAtlas {
		return nil
	}
	return fmt.Errorf("repeatable migrations in the Atlas reading need a directory read in the Atlas format, not %q",
		p.format)
}

// DescribesWholeHistory reports that this provider's migrations are the
// directory's own, which is every migration a database applied from it. It is
// always true: this provider reads a directory, and the directory is the
// history.
func (p *FSMigrationProvider) DescribesWholeHistory() bool { return true }

// Migrations returns the migrations loaded from the filesystem in the order they
// run: ascending version order for Ptah files, and file-name order for an Atlas
// directory; see [MigrationProvider].
func (p *FSMigrationProvider) Migrations() []*Migration {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.migrations)
}

// atlasRevisionVersionMap returns every source identity mapping supplied by a
// compatibility adapter, including identities for files a surviving baseline
// has squashed out of the current provider. The migrator needs those extra
// entries to interpret existing history and compute its high-water mark; only
// migrations actually loaded above receive an owned revision identity.
func (p *FSMigrationProvider) atlasRevisionVersionMap() map[int64]string {
	return maps.Clone(p.atlasRevisionVersions)
}

func (p *FSMigrationProvider) hasAtlasRevisionVersionMap() bool {
	return p.atlasRevisionVersions != nil
}

// hasAtlasPositions reports that every migration runs under its position in
// execution order rather than under the number its file name spells.
func (p *FSMigrationProvider) hasAtlasPositions() bool {
	return p.atlasPositions
}

// recordAtlasSumContribution adds what migrationFile contributes to the
// atlas.sum chain of migration: its bytes, unless the file is excluded from the
// sum, and whether its up file carries an entry of its own.
func (p *FSMigrationProvider) recordAtlasSumContribution(
	migration *Migration,
	migrationFile migrationfile.File,
	hashes map[string]string,
) error {
	raw, err := fs.ReadFile(p.fsys, migrationFile.Path)
	if err != nil {
		return fmt.Errorf("failed to read Atlas checksum source %s: %w", migrationFile.Path, err)
	}
	_, hasHashEntry := hashes[migrationFile.Path]
	migration.atlasSumContributions = append(migration.atlasSumContributions, atlasSumContribution{
		name:          migrationFile.Path,
		data:          raw,
		includeData:   !atlashash.IsSumIgnored(raw),
		revisionEntry: migrationFile.Direction == "up" && hasHashEntry,
	})
	return nil
}

// convertedLayout reports that the provider reads a layout converted from
// another tool, whose maps are keyed by the numbers its file names spell,
// which positions are not.
func (p *FSMigrationProvider) convertedLayout() bool {
	return len(p.atlasRevisionVersions) != 0 || len(p.atlasRevisionChecksums) != 0 ||
		len(p.atlasRevisionTypes) != 0 || len(p.atlasRepeatable) != 0
}

// recoveryReading is how the provider reads the directory, for the flags a
// recovery command names to read it the same way.
func (p *FSMigrationProvider) recoveryReading() repaircommand.Reading {
	return repaircommand.Reading{Dir: p.fsys, DirFormat: p.format, AtlasRepeatables: p.atlasRepeatables}
}

// atlasVersionSpelling returns the version token an ordinary Atlas file in
// this directory spells for version, such as 001 for 1. It reports false for
// a native directory, for a version no file carries, and for a repeatable or
// mapped file, whose identity is not a spelling of its number.
func (p *FSMigrationProvider) atlasVersionSpelling(version int64) (string, bool) {
	spelling, ok := p.atlasSpellings[version]
	return spelling, ok
}

func (p *FSMigrationProvider) load() error {
	files, err := p.discoverVersioned()
	if err != nil {
		return err
	}
	if len(files) == 0 {
		p.migrations = make([]*Migration, 0)
		return nil
	}
	if files[0].Format == migrationfile.DirFormatAtlas {
		return p.loadAtlas(files)
	}
	return p.loadPtah(files)
}

func (p *FSMigrationProvider) loadPtah(files []migrationfile.File) error {
	migrationsMap := make(map[int64]*Migration)
	foundFiles := make(map[int64]map[string]bool)

	for i := range files {
		migrationFile := files[i]
		if _, exists := migrationsMap[migrationFile.Version]; !exists {
			migrationsMap[migrationFile.Version] = &Migration{
				Version:      migrationFile.Version,
				Description:  migrationFile.Name,
				Up:           NoopMigrationFunc,
				Down:         NoopMigrationFunc,
				IsCheckpoint: migrationFile.IsCheckpoint,
			}
			foundFiles[migrationFile.Version] = make(map[string]bool)
		}

		foundFiles[migrationFile.Version][migrationFile.Direction] = true

		migration := migrationsMap[migrationFile.Version]
		// The up and down halves of one version must agree on whether they are
		// a checkpoint; a mixed pair is a malformed directory.
		if migration.IsCheckpoint != migrationFile.IsCheckpoint {
			return fmt.Errorf("migration version %d mixes checkpoint and non-checkpoint files", migrationFile.Version)
		}
		if migrationFile.MigrationFormat != "" {
			if err := p.loadNative(migration, migrationFile); err != nil {
				return err
			}
			continue
		}
		raw, err := fs.ReadFile(p.fsys, migrationFile.Path)
		if err != nil {
			return fmt.Errorf("failed to read %s migration %s: %w", migrationFile.Direction, migrationFile.Path, err)
		}
		sql := migrationfile.SQLText(string(raw))
		body, err := migrationFuncFromSQLContentWithMetadata(migrationFile.Path, sql, p.hooks)
		if err != nil {
			return fmt.Errorf("failed to load %s migration %s: %w", migrationFile.Direction, migrationFile.Path, err)
		}
		switch migrationFile.Direction {
		case "up":
			setMigrationUp(migration, body)
		case "down":
			setMigrationDown(migration, body)
		default:
			return fmt.Errorf("invalid migration direction: %s", migrationFile.Direction)
		}
	}

	// Validate that all migrations have both up and down files
	var incomplete []string
	for _, version := range slices.Sorted(maps.Keys(foundFiles)) {
		for _, direction := range []string{"up", "down"} {
			if !foundFiles[version][direction] {
				incomplete = append(incomplete, fmt.Sprintf("version %d (missing %s file)", version, direction))
			}
		}
	}
	if len(incomplete) > 0 {
		return fmt.Errorf("incomplete migrations found for %s", strings.Join(incomplete, ", "))
	}

	p.migrations = slices.Collect(maps.Values(migrationsMap))

	sortMigrations(p.migrations)

	return nil
}

// loadNative loads one file of a native migration format into migration.
// Discovery refuses a version whose files are written in more than one
// format, so both halves of a migration share the format.
func (p *FSMigrationProvider) loadNative(migration *Migration, migrationFile migrationfile.File) error {
	half, body, err := nativeMigrationFile(p.fsys, migrationFile.Path, migrationFile.MigrationFormat, p.hooks)
	if err != nil {
		return fmt.Errorf("failed to load %s migration %s: %w", migrationFile.Direction, migrationFile.Path, err)
	}
	migration.nativeFormat = migrationFile.MigrationFormat
	switch migrationFile.Direction {
	case "up":
		setMigrationUp(migration, half)
		migration.nativeUp = body
	case "down":
		setMigrationDown(migration, half)
		migration.nativeDown = body
	default:
		return fmt.Errorf("invalid migration direction: %s", migrationFile.Direction)
	}
	return nil
}

func (p *FSMigrationProvider) loadAtlas(files []migrationfile.File) error {
	hashes, err := readAtlasSumHashes(p.fsys)
	if err != nil {
		return err
	}
	positions := migrationfile.AtlasKeyedByPosition(files)
	if positions && p.convertedLayout() {
		return errors.New("a converted migration directory holds an Atlas version that is not a number")
	}
	partsByRevision := make(map[string]*atlasParts)
	spellings := make(map[int64]migrationfile.File)
	for i := range files {
		migrationFile := files[i]
		runtimeVersion := migrationFile.OrderKey
		revisionVersion, repeatable, mapped := p.atlasFileIdentity(migrationFile)
		if !repeatable && !mapped && migrationFile.Version > 0 {
			if err := recordAtlasSpelling(spellings, migrationFile); err != nil {
				return err
			}
		}
		parts := partsByRevision[revisionVersion]
		if parts != nil && parts.migration.Version != runtimeVersion &&
			(mapped || parts.migration.atlasRevisionVersionMapped) {
			return fmt.Errorf(
				"atlas revision identity %q maps migration order keys %d and %d",
				revisionVersion, parts.migration.Version, runtimeVersion,
			)
		}
		if parts == nil {
			parts = &atlasParts{migration: &Migration{
				Version:                    runtimeVersion,
				Description:                migrationFile.Name,
				atlasRevisionVersion:       revisionVersion,
				hasAtlasRevisionVersion:    true,
				atlasRevisionVersionMapped: mapped,
				atlasOrderKey:              migrationFile.Path,
				revisionDescription:        p.atlasRevisionDescription(migrationFile),
				hasRevisionDescription:     true,
				atlasRevisionType:          p.atlasRevisionTypes[migrationFile.Version],
				atlasRepeatable:            repeatable,
				atlasNumberless:            positions || migrationFile.Version == 0,
			}}
			partsByRevision[revisionVersion] = parts
		}
		p.recordAtlasHashes(parts.migration, migrationFile, hashes[migrationFile.Path], runtimeVersion)
		if err := p.recordAtlasSumContribution(parts.migration, migrationFile, hashes); err != nil {
			return err
		}
		if err := p.loadAtlasFile(parts, migrationFile); err != nil {
			return err
		}
	}

	migrations, err := completeAtlasMigrations(partsByRevision)
	if err != nil {
		return err
	}
	p.migrations = migrations
	p.atlasPositions = positions
	p.atlasSpellings = make(map[int64]string, len(spellings))
	if positions {
		// The key is a position, never a number a file spells, and no
		// revision table that records numbers keeps one; the migrator refuses
		// that table (refuseNumberlessVersionsInANumericTable).
		return nil
	}
	for version, file := range spellings {
		p.atlasSpellings[version] = file.RevisionVersion()
	}
	return nil
}

// completeAtlasMigrations returns the migration each revision's files make, in
// execution order, refusing a revision with a down file and no up file, and
// giving one with no down file a rollback that reports it has none. The refusal
// names the first such revision in execution order.
func completeAtlasMigrations(partsByRevision map[string]*atlasParts) ([]*Migration, error) {
	ordered := slices.Collect(maps.Values(partsByRevision))
	sort.Slice(ordered, func(i, j int) bool {
		return migrationLess(ordered[i].migration, ordered[j].migration)
	})
	migrations := make([]*Migration, 0, len(ordered))
	for _, parts := range ordered {
		if parts.upPath == "" {
			return nil, fmt.Errorf("Atlas migration version %s has down migration but no up migration", parts.migration.RevisionVersion())
		}
		if parts.downPath == "" {
			parts.migration.downUnavailable = true
			parts.migration.Down = func(_ context.Context, _ *dbschema.DatabaseConnection) error {
				return &AtlasDownNotImplementedError{
					Version:         parts.migration.Version,
					revisionVersion: parts.migration.RevisionVersion(),
					Description:     parts.migration.Description,
				}
			}
		}
		migrations = append(migrations, parts.migration)
	}
	return migrations, nil
}

// atlasFileIdentity returns the revision identity an Atlas file is recorded
// under, and whether that identity is a repeatable's or one a compatibility
// adapter mapped from a source tool's token.
func (p *FSMigrationProvider) atlasFileIdentity(
	migrationFile migrationfile.File,
) (revisionVersion string, repeatable, mapped bool) {
	revisionVersion = migrationFile.RevisionVersion()
	repeatable = migrationFile.Repeatable || p.atlasRepeatable[migrationFile.Version]
	if mappedRevisionVersion, ok := p.atlasRevisionVersions[migrationFile.Version]; ok {
		return mappedRevisionVersion, repeatable, true
	}
	return revisionVersion, repeatable, false
}

// recordAtlasSpelling refuses a directory that spells one version two ways,
// such as 1_a.sql beside 001_b.sql.
//
// Atlas keys its revision table on the spelling, so the two files are two
// revisions there, while Ptah orders migrations by number and the pair ties.
// Keeping one of them would apply the other in an order nothing declared.
func recordAtlasSpelling(spellings map[int64]migrationfile.File, file migrationfile.File) error {
	previous, seen := spellings[file.Version]
	if !seen {
		spellings[file.Version] = file
		return nil
	}
	if previous.RevisionVersion() == file.RevisionVersion() {
		return nil
	}
	return fmt.Errorf(
		"Atlas migration files %s and %s spell version %d two ways, %q and %q: "+
			"the revision table records the spelling and migrations run in numeric order, "+
			"so one version needs one spelling",
		previous.Path, file.Path, file.Version, previous.RevisionVersion(), file.RevisionVersion(),
	)
}

// recordAtlasHashes attaches the two checksums a converted migration can carry,
// and the source text its own checksum is computed from.
//
// The checksums are different things and are deliberately kept apart. sumHash is what
// THIS directory's own atlas.sum records, and it becomes the migration's
// checksum: it is what Ptah writes into a revision row. The source hash comes
// from the directory a foreign layout was converted FROM, whose atlas.sum the
// conversion drops, and it is only ever an accepted value.
//
// Writing the source hash instead would look tidier and be wrong. An atlas.sum
// h1 chains over every preceding file, so a Ptah history keyed on it would stop
// verifying the moment an unrelated migration was inserted ahead of it -- a
// shape Ptah supports and its mid-sequence-insertion tests cover
// (stokaro/ptah#1209).
func (p *FSMigrationProvider) recordAtlasHashes(
	migration *Migration,
	migrationFile migrationfile.File,
	sumHash string,
	runtimeVersion int64,
) {
	if migrationFile.Direction != "up" {
		return
	}
	if sumHash != "" {
		migration.Checksum = sumHash
	}
	if sourceHash := p.atlasRevisionChecksums[runtimeVersion]; sourceHash != "" {
		migration.sourceRevisionHash = sourceHash
	}
	if source, ok := p.atlasRevisionSources[runtimeVersion]; ok {
		migration.sourceUpSQL = new(source)
	}
}

func (p *FSMigrationProvider) loadAtlasFile(parts *atlasParts, migrationFile migrationfile.File) error {
	switch migrationFile.Direction {
	case "up":
		if parts.upPath != "" {
			return duplicateAtlasMigrationError("up", parts.upPath, migrationFile)
		}
		return p.loadAtlasUp(parts, migrationFile)
	case "down":
		if parts.downPath != "" {
			return duplicateAtlasMigrationError("down", parts.downPath, migrationFile)
		}
		return p.loadAtlasDown(parts, migrationFile)
	default:
		return fmt.Errorf("invalid Atlas migration direction: %s", migrationFile.Direction)
	}
}

func (p *FSMigrationProvider) loadAtlasUp(parts *atlasParts, migrationFile migrationfile.File) error {
	sql, _, err := migrationfile.RenderAtlasTemplateSQL(p.fsys, migrationFile.Path, p.atlasTemplateData)
	if err != nil {
		return fmt.Errorf("failed to load Atlas migration %s: %w", migrationFile.Path, err)
	}

	// Atlas marks checkpoints with an `-- atlas:checkpoint` file
	// directive rather than Ptah's `.checkpoint.` file-name marker. Detect it
	// here — before the migration body is wired up — so the migrator applies
	// the same bootstrap-or-skip semantics to externally produced Atlas
	// checkpoint directories.
	isCheckpoint, err := AtlasCheckpointFromSQL(migrationFile.Path, sql)
	if err != nil {
		return err
	}
	parts.migration.IsCheckpoint = isCheckpoint
	if !isCheckpoint {
		parts.migration.checkpointComment = checkpointCommentFromSQL(sql)
	}

	if isAtlasDirectionalMigrationFile(migrationFile) {
		up, err := migrationFuncFromSQLContentWithMetadata(migrationFile.Path, sql, p.hooks)
		if err != nil {
			return fmt.Errorf("failed to load Atlas migration %s: %w", migrationFile.Path, err)
		}
		setAtlasUp(parts, up, migrationFile.Path)
		return nil
	}

	atlasFile, err := atlasSQLMigrationFileFromSQLContentWithMetadata(migrationFile.Path, sql, p.hooks)
	if err != nil {
		return fmt.Errorf("failed to load Atlas migration %s: %w", migrationFile.Path, err)
	}
	setAtlasUp(parts, atlasFile.up, migrationFile.Path)
	if atlasFile.hasDown {
		if parts.downPath != "" {
			return duplicateAtlasMigrationError("down", parts.downPath, migrationFile)
		}
		setAtlasDown(parts, atlasFile.down, migrationFile.Path)
	}
	return nil
}

// duplicateAtlasMigrationError refuses a second file carrying the same
// direction of one revision, such as 20260101000000_a.sql beside
// 20260101000000_b.sql, and names both files. It is the refusal discovery
// gives a Ptah-format directory ([migrationfile.DuplicateFileError]); an Atlas
// revision's identity is known only here, where converted layouts and
// repeatable files have been read.
func duplicateAtlasMigrationError(direction, previousPath string, migrationFile migrationfile.File) error {
	return &migrationfile.DuplicateFileError{
		Format:    migrationfile.DirFormatAtlas,
		Direction: direction,
		Version:   migrationFile.RevisionVersion(),
		Files:     []string{previousPath, migrationFile.Path},
	}
}

func (p *FSMigrationProvider) loadAtlasDown(parts *atlasParts, migrationFile migrationfile.File) error {
	sql, _, err := migrationfile.RenderAtlasTemplateSQL(p.fsys, migrationFile.Path, p.atlasTemplateData)
	if err != nil {
		return fmt.Errorf("failed to load Atlas migration %s: %w", migrationFile.Path, err)
	}
	down, err := migrationFuncFromSQLContentWithMetadata(migrationFile.Path, sql, p.hooks)
	if err != nil {
		return fmt.Errorf("failed to load Atlas migration %s: %w", migrationFile.Path, err)
	}
	setAtlasDown(parts, down, migrationFile.Path)
	return nil
}

func setAtlasUp(parts *atlasParts, up sqlMigrationFile, sourcePath string) {
	setMigrationUp(parts.migration, up)
	parts.upPath = sourcePath
}

func setMigrationUp(migration *Migration, up sqlMigrationFile) {
	migration.Up = func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
		txMode := migration.parsedUpTxModeForDialect(databaseConnectionDialect(conn))
		if txMode.Err != nil {
			return txMode.Err
		}
		return up.fn(ctx, conn, migrationExecutionModeForFileTxMode(txMode.Mode))
	}
	migration.upSQLFunc = up.fn
	migration.upInterceptor = up.interceptor
	migration.upOwnsTransactions = up.ownsTransactions
	migration.upRefuseInsideTransaction = up.refuseInsideTransaction
	migration.upRefuseByHooks = up.refuseByHooks
	migration.UpSQL = up.sql
	migration.atlasCheckFiles = up.checkFiles
	migration.upStrayDown = up.strayDown
	migration.UpTimeouts = up.timeouts
	migration.upParsedTimeouts = up.timeouts
	migration.upTimeoutsFromSQL = true
	migration.UpTxMode = up.txMode
	migration.upParsedTxMode = up.txMode
	migration.upTxModeFromSQL = true
	migration.upTxModeSource = up.txModeSource
	migration.upTxModeErr = up.txModeErr
	migration.upSourcePath = up.sourcePath
}

func setAtlasDown(parts *atlasParts, down sqlMigrationFile, sourcePath string) {
	setMigrationDown(parts.migration, down)
	parts.downPath = sourcePath
}

func setMigrationDown(migration *Migration, down sqlMigrationFile) {
	migration.Down = func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
		txMode := migration.parsedDownTxModeForDialect(databaseConnectionDialect(conn))
		if txMode.Err != nil {
			return txMode.Err
		}
		return down.fn(ctx, conn, migrationExecutionModeForFileTxMode(txMode.Mode))
	}
	migration.downSQLFunc = down.fn
	migration.downInterceptor = down.interceptor
	migration.downRefuseInsideTransaction = down.refuseInsideTransaction
	migration.downRefuseByHooks = down.refuseByHooks
	migration.DownSQL = down.sql
	migration.downCheckFiles = down.checkFiles
	migration.downStrayDown = down.strayDown
	migration.DownTimeouts = down.timeouts
	migration.downParsedTimeouts = down.timeouts
	migration.downTimeoutsFromSQL = true
	migration.DownTxMode = down.txMode
	migration.downParsedTxMode = down.txMode
	migration.downTxModeFromSQL = true
	migration.downTxModeSource = down.txModeSource
	migration.downTxModeErr = down.txModeErr
	migration.downSourcePath = down.sourcePath
}

func isAtlasDirectionalMigrationFile(file migrationfile.File) bool {
	base := path.Base(file.Path)
	return strings.HasSuffix(base, ".up.sql") || strings.HasSuffix(base, ".down.sql")
}

func readAtlasSumHashes(fsys fs.FS) (map[string]string, error) {
	data, err := fs.ReadFile(fsys, "atlas.sum")
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return make(map[string]string), nil
		}
		return nil, fmt.Errorf("failed to read atlas.sum: %w", err)
	}
	hashes := make(map[string]string)
	lines := strings.Split(strings.TrimRight(string(data), "\r\n"), "\n")
	for _, line := range lines[1:] {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		idx := strings.LastIndex(line, " ")
		if idx <= 0 || idx == len(line)-1 {
			return nil, fmt.Errorf("malformed atlas.sum entry line: %q", line)
		}
		hashes[line[:idx]] = line[idx+1:]
	}
	return hashes, nil
}

// A shadow replay can wrap a file provider. Keep its file order when
// checking the wrapper, including Atlas names whose numeric order differs.
func migrationLess(a, b *Migration) bool {
	if a == nil || b == nil {
		return a == nil && b != nil
	}
	if a.atlasOrderKey != "" || b.atlasOrderKey != "" {
		return a.atlasOrderKey < b.atlasOrderKey
	}
	return a.Version < b.Version
}

func sortMigrations(migrations []*Migration) {
	sort.Slice(migrations, func(i, j int) bool {
		return migrationLess(migrations[i], migrations[j])
	})
}

// A provider can register more migrations between runs. Check each run
// before initialization creates metadata or a selection reads a version.
func validateProviderVersions(provider MigrationProvider) error {
	if provider == nil {
		return nil
	}
	if _, ok := provider.(*FSMigrationProvider); ok {
		// Discovery already checked these entries. Atlas can order them
		// by a source identity rather than a numeric file version.
		return nil
	}
	var previous *Migration
	for i, migration := range provider.Migrations() {
		if migration == nil {
			return fmt.Errorf("migration provider entry %d is nil", i+1)
		}
		switch {
		case migration.Version < 1:
			return fmt.Errorf("invalid migration version %d: versions start at 1", migration.Version)
		case previous != nil && migration.Version == previous.Version:
			return fmt.Errorf("duplicate migration version %d", migration.Version)
		case previous != nil && migrationLess(migration, previous):
			return fmt.Errorf("migration version %d follows %d: the provider must return versions in ascending order", migration.Version, previous.Version)
		}
		previous = migration
	}
	return nil
}
