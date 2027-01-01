package lint

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/filetx"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/repeatableset"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlsyntax"
	"ptah.run/migration/migrationfile"
)

// errNoSQLMigrationFiles reports a directory holding no *.sql file at all. It
// is a sentinel rather than an inline message because the Atlas-compatible
// profile answers it with an empty analysis instead of a failure, and telling
// the two apart by message text would break the moment the wording changed.
var errNoSQLMigrationFiles = errors.New("no *.sql migration files found")

// loadAnalyzableSources reads the SQL sources to analyze, returning an empty
// set for a directory that holds none on a surface where that is nothing to do
// rather than a failure. Every step below iterates over the returned names, so
// an empty set analyzes to an empty result with no branch of its own.
//
// An empty migration directory analyzes to nothing on the Atlas-compatible
// surface, where the pinned community binary exits 0 with no output for
// `migrate lint --latest 1` on one.
//
// The native profile keeps the refusal: `ptah migrations lint` names a
// directory to analyze, and answering "no findings" for a directory that holds
// nothing to analyze reports success for work never done. The Atlas surface
// cannot afford that reading, because its verb runs in a repository's CI
// before the first migration exists (stokaro/ptah#1241, adjacent to item 7).
//
// The native profile also refuses a directory that holds a migration file of a
// native format, or a name that comes close to one, beside its SQL or alone,
// as [Options.MigrationFormats] says: lint reads SQL and cannot judge such a
// file, and a run refuses the directory unless its engine declares the
// format, so passing it would report a directory lint never read in full. The
// Atlas surface reads the SQL files the community binary reads and is left as
// it is.
func loadAnalyzableSources(
	fsys fs.FS,
	format migrationfile.DirFormat,
	opts Options,
) (sqlSources, []string, error) {
	if opts.Compatibility != CompatibilityProfileAtlas {
		if err := refuseNativeFiles(fsys, format, opts); err != nil {
			return nil, nil, err
		}
	}
	sources, names, err := loadSQLSources(fsys)
	if err == nil {
		return sources, names, nil
	}
	if (opts.Compatibility == CompatibilityProfileAtlas || len(opts.Selection.History) > 0) && errors.Is(err, errNoSQLMigrationFiles) {
		return make(sqlSources), nil, nil
	}
	return nil, nil, err
}

// refuseNativeFiles refuses the files of fsys lint cannot judge and must not
// pass: a selected migration of a format the engine declares, and, whatever
// the selection, a migration of any other format other than SQL and a
// top-level name that comes close to a migration file's name, which a run
// refuses.
func refuseNativeFiles(fsys fs.FS, format migrationfile.DirFormat, opts Options) error {
	native, err := migrationfile.Reading{Format: format, MigrationFormats: opts.MigrationFormats}.NativeFileNames(fsys)
	if err != nil {
		return err
	}
	native = slices.DeleteFunc(native, func(name string) bool {
		file, err := migrationfile.ParseNativeFileName(path.Base(name))
		return err == nil && slices.Contains(opts.MigrationFormats, file.MigrationFormat) &&
			!selectionIncludes(opts.Selection, name, file.Version, file.RevisionVersion(), true, nil)
	})
	if len(native) == 0 {
		return nil
	}
	return fmt.Errorf("lint reads SQL migrations and cannot judge a migration file of a native format, "+
		"or a name that comes close to one: %s", strings.Join(native, ", "))
}

// CompatibilityProfile selects command-surface-specific lint semantics.
type CompatibilityProfile string

const (
	// CompatibilityProfileNative preserves Ptah rule names, directives, and
	// safety behavior. It is the zero value and the default for every native
	// API and command.
	CompatibilityProfileNative CompatibilityProfile = ""
	// CompatibilityProfileAtlas enables Atlas directive aliases and file-header
	// suppression semantics without changing native Ptah behavior.
	CompatibilityProfileAtlas CompatibilityProfile = "atlas"
)

// SourceSpan identifies a half-open byte range in [File.SQL].
type SourceSpan struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

// SubjectKind identifies the kind of schema object affected by a finding.
type SubjectKind string

const (
	// SubjectTable identifies a database table.
	SubjectTable SubjectKind = "table"
	// SubjectColumn identifies a database column.
	SubjectColumn SubjectKind = "column"
	// SubjectSchema identifies a schema. A finding on a dropped schema lists
	// it first and then the tables the schema holds where the dev database
	// showed them, each a [SubjectTable] whose Parent is the schema.
	SubjectSchema SubjectKind = "schema"
	// SubjectConstraint identifies a named table constraint. Parent is the
	// table and ConstraintType the kind the dev database records for it.
	SubjectConstraint SubjectKind = "constraint"
	// SubjectIndex identifies a named index, or the unique constraint that
	// builds one. Parent is the table. A finding on a unique index lists it
	// first and then its key columns as written; an index the server names
	// itself is not listed.
	SubjectIndex SubjectKind = "index"
)

// Subject identifies one schema object affected by a finding.
type Subject struct {
	Kind     SubjectKind `json:"kind"`
	Name     string      `json:"name"`
	Parent   string      `json:"parent,omitempty"`
	DataType string      `json:"data_type,omitempty"`
	// ConstraintType is the kind of a [SubjectConstraint] as the schema state
	// its version starts from records it, and empty where that state was not
	// read or does not hold the constraint.
	ConstraintType lintext.BaselineConstraintKind `json:"constraint_type,omitempty"`
}

// FindingContext ties a finding to one exact statement and its affected
// schema objects. File-level findings have a nil context.
type FindingContext struct {
	StatementIndex int       `json:"statement_index"`
	Subjects       []Subject `json:"subjects,omitempty"`
}

// Finding is one rule hit in one migration file.
type Finding struct {
	// Rule is the name of the rule that reported the finding, its identity:
	// `category/name`, such as `destructive/drop-table`. It is the spelling a
	// selector uses; [SelectorSelects] says how one matches.
	Rule     string   `json:"rule"`
	Title    string   `json:"title"`
	Severity Severity `json:"severity"`
	File     string   `json:"file"`
	// Line is the 1-based line of the offending statement's first token;
	// zero for file-level findings (naming, pairing).
	Line    int    `json:"line,omitempty"`
	Message string `json:"message"`
	// Context identifies the exact analyzed statement. Renderers should use it
	// instead of trying to match findings back to statements by line number.
	Context *FindingContext `json:"context,omitempty"`
	// Prechecked means a before-migration assertion proves the data
	// condition the finding would otherwise recommend.
	Prechecked bool `json:"prechecked,omitempty"`
}

// Statement is one SQL statement of a migration file, in the forms rules
// consume.
type Statement struct {
	// Index is this statement's stable zero-based position in [File.Statements].
	Index int
	// Span is the statement's byte range in [File.SQL].
	Span SourceSpan
	// SQL is the raw statement text as written (comments included). For a
	// statement a SQL Server EXEC runs from a string literal it is the text
	// the server runs, each quote the literal doubles read as one, and Span is
	// where that text stands inside the literal.
	SQL string
	// Canonical is the comment-stripped, whitespace-collapsed, uppercased
	// display form. String literals keep their original case.
	Canonical string
	// Routine is the parsed routine this statement defines, nil when it defines
	// none and nil when no dialect was given to parse it with.
	//
	// It exists because Words cannot answer for a body. A `$$`-quoted body
	// arrives as ONE word -- the whole body is a single string literal -- while
	// a `BEGIN ATOMIC` or MySQL `BEGIN…END` body is fully tokenized, so a rule
	// scanning Words would answer differently depending on how the author
	// quoted the body (stokaro/ptah#2357).
	Routine *RoutineDefinition
	// Words is the token-word sequence the built-in rules scan: comments and
	// whitespace dropped, bare keywords/identifiers uppercased, punctuation
	// as its own entry, string literals and quoted identifiers kept verbatim
	// as single opaque words (so a literal containing "DROP COLUMN" or a
	// column named "type" can never impersonate a keyword).
	Words []string
	// Line is the 1-based line number of the statement's first token.
	Line int
	// Target is the server this run plans against, the same value every other
	// statement of the run carries. A rule whose verdict depends on the server
	// reads Target.Capabilities; see [Target].
	Target          Target
	sourceWords     []string
	suppressedRules []noLintTarget
	// effects are the facts the statement's owner reported about it; see
	// [lintext.Effect].
	effects []lintext.Effect
	// unparsed is why the parser could not read a statement [Options.Unparsed]
	// covers, and empty otherwise.
	unparsed string
	// carrier is what the statement runs beside its own words, nil for one that
	// runs nothing else.
	carrier *carrier
	// carried marks a statement a carrier runs, and partial one of whose words
	// only a part is known, since the carrier builds it when it runs.
	carried bool
	partial bool
	// observed marks a statement that states what the dev database showed its
	// carrier to change ([Options.Observed]), so it ran.
	observed bool
	// reread is the statement as a session with another string syntax reads it
	// ([lintscan.Mode.Reread]), nil where it reads the same.
	reread *carriedStatement
	// branches are [lintext.Statement.Branches].
	branches []lintext.Branch
}

// runsWith is [lintext.Statement.RunsWith] of the two statements.
func (s *Statement) runsWith(other *Statement) bool {
	return lintext.Statement{Branches: s.branches}.RunsWith(lintext.Statement{Branches: other.branches})
}

// hasEffect reports whether the statement's owner reported fact about it.
func (s *Statement) hasEffect(fact lintext.Fact) bool {
	return slices.ContainsFunc(s.effects, func(effect lintext.Effect) bool { return effect.Fact == fact })
}

// File is one migration file prepared for linting.
type File struct {
	databaseChange DatabaseChange
	// Path is the file path as it should appear in findings (reporting
	// prefix included).
	Path string
	// Name is the slash-separated path of the file relative to the linted
	// directory (bare file name for root-level files).
	Name string
	// Source is the migration file exactly as captured from the input
	// filesystem.
	Source string
	// SQL is the executable SQL analyzed by the linter. It differs from
	// Source when the file starts with a byte order mark, which
	// [migrationfile.SQLText] removes as the migrator does, when an Atlas
	// SQL template is rendered, or when a txtar migration.sql section is
	// extracted. Statement spans index SQL; reported line numbers
	// are translated back to Source.
	SQL string
	// Version is the parsed migration version, or zero when the name is not
	// recognized. In an Atlas directory whose files run under their positions
	// in execution order ([migrationfile.AtlasKeyedByPosition]), such as one
	// holding v1_x.sql, it is that position, the key the migrator runs the
	// file under, and RevisionVersion is the version the name spells.
	Version int64
	// RevisionVersion is the revision-table token for parsed migration files.
	// Atlas repeatables use string keys such as "3R" and "R".
	RevisionVersion string
	// Repeatable reports whether the migrator classifies this as a repeatable
	// migration rather than an ordered version: an Atlas repeatable version
	// such as "R" or "3R", or, under the native profile, an
	// R__<identity>.sql file of a directory read in the Ptah format, which
	// `ptah migrations up` runs after every versioned migration and again
	// whenever its content changes. That file has no Version, RevisionVersion
	// or Direction, and no down file.
	Repeatable bool
	// Selected reports whether this file belongs to the requested version
	// selection. Analysis keeps unselected files so reports can distinguish a
	// changeset from the complete migration directory.
	Selected bool
	// Ignored reports whether the Atlas compatibility profile classified this
	// file as wholly ignored through a file-header nolint directive. Native
	// analysis never sets this field.
	Ignored bool
	// Direction is the migration direction ("up"/"down") exactly as the
	// migrator's name parser classifies this file; empty when the migrator
	// cannot parse the name as a versioned file.
	Direction string
	// IsUp reports whether statement rules treat this as an up migration:
	// the migrator parses it as up, its name carries the .up.sql suffix, or it
	// is a repeatable migration of a directory read in the Ptah format.
	IsUp bool
	// IsDown reports whether this is the rollback half of a migration: the
	// migrator parses it as down, or its name carries the .down.sql suffix.
	//
	// A down file is executed against a production database exactly like an up
	// file, so a hazard in one is a hazard in the other. Rules stay up-only by
	// default because most of them describe a forward change, and the ones that
	// describe a statement's cost or its executability opt in with
	// [Rule.AppliesToDown].
	IsDown bool
	// HasPair reports whether the matching counterpart file (down for up,
	// up for down) exists in the same directory.
	HasPair bool
	// WellFormedName reports whether the name matches the documented
	// NNNNNNNNNN_description.(up|down).sql convention, checked
	// independently of the migrator's parser as defense in depth (see the
	// strictNameRe comment), or names a repeatable migration the migrator
	// runs.
	WellFormedName bool
	// RunRefusal says why a run refuses the directory for this file, and what
	// to do about it, or is empty when a run reads the file. The migrator's
	// reading of the directory leaves the file out at its top level (see
	// [migrationfile.UnreadFilesError]), or another file of a Ptah-format
	// directory carries the file's version and direction (see
	// [migrationfile.DuplicateFileError]), or the revision table the run
	// records versions in cannot keep the version the file spells (see
	// [Options.AtlasRevisionTable]). The Atlas profile marks no file.
	RunRefusal string
	// NoTransaction reports whether file-scoped directives opt this migration
	// out of the migrator's transaction wrapper, or the migration runs without
	// one because its directory's runner sends its one statement alone; see
	// [Options.TransactionOwner].
	NoTransaction bool
	// Target is the server this run plans against, the same value every file
	// of the run carries and the one each of its [Statement]s carries. See
	// [Target].
	Target Target
	// Statements holds the parsed statements of up and down migrations. Empty
	// for any other file. A rule that reads them without checking direction
	// gets both, which is why every direction-sensitive rule tests IsUp.
	Statements []Statement
	// Changes holds the semantic schema changes this up migration expresses,
	// recovered from Ptah's dialect-aware SQL parser. Empty for down migrations
	// and for files whose statements express no structural change. One statement
	// can contribute zero, one, or several changes, so len(Changes) is not the
	// statement count. Ordered by statement, then by the order changes appear
	// within each statement.
	Changes []SchemaChange
	// scopeExcluded holds the statement indexes the reviewed-schema filter left
	// out, so a finding about one of them is dropped by the same decision that
	// dropped its change. Without it the two disagreed: a rule that attaches no
	// subject produced a finding for a statement the scope had already removed
	// from the counts (stokaro/ptah#1249).
	scopeExcluded map[int]bool
	// stateDecided holds the statement indexes whose change only the
	// starting state decides, which a count that reads that state asks for
	// ([ChangeCount]).
	stateDecided []int
	// changed holds every change the statements of an up file make inside the
	// scope, before the starting state or the count leaves any out, for the
	// rules that pass over a statement the state shows to change nothing
	// ([skipsStatement]).
	changed []countedChange
	// reviewed is the schema the run reviews, which tells the predicates that
	// read the starting state which qualifier names the schema it was read
	// from ([stateRef]).
	reviewed        schemaScope
	suppressedRules []noLintTarget
	// compatibility is the profile this run was started with. A rule reads it
	// when the two command surfaces model the same statement differently; see
	// [renamedNames] for the one construct where they do.
	compatibility CompatibilityProfile
	// dialect is the target the run was started with, for the rules whose
	// measured answer differs between the two engines of one family.
	dialect string
	// transactionOwner is who opens the transaction the file runs in; see
	// [Options.TransactionOwner].
	transactionOwner lintext.TransactionOwner
	// owners are the owners whose syntax the file's statements carry, the
	// SQL set of the run's runtime.
	owners sqlext.Set
	// atlasSelectors reads this file's `atlas:nolint` comments under the
	// compatibility profile; see [Options.AtlasSelectors].
	atlasSelectors AtlasSelectors
	// naming is the project's naming convention, compiled, or nil when the
	// run configured none.
	naming *namingPolicy
	// complexity is the project's routine complexity limits, nil when the run
	// configured none, and routines are what each routine an up file defines
	// measures; see [measureRoutines].
	complexity *ComplexityConfig
	routines   []routineMeasure
	// extensions are the dev database's answers to the run's extension
	// requests, nil when the run read none; see [Options.Extensions].
	extensions *ExtensionAssessments
	// baseline is the schema state this file's version starts from, when the
	// caller supplied one. Rules read it for facts the statement cannot carry.
	baseline lintkit.State
	// atStart is the generated columns and the named constraints a live
	// database reports for this file's version, read where baseline is
	// unread ([Options.GeneratedAtStart], [Options.ConstraintsAtStart]).
	atStart        lintkit.State
	rebuildChanges map[int]lintkit.RebuildChange
	// dependents is what reads each column in that same starting state.
	dependents baselineDependents
	// sessionStart is where the session that runs the file stands when it
	// starts; see [Options.SessionSchema].
	sessionStart lintkit.Session
	// split reports a file whose SQL is split into statements: an up or a
	// down file. lineOffset is the line of Source its SQL starts on, which a
	// statement's line in the SQL is moved by.
	split      bool
	lineOffset int
	// txModeNamed reports a file whose directives name a transaction mode,
	// which a file of a directory whose runner wraps nothing keeps.
	txModeNamed bool
	// contract holds the statements in the forms the owners read them, each
	// line moved by lineOffset: what a check request carries, and what the
	// recognizers this package shares with the owners take.
	contract []lintext.Statement
	// judged are the facts the run's split judged for every statement: for
	// those, a statement's effects are the whole answer.
	judged []lintext.Fact
	// expanded is the file with the statements its carriers run placed behind
	// them, nil where no statement carries another ([File.analyzed]).
	expanded *expansion
	// awaitsObservation marks a selected up file with a statement that the run
	// judges by its observed change ([Options.Observed]).
	awaitsObservation bool
	// names and own are read on first use: see [namesOf] and [File.ownsTable].
	names   *fileNames
	own     *ownTables
	history HistoryChange
}

// VersionSelection selects migration versions while preserving the difference
// between no selector and an explicitly empty changeset.
type VersionSelection struct {
	// History records changes to versioned files relative to the merge base,
	// keyed by path within the migration directory.
	History map[string]HistoryChange
	// Versions lists selected migration versions.
	Versions []int64
	// VersionKeys lists selected revision-table tokens. It is used for
	// Atlas-style repeatable files whose identity is not only numeric.
	VersionKeys []string
	// Repeatables lists selected repeatable migrations of a directory read in
	// the Ptah format, by their slash-separated path relative to the linted
	// directory, as [File.Name] spells it.
	Repeatables []string
	// Restricted reports whether the selectors are an explicit selection. When
	// true, empty selectors select no migrations, and a repeatable migration is
	// selected only when Repeatables lists it.
	Restricted bool
}

// Analysis is an immutable migration lint result. Its accessors return deep
// copies, so callers cannot modify the captured files, findings, or source
// snapshot.
type Analysis struct {
	files            []File
	findings         []Finding
	snapshot         fsnapshot.Snapshot
	baselineVersions []int64
	extensions       []ExtensionRequest
	extensionAt      []int64
	addBackAt        []int64
	addedBack        []lintext.BaselineConstraint
	unmetInputs      []UnmetInput
	unjudged         []UnjudgedStatement
	target           Target
}

// Target returns the server this analysis planned against, resolved from
// [Options.Target] or defaulted to the dialect. A report that names what it
// planned against reads it here rather than repeating the resolution, so the
// sentence a reader sees and the set the rules read cannot disagree.
//
// The Target is a copy, like every other view this type hands out.
func (a Analysis) Target() Target {
	return a.target
}

// Files returns every prepared migration file in the captured directory.
func (a Analysis) Files() []File {
	return cloneFiles(a.files)
}

// SelectedFiles returns the prepared files selected for linting.
func (a Analysis) SelectedFiles() []File {
	files := make([]File, 0, len(a.files))
	for i := range a.files {
		if a.files[i].Selected {
			files = append(files, cloneFile(a.files[i]))
		}
	}
	return files
}

// Findings returns the ordered lint findings.
func (a Analysis) Findings() []Finding {
	return cloneFindings(a.findings)
}

// BaselineVersions returns the analyzed migration versions whose starting
// schema state would let a second analysis say more than SQL text alone can,
// sorted ascending.
//
// It is empty for a run that already has nothing to gain, so a caller can skip
// the dev-database round trips and the second analysis entirely. Feed the
// versions back through [Options.Baseline]; see [lintext.BaselineColumn].
func (a Analysis) BaselineVersions() []int64 {
	return slices.Clone(a.baselineVersions)
}

// ExtensionRequests returns the extensions the selected up files create or
// update, for a rule the run applies that reads what a dev database installs
// for them, each once and sorted by extension, version and cascade.
//
// It is empty for a run with nothing to ask about, so a caller can skip the
// dev-database read and the advisory data. Feed the answers back through
// [Options.Extensions]; a run whose extension statements none could be read
// still passes an [ExtensionAssessments] with no answers, so those statements
// are reported with the reason rather than counted as an unmet input.
func (a Analysis) ExtensionRequests() []ExtensionRequest {
	return slices.Clone(a.extensions)
}

// ExtensionVersions returns the versions of the up files that hold an
// extension statement the rules that read [Options.Extensions] judge, read or
// not, sorted: the versions at whose start a caller reads which extensions the
// dev database holds, for [ExtensionAssessments.Held]. It is empty exactly
// when no file needs [Options.Extensions].
func (a Analysis) ExtensionVersions() []int64 {
	return slices.Clone(a.extensionAt)
}

// AddBackVersions returns the versions of the selected up files that drop a
// constraint or a column a later statement of the file adds back, sorted:
// the drops only the state the version starts from can clear
// ([Options.ConstraintsAtStart], [Options.GeneratedAtStart]). A caller that
// would read that state from a live database reads it only for these
// versions; any other drop stays reported whatever the state holds. A table
// is matched by its last name component here, so a version may be listed
// whose add-back the state then rejects.
func (a Analysis) AddBackVersions() []int64 {
	return slices.Clone(a.addBackAt)
}

// AddedBack returns the constraints the selected up files drop and add back
// with the definition the starting state holds, which is what keeps their
// drops out of [Analysis.Findings], in file and statement order. Each is the
// row of the state, with the version of its file; a row the state wrote
// without a schema is in the state's default schema
// ([Options.DefaultSchemaAtStart]). It is empty where no state was read.
//
// No reading of a file can prove that the statements between a drop and its
// add-back run no code a user wrote: a trigger, a CHECK that calls a function
// or a column default can move the add-back to another table. A caller that
// applies the files lets these drops through only where it verifies on the
// server, before the migration commits, that each constraint came back to
// its table with its definition.
func (a Analysis) AddedBack() []lintext.BaselineConstraint {
	constraints := slices.Clone(a.addedBack)
	for i := range constraints {
		constraint := &constraints[i]
		constraint.Columns = slices.Clone(constraint.Columns)
		constraint.ForeignColumns = slices.Clone(constraint.ForeignColumns)
		constraint.Include = slices.Clone(constraint.Include)
	}
	return constraints
}

// UnmetInputs returns every rule that asked for an analyzer input this run did
// not supply, ordered by file and then by rule name.
//
// It is empty for a run that gave every rule what it asked for, which is every
// run whose second pass had a baseline and every run with nothing to resolve.
// A non-empty result means the analysis was thinner than the same directory
// would get with a dev database it could read -- not that anything failed, and
// not that the findings reported are wrong (stokaro/ptah#1632).
func (a Analysis) UnmetInputs() []UnmetInput {
	return slices.Clone(a.unmetInputs)
}

// UnjudgedStatements returns the statements of the selected files an engine
// owner declined to judge on a run that names no dialect, in file and line
// order.
//
// Such a run splits with a scanner that knows no dialect, and asks every
// owner for the facts only it recognizes, such as a drop that loses state a
// new object does not get back. An owner whose own lexing would split a text
// differently declines it rather than guess, so a rule reading those facts
// knows nothing about the statement. That is a gap in the analysis, not a
// clean statement, and naming it is how it stays visible.
func (a Analysis) UnjudgedStatements() []UnjudgedStatement {
	return slices.Clone(a.unjudged)
}

// UnjudgedStatement is one statement an engine owner declined to judge.
type UnjudgedStatement struct {
	// Target is the target whose owner declined.
	Target string
	// File is the migration file as findings name it, and Line the line of
	// the statement's first token.
	File string
	Line int
}

// SnapshotFS returns a read-only filesystem containing the SQL sources,
// integrity files, and lint configuration captured for this analysis. Each call
// returns an independent snapshot view.
func (a Analysis) SnapshotFS() fs.FS {
	return a.snapshot.Clone()
}

func cloneFiles(files []File) []File {
	cloned := make([]File, len(files))
	for i := range files {
		cloned[i] = cloneFile(files[i])
	}
	return cloned
}

func cloneFile(file File) File {
	file.suppressedRules = slices.Clone(file.suppressedRules)
	file.Changes = slices.Clone(file.Changes)
	file.scopeExcluded = maps.Clone(file.scopeExcluded)
	file.stateDecided = slices.Clone(file.stateDecided)
	file.changed = slices.Clone(file.changed)
	file.contract = slices.Clone(file.contract)
	file.judged = slices.Clone(file.judged)
	file.routines = slices.Clone(file.routines)
	statements := file.Statements
	file.Statements = make([]Statement, len(statements))
	for i := range statements {
		file.Statements[i] = cloneStatement(statements[i])
	}
	return file
}

func cloneStatement(statement Statement) Statement {
	statement.Words = slices.Clone(statement.Words)
	if statement.Routine != nil {
		statement.Routine = &RoutineDefinition{BodyWords: slices.Clone(statement.Routine.BodyWords)}
	}
	statement.sourceWords = slices.Clone(statement.sourceWords)
	statement.effects = slices.Clone(statement.effects)
	statement.suppressedRules = slices.Clone(statement.suppressedRules)
	return statement
}

func cloneFindings(findings []Finding) []Finding {
	cloned := make([]Finding, len(findings))
	copy(cloned, findings)
	for i := range cloned {
		if cloned[i].Context == nil {
			continue
		}
		findingContext := *cloned[i].Context
		findingContext.Subjects = slices.Clone(findingContext.Subjects)
		cloned[i].Context = &findingContext
	}
	return cloned
}

// ValidateOptions checks a lint policy against the rules of runtime without
// reading migration files. Apply gates should call it before any early return
// or bypass that can skip analysis. A nil runtime is an error.
func ValidateOptions(runtime lintext.Runtime, opts Options) error {
	opts.Dialect = canonicalRuleDialect(runtime, opts.Dialect)
	_, _, err := validateOptions(runtime, opts)
	return err
}

func canonicalRuleDialect(runtime lintext.Runtime, dialect string) string {
	if dialect == "" {
		return ""
	}
	if resolver, ok := runtime.(schemaext.TargetResolver); ok {
		if target, err := resolver.ResolveTarget(dialect); err == nil {
			return target.Name()
		}
	}
	return cmp.Or(platform.NormalizeDialect(dialect), dialect)
}

func validateOptions(runtime lintext.Runtime, opts Options) (migrationfile.DirFormat, []Rule, error) {
	if err := validateCompatibilityProfile(opts.Compatibility); err != nil {
		return "", nil, err
	}
	if err := validateChangeCount(opts.ChangeCount); err != nil {
		return "", nil, err
	}
	rules, err := rulesForOptions(runtime, opts)
	if err != nil {
		return "", nil, err
	}
	if err := validateRules(rules); err != nil {
		return "", nil, err
	}
	if err := validateRuleConfigs(opts.RuleConfigs); err != nil {
		return "", nil, err
	}
	if opts.DatabaseChanges == nil && UsesDatabaseChanges(opts.RuleConfigs) {
		return "", nil, errors.New("schema object lint rules require --dev-url to inspect the database after each migration")
	}
	if err := validateRuleSelectors(opts.Disabled); err != nil {
		return "", nil, err
	}
	if err := validateConfiguredRuleSelectors(rules, opts); err != nil {
		return "", nil, err
	}
	if _, err := compileNamingConfig(opts.Naming); err != nil {
		return "", nil, err
	}
	if err := validateComplexityConfig(opts.Complexity); err != nil {
		return "", nil, err
	}
	dirFormat, parseErr := migrationfile.ParseDirFormat(string(opts.DirFormat))
	return dirFormat, rules, parseErr
}

// AnalyzeFS captures and analyzes every *.sql file under fsys recursively.
// Input file contents are read exactly once; template rendering, linting,
// replay, and reporting can all consume the returned immutable snapshot.
//
// A filesystem holding no *.sql file at all is refused under the native
// profile and yields an empty Analysis under [CompatibilityProfileAtlas],
// which is the community binary's exit-0 behavior on an empty directory
// (stokaro/ptah#1241). The divergence is deliberate, so a caller branching on
// "empty directory" needs to know which profile it runs under.
func AnalyzeFS(ctx context.Context, runtime Runtime, fsys fs.FS, opts Options) (Analysis, error) {
	if ctx == nil || runtime == nil {
		return Analysis{}, errors.New("lint analysis requires a context and an engine runtime")
	}
	opts.Dialect = canonicalRuleDialect(runtime, opts.Dialect)
	opts.Target.Dialect = canonicalRuleDialect(runtime, opts.Target.Dialect)
	dirFormat, rules, err := validateOptions(runtime, opts)
	if err != nil {
		return Analysis{}, err
	}
	snapshot, err := migrationsnapshot.Capture(fsys)
	if err != nil {
		return Analysis{}, err
	}
	sources, names, err := loadAnalyzableSources(snapshot, dirFormat, opts)
	if err != nil {
		return Analysis{}, err
	}
	names, err = filterAtlasTemplateSupportNames(sources, names, dirFormat)
	if err != nil {
		return Analysis{}, err
	}
	repeatables, err := nativeRepeatables(snapshot, dirFormat, opts.Compatibility)
	if err != nil {
		return Analysis{}, err
	}

	present := make(map[string]struct{}, len(names))
	for _, name := range names {
		present[name] = struct{}{}
	}

	versionDirs := versionDirections(names, dirFormat)

	// A run that named no server still analyzes against a resolved set, so a
	// rule reading Capabilities never has to tell an unresolved target apart
	// from a server that answers false to every key.
	target, err := effectiveTarget(opts)
	if err != nil {
		return Analysis{}, err
	}
	scope := newSchemaScope(opts.SchemaScope)
	baseline := lintkit.NewStates(lintext.Baseline{
		Columns:       opts.Baseline,
		Indexes:       opts.BaselineIndexes,
		Hypertables:   opts.BaselineHypertables,
		Objects:       opts.BaselineObjects,
		Constraints:   opts.BaselineConstraints,
		DefaultSchema: opts.BaselineDefaultSchema,
		SearchPath:    opts.BaselineSearchPath,
		Reads:         opts.BaselineRead,
	})
	dependents := newBaselineDependentIndex(opts.BaselineDependents)
	atStart := lintkit.NewStates(lintext.Baseline{
		Columns: opts.GeneratedAtStart, Constraints: opts.ConstraintsAtStart, DefaultSchema: opts.DefaultSchemaAtStart,
		SearchPath: opts.SearchPathAtStart,
	})
	known := knownNames(rules)
	// Validated above, so a second compile cannot fail here.
	naming, _ := compileNamingConfig(opts.Naming)
	opts.RuleConfigs = withNamingSeverity(opts.RuleConfigs, opts.Naming)
	orderKeys := orderKeysOf(snapshot, dirFormat)
	files := make([]File, 0, len(names))
	for _, name := range names {
		file, err := prepareFile(
			snapshot,
			sources,
			name,
			present,
			versionDirs,
			opts.PathPrefix,
			opts.Dialect,
			target,
			opts.AtlasTemplateData,
			dirFormat,
			opts.Selection,
			opts.Compatibility,
			baseline,
			dependents,
			known,
			opts.AtlasSelectors,
			naming,
			repeatables,
			orderKeys,
		)
		if err != nil {
			return Analysis{}, err
		}
		file.databaseChange = opts.DatabaseChanges[file.Path]
		file.history = opts.Selection.History[name]
		file.transactionOwner = opts.TransactionOwner
		file.complexity = opts.Complexity
		file.atStart = atStart[file.Version]
		file.extensions = opts.Extensions
		files = append(files, file)
	}
	markRunRefusals(files, snapshot, dirFormat, opts)
	split, err := splitFiles(ctx, runtime, opts.Dialect, files)
	if err != nil {
		return Analysis{}, err
	}
	withOwners(files, runtime.SQL())
	if err := attachStatements(ctx, files, split, opts, target, known, scope); err != nil {
		return Analysis{}, err
	}
	startSessions(files, opts)
	modelChanges(files, opts, scope)
	markAloneOutsideATransaction(files, opts)
	if err := measureRoutines(ctx, runtime, files, opts); err != nil {
		return Analysis{}, err
	}
	owners, err := checkOwnedRules(ctx, runtime, files, rules, opts, target)
	if err != nil {
		return Analysis{}, err
	}
	rules = owners.bind(rules, opts.Dialect)

	missing := deletedMigrations(opts)
	findings, err := findingsForFiles(ctx, files, opts, rules, scope)
	if err != nil {
		return Analysis{}, err
	}

	analyzed := analyzedFiles(files)
	requests, requestVersions := extensionRequests(analyzed, opts, rules)
	return Analysis{
		files:            append(files, missing...),
		findings:         cloneFindings(findings),
		snapshot:         snapshot,
		baselineVersions: baselineVersions(analyzed, opts, rules),
		extensions:       requests,
		extensionAt:      requestVersions,
		addBackAt:        addBackVersions(analyzed),
		addedBack:        addedBack(analyzed),
		unmetInputs:      unmetInputs(analyzed, opts, rules),
		unjudged:         unjudgedStatements(files, split),
		target:           target,
	}, nil
}

// LintFS lints every *.sql file under fsys and returns findings ordered by
// file, line, and rule name. Call [AnalyzeFS] when prepared files or the source
// snapshot are also needed; option validation and the empty-directory behavior
// are [AnalyzeFS]'s.
func LintFS(ctx context.Context, runtime Runtime, fsys fs.FS, opts Options) ([]Finding, error) {
	analysis, err := AnalyzeFS(ctx, runtime, fsys, opts)
	if err != nil {
		return nil, err
	}
	return analysis.Findings(), nil
}

// versionDirections are the directions present per version, so pairing
// matches the migrator, which pairs an up and a down by their shared version
// prefix regardless of description, not by an identical file-name stem.
func versionDirections(names []string, dirFormat migrationfile.DirFormat) map[int64]map[string]bool {
	versionDirs := make(map[int64]map[string]bool)
	for _, name := range names {
		if parsed, parseErr := parseKnownMigrationName(name, dirFormat); parseErr == nil {
			if versionDirs[parsed.Version] == nil {
				versionDirs[parsed.Version] = make(map[string]bool)
			}
			versionDirs[parsed.Version][parsed.Direction] = true
		}
	}
	return versionDirs
}

type sqlSources map[string]string

// nativeRepeatables names the files the native migrator runs as repeatable
// migrations, by [File.Name]; see [repeatableset.Paths]. The Atlas profile
// names none: the community binary reads R__<name>.sql as the one-time
// version "R", and so does ptah-compat.
func nativeRepeatables(
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	profile CompatibilityProfile,
) (map[string]struct{}, error) {
	if profile == CompatibilityProfileAtlas {
		return nil, nil
	}
	return repeatableset.Paths(fsys, dirFormat)
}

func loadSQLSources(fsys fs.FS) (sqlSources, []string, error) {
	var names []string
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.EqualFold(path.Ext(p), ".sql") {
			names = append(names, p)
		}
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("list migration files: %w", err)
	}
	if len(names) == 0 {
		return nil, nil, errNoSQLMigrationFiles
	}
	sort.Strings(names)
	sources := make(sqlSources, len(names))
	for _, name := range names {
		raw, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read %s: %w", name, err)
		}
		sources[name] = string(raw)
	}
	return sources, names, nil
}

func validateCompatibilityProfile(profile CompatibilityProfile) error {
	switch profile {
	case CompatibilityProfileNative, CompatibilityProfileAtlas:
		return nil
	default:
		return fmt.Errorf("unsupported lint compatibility profile %q", profile)
	}
}

func filterAtlasTemplateSupportNames(
	sources sqlSources,
	names []string,
	dirFormat migrationfile.DirFormat,
) ([]string, error) {
	if !hasAtlasTemplateMigration(sources, names, dirFormat) {
		return names, nil
	}

	filtered := make([]string, 0, len(names))
	for _, name := range names {
		if _, err := parseKnownMigrationName(name, dirFormat); err == nil {
			filtered = append(filtered, name)
			continue
		}
		if !isAtlasTemplateSupportFile(sources[name]) {
			filtered = append(filtered, name)
		}
	}
	return filtered, nil
}

func hasAtlasTemplateMigration(
	sources sqlSources,
	names []string,
	dirFormat migrationfile.DirFormat,
) bool {
	for _, name := range names {
		parsed, err := parseKnownMigrationName(name, dirFormat)
		if err != nil || parsed.Format != migrationfile.DirFormatAtlas {
			continue
		}
		if migrationfile.LooksAtlasTemplateSQL(sources[name]) {
			return true
		}
	}
	return false
}

func isAtlasTemplateSupportFile(sql string) bool {
	return migrationfile.LooksAtlasTemplateSQL(sql) && strings.Contains(sql, "define ")
}

// prepareFile loads one migration file into the forms rules consume, all but
// its statements: the statements of every file are split in one call, by
// [attachStatements].
func prepareFile(
	snapshot fsnapshot.Snapshot,
	sources sqlSources,
	name string,
	present map[string]struct{},
	versionDirs map[int64]map[string]bool,
	pathPrefix, dialect string,
	target Target,
	atlasTemplateData any,
	dirFormat migrationfile.DirFormat,
	selection VersionSelection,
	compatibility CompatibilityProfile,
	baseline map[int64]lintkit.State,
	dependents map[int64]baselineDependents,
	known lintnames.Set,
	atlasSelectors AtlasSelectors,
	naming *namingPolicy,
	repeatables map[string]struct{},
	orderKeys map[string]int64,
) (File, error) {
	raw := sources[name]
	base := path.Base(name)
	direction := ""
	var version int64
	revisionVersion := ""
	hasVersion := false
	atlasFormat := false
	// A repeatable migration of the Ptah format is not a version, so it is not
	// read with the version parsers, one of which takes R__<name>.sql for the
	// Atlas version "R".
	_, ptahRepeatable := repeatables[name]
	repeatable := ptahRepeatable
	if parsed, parseErr := parseKnownMigrationName(name, dirFormat); parseErr == nil && !ptahRepeatable {
		direction = parsed.Direction
		version = parsed.Version
		revisionVersion = parsed.RevisionVersion()
		hasVersion = true
		atlasFormat = parsed.Format == migrationfile.DirFormatAtlas
		repeatable = parsed.Repeatable
	}
	// The selection, the starting state and the dependents are keyed by the
	// key the migrator runs the file under; pairing reads the number the name
	// spells, which both halves of a migration share.
	key := runKey(orderKeys, name, version)
	file := File{
		Target:          target,
		Path:            path.Join(pathPrefix, name),
		Name:            name,
		Source:          raw,
		SQL:             migrationfile.SQLText(raw),
		Version:         key,
		RevisionVersion: revisionVersion,
		Repeatable:      repeatable,
		Selected:        selectionIncludes(selection, name, key, revisionVersion, hasVersion, repeatables),
		Direction:       direction,
		// The migrator executes whatever its parser classifies as up, so
		// lint must follow it; the suffix check keeps hazard scanning for
		// .up.sql files whose version prefix is malformed.
		IsUp:           direction == "up" || strings.HasSuffix(base, ".up.sql") || ptahRepeatable,
		IsDown:         direction == "down" || strings.HasSuffix(base, ".down.sql"),
		WellFormedName: strictNameRe.MatchString(base) || atlasFormat || ptahRepeatable,
		compatibility:  compatibility,
		dialect:        dialect,
		atlasSelectors: atlasSelectors,
		naming:         naming,
		baseline:       baseline[key],
		dependents:     dependents[key],
	}
	if compatibility == CompatibilityProfileAtlas {
		file.suppressedRules, file.Ignored = parseAtlasFileNoLint(raw, atlasSelectors)
	}
	switch {
	case atlasFormat:
		file.HasPair = true
	case hasVersion:
		// Pair by version, matching the migrator: the counterpart is any
		// file of the same version in the opposite direction.
		counterpart := "down"
		if direction == "down" {
			counterpart = "up"
		}
		file.HasPair = versionDirs[version][counterpart]
	case file.IsUp:
		_, file.HasPair = present[strings.TrimSuffix(name, ".up.sql")+".down.sql"]
	case strings.HasSuffix(name, ".down.sql"):
		_, file.HasPair = present[strings.TrimSuffix(name, ".down.sql")+".up.sql"]
	}

	// Both halves of a migration are executed against the database, so both are
	// parsed into statements. Which rules read them is decided per rule; see
	// [Rule.AppliesToDown]. Schema changes stay up-only: a change set is the
	// forward delta this version applies, and the rollback is not a second one.
	if file.IsUp || file.IsDown {
		sql := file.SQL
		if atlasFormat && migrationfile.LooksAtlasTemplateSQL(sql) {
			rendered, _, err := migrationfile.RenderAtlasTemplateSQL(snapshot, name, atlasTemplateData)
			if err != nil {
				return File{}, err
			}
			sql = rendered
		}
		up, err := migrationfile.ParseUpForAnalysis(name, sql)
		if err != nil {
			return File{}, err
		}
		file.SQL = up.SQL
		file.NoTransaction = up.TxMode == migrationfile.FileTxModeNone
		file.txModeNamed = up.TxMode != migrationfile.FileTxModeUnspecified
		file.split = true
		file.lineOffset = up.SourceLineOffset
	}
	return file, nil
}

// markAloneOutsideATransaction marks, in a run whose files run in
// transactions they open themselves, each up or down file that names no
// transaction mode and holds one statement ([filetx.RunsAlone]) as one that
// runs without a transaction. Its runner sends the statement on its own, and
// the migrator applies, rolls back and replays it the same way on PostgreSQL,
// the engine whose rules read the mark.
func markAloneOutsideATransaction(files []File, opts Options) {
	if opts.TransactionOwner != lintext.TransactionOwnerFile {
		return
	}
	for i := range files {
		file := &files[i]
		if (!file.IsUp && !file.IsDown) || file.NoTransaction || file.txModeNamed {
			continue
		}
		statements := make([]string, 0, len(file.Statements))
		for j := range file.Statements {
			statements = append(statements, file.Statements[j].SQL)
		}
		file.NoTransaction = filetx.RunsAlone(statements)
	}
}

// splitOutcome is a run's split: each file's statements, the facts the split
// judged for every statement, and the statements an owner declined to judge.
type splitOutcome struct {
	files    [][]lintext.Statement
	judged   []lintext.Fact
	declined []lintext.Declined
}

// hybridFacts are the facts a run that names no target asks the owners about
// over the dialect-blind split: the drops that lose state only an owner's
// objects hold, and the statements an owner judges to lose nothing, which keep
// destructive/drop-object from reporting them.
var hybridFacts = []lintext.Fact{lintext.FactStatefulDrop, lintext.FactSafetyEffect}

// splitFiles splits the SQL of every file that holds statements in one
// call: by the run's target's owner where the run names a target, and by the
// dialect-blind scanner where it names none, whose statements every owner
// then annotates in one call.
func splitFiles(ctx context.Context, runtime lintext.Runtime, dialect string, files []File) (splitOutcome, error) {
	var sources []lintext.Source
	for _, file := range files {
		if file.split {
			sources = append(sources, lintext.Source{Name: file.Name, SQL: file.SQL, Version: file.Version, Up: file.IsUp,
				Down: file.IsDown, Repeatable: file.Repeatable})
		}
	}
	if dialect == "" {
		split := make([][]lintext.Statement, 0, len(sources))
		for _, source := range sources {
			split = append(split, lintscan.Split(source.SQL, lintscan.ForDialect("")))
		}
		annotated, err := runtime.AnnotateStatements(ctx, lintext.AnnotateRequest{Facts: hybridFacts, Sources: sources, Files: split})
		if err != nil {
			return splitOutcome{}, fmt.Errorf("annotate the statements: %w", err)
		}
		for i := range split {
			for j := range split[i] {
				split[i][j].Effects = annotated.Files[i][j].Effects
			}
		}
		return splitOutcome{files: split, declined: annotated.Declined}, nil
	}
	result, err := runtime.SplitStatements(ctx, lintext.SplitRequest{Target: dialect, Sources: sources})
	// The rules of dialect resolved before the split, so the target is
	// registered, and an unsupported dialect here is a target that splits no
	// SQL: an engine whose changes are not statements.
	if errors.Is(err, ptaherr.ErrUnsupportedDialect) {
		return splitOutcome{}, fmt.Errorf("lint reads SQL statements, and the %s engine splits none: %w", dialect, err)
	}
	if err != nil {
		return splitOutcome{}, fmt.Errorf("split the statements for %s: %w", dialect, err)
	}
	return splitOutcome{files: result.Files, judged: result.Judged}, nil
}

// unjudgedStatements are the declined statements of the selected files, in
// file and line order.
func unjudgedStatements(files []File, split splitOutcome) []UnjudgedStatement {
	var splitFiles []*File
	for i := range files {
		if files[i].split {
			splitFiles = append(splitFiles, &files[i])
		}
	}
	var unjudged []UnjudgedStatement
	for _, declined := range split.declined {
		file := splitFiles[declined.File]
		if !file.Selected {
			continue
		}
		unjudged = append(unjudged, UnjudgedStatement{Target: declined.Target, File: file.Path, Line: file.Statements[declined.Statement].Line})
	}
	slices.SortStableFunc(unjudged, func(a, b UnjudgedStatement) int {
		return cmp.Or(cmp.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line), cmp.Compare(a.Target, b.Target))
	})
	return unjudged
}

// attachStatements gives each file that holds statements its share of a
// split and reads the suppression directives above each statement. It refuses a
// directive naming a rule name or category migration lint does not know, at the
// statement it sits above.
func attachStatements(
	ctx context.Context,
	files []File,
	split splitOutcome,
	opts Options,
	target Target,
	known lintnames.Set,
	scope schemaScope,
) error {
	directive := func(comment string) ([]noLintTarget, error) {
		return parseNoLintDirective(comment, opts.Compatibility, known, opts.AtlasSelectors)
	}
	mode := lintscan.ForDialect(target.Dialect)
	next := 0
	for i := range files {
		file := &files[i]
		if !file.split {
			continue
		}
		file.judged = split.judged
		branches := highestBranch(split.files[next])
		observed := newObservations(mode, file, opts.Observed)
		for index, statement := range split.files[next] {
			statement.Line += file.lineOffset
			file.contract = append(file.contract, statement)
			attached, err := hostStatement(statement, index, target, directive)
			if err != nil {
				return fmt.Errorf("%s: %w", file.Path, err)
			}
			attached.unparsed = unparsedReason(file, attached.SQL, opts.Dialect, opts.Unparsed)
			if observed != nil {
				attached.carrier, err = observed.carrier(statement, attached, directive)
			} else {
				branches, err = readInside(mode, statement, &attached, branches, directive)
			}
			if err != nil {
				return fmt.Errorf("%s: %w", file.Path, err)
			}
			file.Statements = append(file.Statements, attached)
		}
		next++
		file.awaitsObservation = file.Selected && observed.hidden()
		file.reviewed = scope
		file.expanded = expandedFile(file)
	}
	return readPendingRebuilds(ctx, files, opts)
}

// modelChanges models the schema changes of each up file that holds statements.
func modelChanges(files []File, opts Options, scope schemaScope) {
	opening := openingFile(files)
	for i := range files {
		file := &files[i]
		if !file.split || !file.IsUp {
			continue
		}
		analyzed := file.analyzed()
		changes := fileSchemaChanges(analyzed, opts.Dialect, scope, opts.Compatibility, opts.ChangeCount, i == opening)
		analyzed.Changes, analyzed.scopeExcluded = changes.counted, changes.excluded
		analyzed.stateDecided, analyzed.changed = changes.decided, changes.all
		if file.expanded != nil {
			file.expanded.changesOfHosts(file, changes)
		}
	}
}

// hostStatement is statement, at index in its file, in the form a rule reads.
// directive reads one comment above it.
func hostStatement(
	statement lintext.Statement,
	index int,
	target Target,
	directive func(comment string) ([]noLintTarget, error),
) (Statement, error) {
	var suppressed []noLintTarget
	for _, comment := range statement.Comments {
		rules, err := directive(comment)
		if err != nil {
			return Statement{}, fmt.Errorf("the comment above line %d: %w", statement.Line, err)
		}
		suppressed = append(suppressed, rules...)
	}
	var routine *RoutineDefinition
	if statement.Routine != nil {
		routine = &RoutineDefinition{BodyWords: slices.Clone(statement.Routine.BodyWords)}
	}
	text := statement.SQL
	if statement.Runs != "" {
		text = statement.Runs
	}
	return Statement{
		Target:          target,
		Index:           index,
		Span:            SourceSpan{Start: statement.Start, End: statement.End},
		SQL:             text,
		Canonical:       statement.Canonical,
		Words:           statement.Words,
		Routine:         routine,
		Line:            statement.Line,
		sourceWords:     statement.SourceWords,
		effects:         statement.Effects,
		branches:        statement.Branches,
		suppressedRules: suppressed,
	}, nil
}

// unparsedReason returns why the parser could not read a statement in scope, and
// the empty string for a statement it read, for one out of scope, and for a dialect
// whose statements it does not hold a grammar for. The reason is the parser's own
// words without its position, which counts from the statement rather than the file.
func unparsedReason(file *File, sql, dialect string, scope UnparsedScope) string {
	if !scope.covers(file) || !sqlsyntax.Reads(dialect) {
		return ""
	}
	_, err := parseStatement(file, sql, dialect)
	if err == nil {
		return ""
	}
	if at, ok := errors.AsType[*ptaherr.ParseError](err); ok {
		return at.Err.Error()
	}
	return err.Error()
}

func selectionIncludes(
	selection VersionSelection,
	name string,
	version int64,
	revisionVersion string,
	hasVersion bool,
	repeatables map[string]struct{},
) bool {
	if !selection.Restricted {
		return true
	}
	if _, ok := repeatables[name]; ok {
		return slices.Contains(selection.Repeatables, name)
	}
	if len(selection.VersionKeys) > 0 {
		return revisionVersion != "" && slices.Contains(selection.VersionKeys, revisionVersion)
	}
	return hasVersion && slices.Contains(selection.Versions, version)
}

// RoutineDefinition is what a rule may read about the routine a statement
// defines.
//
// It carries the body rather than the whole parse, because the header is
// already in [Statement.Words] and the body is the part Words cannot see.
type RoutineDefinition struct {
	// BodyWords is the routine body tokenized the way Words is: comments
	// dropped, keywords and identifiers uppercased, string literals kept
	// verbatim.
	//
	// Verbatim literals are what lets a rule match a call by name without
	// firing on `EXECUTE 'SELECT now()'` or on a commented-out one.
	BodyWords []string
}

// Runtime selects what a lint run takes from its targets' owners: the
// splitting of statements and the owners' rules, and the owners whose syntax
// the statements carry. *ptah.run/engine.Runtime implements it.
type Runtime interface {
	lintext.Runtime
	sqlext.Runtime
}

// withOwners reads every file's statements with owners, the owners whose
// syntax they carry, so a statement such as ClickHouse's ALTER TABLE ... ADD
// INDEX ... TYPE counts as the change it makes.
func withOwners(files []File, owners sqlext.Set) {
	for i := range files {
		files[i].owners = owners
	}
}

// markRunRefusals marks the files a run refuses the directory for, with what
// to do about each, so lint and a run agree on which files stop the run.
//
// A file the migrator's reading leaves out at the top of the directory is
// refused by that reading, and the reading is the migrator's own; so is each
// file of a Ptah-format directory that shares its version and direction with
// another. The loader also validates the +ptah directives in either
// direction. An Atlas file whose version the numeric revision table cannot keep, such as
// R__x.sql, is refused by the predicate the migrator's guard asks, unless the
// run records versions in the Atlas revision table.
//
// The Atlas profile marks none: the community binary runs every SQL file at
// the top level and records every version as text, and ptah-compat reads the
// directory in the Atlas format, which names its own refusals.
func markRunRefusals(files []File, fsys fs.FS, format migrationfile.DirFormat, opts Options) {
	if opts.Compatibility == CompatibilityProfileAtlas {
		return
	}
	for i := range files {
		if _, err := migrationfile.ParseTimeoutsForDialect(files[i].SQL, opts.Dialect); err != nil {
			files[i].RunRefusal = err.Error()
		}
	}
	discovered, err := migrationfile.Discover(fsys, format)
	if unread, ok := errors.AsType[*migrationfile.UnreadFilesError](err); ok {
		for i := range files {
			if slices.Contains(unread.Files, files[i].Name) {
				files[i].RunRefusal = "the directory's format does not read this file name, so a run refuses the directory " +
					"rather than leave the file unapplied; " + unread.Remedy
			}
		}
		return
	}
	if duplicate, ok := errors.AsType[*migrationfile.DuplicateFileError](err); ok {
		for i := range files {
			if slices.Contains(duplicate.Files, files[i].Name) {
				files[i].RunRefusal = duplicate.Error() + ", so a run refuses the directory rather than apply one of " +
					"these files and leave the rest unapplied; give each file its own version"
			}
		}
		return
	}
	if err != nil || opts.AtlasRevisionTable {
		return
	}
	positioned := migrationfile.AtlasKeyedByPosition(discovered)
	for _, file := range discovered {
		if file.Format != migrationfile.DirFormatAtlas ||
			!revisiontable.NumericTableRefuses(file.RevisionVersion(), file.Repeatable, positioned) {
			continue
		}
		for i := range files {
			if files[i].Name == file.Path {
				files[i].RunRefusal = numericTableRefusal(file)
			}
		}
	}
}

// numericTableRefusal is what a run refusing file over the numeric revision
// table says to do, worded as the migrator's refusal is.
func numericTableRefusal(file migrationfile.File) string {
	refusal := fmt.Sprintf("Ptah's revision table records numbers and cannot keep this file's version, %q, so a run refuses "+
		"the directory; use the Atlas revision table (--revision-format atlas)", file.RevisionVersion())
	if file.Repeatable {
		refusal += ", or Ptah's file names, under which R__<name>.sql is a repeatable migration; " +
			"a directory of repeatable migrations alone is read in Ptah's format with --dir-format ptah"
	}
	return refusal
}

// runKey is the key orderKeys gives name, or version, the number its name
// spells, where discovery gave it none.
func runKey(orderKeys map[string]int64, name string, version int64) int64 {
	if key, ok := orderKeys[name]; ok {
		return key
	}
	return version
}

// orderKeysOf returns, by path, the key the migrator runs each file of the
// directory under, [migrationfile.File.OrderKey], read with the discovery the
// migrator reads the directory with. The apply gate selects pending files by
// that key, and a starting schema the replay reads is keyed by it. It differs
// from the number a name spells for R__x.sql in the Atlas format, which runs
// above every numbered file, and for every Atlas file of a directory keyed by
// position, such as one holding v1_x.sql. Keyed by the number it spells,
// R__x.sql would be version 0, which no pending set holds, so up would run its
// statements unjudged; and v1_x.sql would ask for no starting schema and
// report no missing one. A directory discovery refuses has no keys and keeps
// the versions the names spell; the migrator refuses it before anything runs.
func orderKeysOf(fsys fs.FS, format migrationfile.DirFormat) map[string]int64 {
	discovered, err := migrationfile.Discover(fsys, format)
	if err != nil {
		return nil
	}
	keys := make(map[string]int64, len(discovered))
	for _, file := range discovered {
		keys[file.Path] = file.OrderKey
	}
	return keys
}

func findingsForFiles(ctx context.Context, files []File, opts Options, rules []Rule, scope schemaScope) ([]Finding, error) {
	var findings []Finding
	for i := range files {
		if !files[i].Selected {
			continue
		}
		file := cloneFile(files[i])
		reported := fileFindings(ctx, &file, opts, rules, scope)
		if !opts.ApplyGate {
			refineWithPreconditions(&file, reported, opts)
		}
		findings = append(findings, reported...)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	// Deleted versions have no SQL to parse, replay or measure.
	for _, file := range deletedMigrations(opts) {
		findings = append(findings, runRules(ctx, &file, opts, historyRules())...)
	}
	sort.SliceStable(findings, func(i, j int) bool {
		if findings[i].File != findings[j].File {
			return findings[i].File < findings[j].File
		}
		if findings[i].Line != findings[j].Line {
			return findings[i].Line < findings[j].Line
		}
		return findings[i].Rule < findings[j].Rule
	})

	return findings, nil
}
