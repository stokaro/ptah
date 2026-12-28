package importer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/internal/liquibaserun"
)

// Liquibase formatted-SQL changelog markers. A formatted-SQL changelog begins
// with a `--liquibase formatted sql` header line and splits its migrations into
// changesets marked by `--changeset <author>:<id>`; [liquibaserun] reads the
// changesets and their rollbacks.
var (
	liquibaseHeaderRE = regexp.MustCompile(`(?i)^--\s*liquibase\s+formatted\s+sql\b`)
	// liquibaseNameSepRE collapses runs of non-alphanumerics (e.g. the ':' and
	// '-' common in changeset ids) to a single '_' when building a Ptah name.
	liquibaseNameSepRE = regexp.MustCompile(`[^a-zA-Z0-9]+`)
	// liquibaseChangelogRootRE recognizes an XML/YAML/JSON changelog by its
	// `databaseChangeLog` root in a structural position, avoiding a false match on
	// a stray textual mention.
	liquibaseChangelogRootRE = regexp.MustCompile(`(?m)<databaseChangeLog|"databaseChangeLog"|^\s*databaseChangeLog\s*:`)
)

// liquibaseChangelogExts are the extensions of the XML, YAML and JSON
// changelogs, which liquibase_changelog.go reads.
var liquibaseChangelogExts = map[string]bool{".xml": true, ".yaml": true, ".yml": true, ".json": true}

// liquibaseParser imports Liquibase changelogs: formatted SQL -- a `.sql` file
// that opens with `--liquibase formatted sql` and groups statements into
// changesets -- and the XML, YAML and JSON changelogs. Changesets have no
// numeric version -- they are identified by `author:id` and applied in file
// order -- so they are assigned sequential Ptah versions in that order, with
// the `author:id` carried into the name.
//
// dialect is the target a typed change is rendered for, and caps the preset it
// is rendered against. Both are empty until [WithRendering] sets
// them; without a dialect a typed change is refused. dbms is the Liquibase
// short name of the database the history ran on, empty until
// [WithLiquibaseDBMS] sets it; without it a `dbms` attribute is refused.
type liquibaseParser struct {
	dialect   string
	caps      capability.Capabilities
	rendering renderer.Service
	dbms      string
}

// withRendering retains the explicit service for typed changes.
func (p liquibaseParser) withRendering(dialect string, caps capability.Capabilities, service renderer.Service) Parser {
	p.dialect = dialect
	p.caps = caps
	p.rendering = service
	return p
}

// withDBMS returns the parser set to keep what Liquibase runs on the database
// whose short name is shortName.
func (p liquibaseParser) withDBMS(shortName string) Parser {
	p.dbms = shortName
	return p
}

func (liquibaseParser) Name() string { return "liquibase" }

func (liquibaseParser) NamePattern() string {
	return "a formatted-SQL changelog beginning with --liquibase formatted sql, or an XML/YAML/JSON changelog"
}

func (liquibaseParser) Detect(fsys fs.FS) bool {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if liquibaseFormattedSQLFile(fsys, entry.Name()) || liquibaseChangelogFile(fsys, entry.Name()) {
			return true
		}
	}
	return false
}

func (p liquibaseParser) Parse(ctx context.Context, fsys fs.FS) (*ParseResult, error) {
	return parseWithContext(ctx, func() (*ParseResult, error) { return p.parse(ctx, fsys) })
}

func classifyLiquibaseFiles(fsys fs.FS, entries []fs.DirEntry) (sqlFiles, changelogFiles []string) {
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		switch {
		case liquibaseFormattedSQLFile(fsys, entry.Name()):
			sqlFiles = append(sqlFiles, entry.Name())
		case liquibaseChangelogFile(fsys, entry.Name()):
			changelogFiles = append(changelogFiles, entry.Name())
		}
	}
	return sqlFiles, changelogFiles
}

func (p liquibaseParser) parse(ctx context.Context, fsys fs.FS) (*ParseResult, error) {
	result := &ParseResult{}
	entries, err := topLevelOnly(fsys, p.Name(), result)
	if err != nil {
		return nil, err
	}

	for i, entry := range result.Declined {
		if liquibaseChangelogFile(fsys, entry.Path) {
			result.Declined[i].CarriesSQL = true
		}
	}
	sqlFiles, changelogFiles := classifyLiquibaseFiles(fsys, entries)

	// A changelog (XML/YAML/JSON) defines the real apply order and may include
	// the SQL files, so mixing the two sources would reorder or duplicate
	// history. They are read INSTEAD of the formatted-SQL files when present,
	// and a directory holding both is refused rather than half-read
	// (stokaro/ptah#1629).
	if len(changelogFiles) > 0 {
		if len(sqlFiles) > 0 {
			return nil, fmt.Errorf(
				"liquibase source holds both changelog files (%s) and formatted-SQL changelogs (%s); "+
					"a changelog defines the apply order and may include the SQL files, so importing both "+
					"would reorder or duplicate history -- import them separately",
				strings.Join(changelogFiles, ", "), strings.Join(sqlFiles, ", "))
		}
		read, err := parseLiquibaseChangelogFiles(ctx, fsys, changelogFiles, p)
		if err != nil {
			return nil, err
		}
		migrations := read.migrations
		result.Skipped = read.skipped
		for _, name := range changelogFiles {
			result.consume(name)
		}
		// A file a sqlFile change read became part of a migration, so it is
		// accounted for as consumed rather than reported as left behind.
		for _, name := range read.consumed {
			result.consume(name)
		}
		if len(migrations) == 0 {
			return nil, liquibaseNothingToImport(
				fmt.Sprintf("liquibase changelog(s) %s contain no changesets", strings.Join(changelogFiles, ", ")),
				read.skipped)
		}
		for i := range migrations {
			migrations[i].Version = int64(i + 1)
		}
		result.Migrations = migrations
		return result, nil
	}

	// No numeric version orders formatted-SQL changesets: Liquibase applies them
	// in changelog order. Absent a master changelog, order the files by name and
	// the changesets within each by appearance, then assign sequential Ptah
	// versions across the whole set.
	slices.Sort(sqlFiles)

	var migrations []SourceMigration
	for _, name := range sqlFiles {
		content, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read %q: %w", name, err)
		}
		changesets, skipped, err := parseLiquibaseFormattedSQL(name, string(content), p.dbms)
		if err != nil {
			return nil, err
		}
		migrations = append(migrations, changesets...)
		result.Skipped = append(result.Skipped, skipped...)
		result.consume(name)
	}

	if len(migrations) == 0 {
		if len(sqlFiles) > 0 {
			return nil, liquibaseNothingToImport(
				fmt.Sprintf("liquibase formatted-SQL changelog(s) %s contain no --changeset markers", strings.Join(sqlFiles, ", ")),
				result.Skipped)
		}
		return nil, fmt.Errorf("no liquibase formatted-SQL changelogs (files beginning with %q) found", "--liquibase formatted sql")
	}

	// Assign sequential versions in the established order.
	for i := range migrations {
		migrations[i].Version = int64(i + 1)
	}
	result.Migrations = migrations
	return result, nil
}

// parseLiquibaseFormattedSQL splits one formatted-SQL changelog into changesets.
// It reads the changelog as [liquibaserun.ReadFormattedSQL] splits it, so an
// `--ignoreLines` directive and the lines it skips are not read at all. Lines
// before the first `--changeset` (the header and any preamble) are ignored;
// within a changeset, the rollback -- its `--rollback` lines and
// `/* liquibase rollback` blocks, as Liquibase joins them -- is the down SQL and
// every other line is up SQL. A property reference in either is refused
// ([liquibaserun.PropertyReferencesErr]). Version is left zero here — the caller
// assigns sequential versions across all files.
//
// The attributes of a `--changeset` line and its `--preconditions` lines go to
// [liquibaserun.Attribute], the same recognizer the XML, YAML and JSON readers
// use, so an attribute is read, converted or refused here as it is there. A
// changeset Liquibase never runs is returned among the skipped rather than the
// migrations. dbms is the database the history ran on, as [WithLiquibaseDBMS]
// names it, or empty.
func parseLiquibaseFormattedSQL(fileName, content, dbms string) ([]SourceMigration, []SkippedChangeset, error) {
	changelog, err := liquibaserun.ReadFormattedSQL(fileName, content)
	if err != nil {
		return nil, nil, err
	}
	// Only the `--liquibase formatted sql` header, comments, and blank lines
	// may precede the first changeset; real SQL there would be lost, so reject
	// it rather than drop it.
	for _, line := range changelog.Preamble {
		if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "--") {
			return nil, nil, fmt.Errorf("liquibase changelog %q has SQL before the first --changeset: %q", fileName, trimmed)
		}
	}

	var changesets []SourceMigration
	var skipped []SkippedChangeset
	seen := make(liquibaseIDs)
	for _, read := range changelog.Changesets {
		author, id, _ := liquibaserun.Identity(read.Args)
		if err := seen.record(author, id, fileName, read.Args); err != nil {
			return nil, nil, err
		}
		current := &liquibaseFormattedChangeSet{
			liquibaseChangeSet: liquibaseChangeSet{author: author, id: id},
			rollback:           read.Rollback,
		}
		for _, attribute := range liquibaserun.Attributes(read.Args) {
			current.run.Note(attribute[0], attribute[1])
		}
		for _, line := range read.Body {
			current.addLine(line)
		}
		migration, left, err := current.finish(fileName, dbms)
		switch {
		case err != nil:
			return nil, nil, err
		case left != nil:
			skipped = append(skipped, *left)
		default:
			changesets = append(changesets, migration)
		}
	}
	return changesets, skipped, nil
}

// liquibaseFormattedChangeSet collects one formatted-SQL changeset while its
// lines are read.
type liquibaseFormattedChangeSet struct {
	liquibaseChangeSet
	up       strings.Builder
	rollback liquibaserun.Rollback
}

// addLine files one line of the changeset body: a `--preconditions` line into
// the run conditions, and any other line into the up.
func (cs *liquibaseFormattedChangeSet) addLine(line string) {
	if liquibaserun.IsPreconditions(line) {
		// A comment to the database, and a condition to Liquibase: kept in the
		// up, it would run unconditionally what ran conditionally.
		cs.run.NoteKnown("preconditions", "")
		return
	}
	cs.up.WriteString(line)
	cs.up.WriteByte('\n')
}

// finish is the changeset as a migration, the report of it left out -- because
// Liquibase never runs it, or does not run it on the database dbms names -- or
// the refusal that stops it.
func (cs *liquibaseFormattedChangeSet) finish(fileName, dbms string) (SourceMigration, *SkippedChangeset, error) {
	id := cs.author + ":" + cs.id
	if cs.run.Skipped() {
		return SourceMigration{}, new(liquibaseIgnored(fileName, id)), nil
	}
	if dbms != "" {
		definition := cs.run.DBMS()
		runs, err := cs.run.ResolveDBMS(dbms)
		if err != nil {
			return SourceMigration{}, nil, fmt.Errorf("liquibase changeset %s in %q: %w", id, fileName, err)
		}
		if !runs {
			return SourceMigration{}, new(liquibaseOtherDatabase(fileName, id, "", definition, dbms)), nil
		}
	}
	migration, err := cs.migration(fileName)
	return migration, nil, err
}

// migration is the changeset as a migration, or the refusal that stops it.
//
// The down is the rollback's SQL ([liquibaserun.Rollback.SQL]), which is empty
// for a rollback of "empty" or "not required": Liquibase runs nothing to roll
// such a changeset back, and the down migration the emitter writes for it runs
// nothing either. A changeset with no rollback at all is empty too, and Liquibase
// refuses to roll that one back, so only the first carries the statement.
func (cs *liquibaseFormattedChangeSet) migration(fileName string) (SourceMigration, error) {
	if err := cs.run.Err(cs.author+":"+cs.id, fileName); err != nil {
		return SourceMigration{}, err
	}
	upSQL := strings.TrimSpace(cs.up.String())
	if upSQL == "" {
		return SourceMigration{}, fmt.Errorf("liquibase changeset %s:%s in %q has no SQL", cs.author, cs.id, fileName)
	}
	downSQL, err := cs.rollback.SQL()
	if err != nil {
		return SourceMigration{}, fmt.Errorf("liquibase changeset %s:%s in %q %w", cs.author, cs.id, fileName, err)
	}
	if err := liquibaserun.PropertyReferencesErr(upSQL, downSQL); err != nil {
		return SourceMigration{}, fmt.Errorf("liquibase changeset %s:%s in %q %w", cs.author, cs.id, fileName, err)
	}
	// Liquibase runs a rollback in the changeset's own transaction mode.
	noTransaction := cs.run.NoTransaction()
	return SourceMigration{
		Name:              liquibaseChangesetName(cs.author, cs.id),
		UpSQL:             upSQL,
		DownSQL:           downSQL,
		UpNoTransaction:   noTransaction,
		DownNoTransaction: noTransaction,
		EmptyRollback:     cs.rollback.Kind() == liquibaserun.EmptyRollback,
		Path:              fileName,
		Changeset:         cs.author + ":" + cs.id,
	}, nil
}

// liquibaseNothingToImport is the refusal for a source that yielded no
// migration. When changesets were left out because Liquibase does not run them,
// the refusal says which and why, since "no changesets" would contradict the
// changelog.
func liquibaseNothingToImport(message string, skipped []SkippedChangeset) error {
	if len(skipped) == 0 {
		return errors.New(message)
	}
	return fmt.Errorf("liquibase source holds no changeset Liquibase runs here: every one was left out (%s)",
		liquibaseSkippedNames(skipped))
}

// liquibaseSkippedNames lists skipped changesets as file, author:id and reason.
func liquibaseSkippedNames(skipped []SkippedChangeset) string {
	names := make([]string, 0, len(skipped))
	for _, entry := range skipped {
		names = append(names, entry.Path+" "+entry.Changeset+": "+entry.Reason)
	}
	return strings.Join(names, "; ")
}

// A changeset identity belongs to its file. Check it before filtering by
// target so the same changelog has one identity rule in every serialization.
type liquibaseIDs map[[2]string]bool

func (seen liquibaseIDs) record(author, id, file, args string) error {
	if strings.TrimSpace(author) == "" || strings.TrimSpace(id) == "" {
		if marker := strings.TrimSpace(args); marker != "" {
			return fmt.Errorf("liquibase changeset marker %q in %q is missing author:id", marker, file)
		}
		return fmt.Errorf("liquibase changeset marker in %q is missing author:id", file)
	}
	key := [2]string{author, id}
	if seen[key] {
		return fmt.Errorf("duplicate liquibase changeset %s:%s in %q", author, id, file)
	}
	seen[key] = true
	return nil
}

// liquibaseChangesetName builds a Ptah description from a changeset's author and
// id, so the imported file name stays traceable to the source changeset.
func liquibaseChangesetName(author, id string) string {
	clean := func(s string) string {
		return strings.Trim(liquibaseNameSepRE.ReplaceAllString(s, "_"), "_")
	}
	return clean(author) + "_" + clean(id)
}

// liquibaseFormattedSQLFile reports whether name is a `.sql` file whose first
// non-blank line is the `--liquibase formatted sql` header.
func liquibaseFormattedSQLFile(fsys fs.FS, name string) bool {
	if !strings.EqualFold(path.Ext(name), ".sql") {
		return false
	}
	content, err := fs.ReadFile(fsys, name)
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(content), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		return liquibaseHeaderRE.MatchString(strings.TrimSpace(line))
	}
	return false
}

// liquibaseChangelogFile reports whether name is an XML/YAML/JSON Liquibase
// changelog (a `databaseChangeLog` root), the serializations read by
// liquibase_changelog.go.
func liquibaseChangelogFile(fsys fs.FS, name string) bool {
	if !liquibaseChangelogExts[strings.ToLower(path.Ext(name))] {
		return false
	}
	content, err := fs.ReadFile(fsys, name)
	if err != nil {
		return false
	}
	return liquibaseChangelogRootRE.Match(content)
}
