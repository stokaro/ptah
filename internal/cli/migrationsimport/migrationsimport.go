// Package migrationsimport implements the migrations import command: it converts
// a migration directory produced by another versioned-migration tool
// (golang-migrate, Goose, Flyway, Liquibase, and dbmate) into Ptah's native
// NNNNNNNNNN_description.up.sql / .down.sql layout, preserving version order and
// history (#667).
package migrationsimport

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/servertarget"
	"ptah.run/migration/importer"
)

type options struct {
	from          string
	sourceDir     string
	migrationsDir string
	dryRun        bool
	allowPartial  bool
	dialect       string
	serverVersion string
	liquibaseDBMS string
	repeatables   string

	flywayNoPlaceholders bool
}

// NewMigrationsImportCommand returns the migrations import command.
func NewMigrationsImportCommand() *cobra.Command {
	opts := &options{}

	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import a migration directory from another tool into Ptah format",
		Long: `migrations import converts an existing migration directory produced by another
versioned-migration tool into Ptah's native NNNNNNNNNN_description.up.sql /
.down.sql layout, preserving version order and rewriting ptah.sum, so a team can
adopt Ptah without hand-rewriting its migration history.

Supported source tools: golang-migrate, Goose, Flyway, Liquibase, and dbmate.
The source tool is auto-detected from the directory layout, or set it
explicitly with --from. For Liquibase, all four serializations are read:
formatted SQL, and the XML, YAML and JSON changelogs. The sql and sqlFile
changes carry SQL and import as they are. The typed changes createTable,
dropTable, addColumn, dropColumn, createIndex, dropIndex, addPrimaryKey,
addForeignKeyConstraint, renameTable and renameColumn have no SQL until a
database is chosen, so they import only with --dialect, and the migrations
they become are written for that dialect alone. A changeset without an
explicit rollback gets the rollback Liquibase would derive, where every change
in it can be undone. A changeset with runInTransaction="false" becomes a
no-transaction migration, and one with ignore="true", which Liquibase never
runs, is left out and named on stderr. Any other construct -- include,
preConditions, context, labels, dbms on a changeset or a change, runAlways or
runOnChange set to true, a changeset attribute such as failOnError="false" or
runOrder that a migration cannot carry, one Ptah does not read, a property
reference such as ${schema}, whose value Liquibase takes from the environment
it runs in, and the remaining change types -- is refused by name rather than
dropped, so an import either carries the whole changelog or does not happen.
In formatted SQL, an --ignoreLines directive and the lines it skips are left
out, as Liquibase leaves them out. A changeset's --rollback lines and
/* liquibase rollback blocks become its down migration, joined as Liquibase
joins them, and a rollback of empty or not required becomes one that runs
nothing. A rollback whose lines Liquibase runs together into other SQL, or one
that names another changeset, is refused. --dialect
does not make dbms convert: the name Liquibase gives some databases depends on
how it connected, so a changeset's dbms cannot be matched to a dialect.
--liquibase-dbms names it instead: Liquibase's own name for the database the
history ran on, such as postgresql or mysql. With it, a changeset or a sql,
sqlFile, insert or createProcedure change whose dbms does not select that
database is left out and named on stderr, as Liquibase leaves it out there, and
one whose dbms does select it imports.

A source migration with no rollback file gets a placeholder down migration. A
Flyway repeatable (R__) migration is imported as a one-time migration ordered
after the versioned ones; --repeatables on-change keeps it repeatable. A Flyway
migration with a placeholder such as ${schema} is refused by name, because its
value is in the Flyway configuration and not in the file. For a project that sets
placeholderReplacement to false, --flyway-no-placeholders imports the text as it
is.

The command refuses to overwrite an existing migration file in the output
directory, and refuses a directory whose files do not match its ptah.sum.

Every file under the source directory is accounted for: it is converted, or it
is named on stderr with the reason it was not. A declined SQL file, a golang-migrate
migration of any extension, or a Liquibase changelog blocks ptah.sum. Other
files such as a README are reported and do not block the import. Pass --allow-partial to accept the declined set and import the rest. Flyway
sources are read recursively, which is Flyway's own contract for a location;
the other tools read only the top level, matching their own readers, and say so
for each file they leave behind.`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runImport(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.from, "from", "", fmt.Sprintf("Source migration tool (auto-detected when omitted). Supported: %s", strings.Join(importer.SupportedTools(), ", ")))
	envbinding.BindAs(flags.Lookup("from"), "import-source")
	flags.StringVar(&opts.sourceDir, "source-dir", "", "Directory containing the source tool's migrations (required)")
	flags.StringVar(&opts.migrationsDir, "migrations-dir", "./migrations", "Output directory for the generated Ptah migrations")
	flags.BoolVar(&opts.dryRun, "dry-run", false, "Print the migrations that would be written without writing them")
	flags.BoolVar(&opts.allowPartial, "allow-partial", false, "Import and write ptah.sum even though some source files were not converted")
	flags.StringVar(&opts.dialect, "dialect", "", "Target dialect Liquibase typed changes such as createTable are rendered for (Liquibase sources only)")
	flags.StringVar(&opts.liquibaseDBMS, "liquibase-dbms", "", "Liquibase's name for the database the history ran on, such as postgresql; changesets and changes whose dbms does not select it are left out (Liquibase sources only)")
	flags.BoolVar(&opts.flywayNoPlaceholders, "flyway-no-placeholders", false,
		"Import ${name} in a Flyway migration as plain text, for a project that sets placeholderReplacement to false (Flyway sources only)")
	flags.StringVar(&opts.repeatables, "repeatables", string(importer.RepeatablesOnce),
		"What a source repeatable migration becomes: once, a one-time migration run after the versioned ones, "+
			"or on-change, a Ptah repeatable migration that runs again whenever its content changes")
	serverversion.Register(flags, &opts.serverVersion)
	cmd.SetFlagErrorFunc(cmdutil.FlagErrorFunc)
	return cmd
}

//nolint:gocyclo // Source and destination formats determine validation and publication.
func runImport(cmd *cobra.Command, opts *options) error {
	if opts.sourceDir == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--source-dir is required"))
	}
	if err := cmdutil.StatDir(opts.sourceDir); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	source := os.DirFS(opts.sourceDir)
	var parser importer.Parser
	if opts.from != "" {
		selected, err := importer.ParserByName(opts.from)
		if err != nil {
			return cmdutil.Fail(cmd, cmdflags.WithEnvSource(cmd.Flags(), err, "from"))
		}
		parser = selected
	}
	if opts.serverVersion != "" && opts.dialect == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--%s requires --dialect", serverversion.FlagName))
	}
	// The dialect, the Liquibase database name and the Flyway placeholder option
	// belong to the parser, so a detected one is resolved here rather than inside
	// Import; each option then refuses a source tool it does not apply to.
	if parser == nil && (opts.dialect != "" || opts.liquibaseDBMS != "" || opts.flywayNoPlaceholders) {
		detected, err := importer.DetectParser(source)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		parser = detected
	}
	if opts.dialect != "" {
		rendering, err := renderingParser(cmd, parser, opts)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		parser = rendering
	}
	if opts.liquibaseDBMS != "" {
		selecting, err := importer.WithLiquibaseDBMS(parser, opts.liquibaseDBMS)
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("--liquibase-dbms: %w", err))
		}
		parser = selecting
	}
	if opts.flywayNoPlaceholders {
		literal, err := importer.WithoutFlywayPlaceholders(parser)
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("--flyway-no-placeholders: %w", err))
		}
		parser = literal
	}

	repeatables, err := flagvalue.Optional("repeatables", opts.repeatables,
		importer.RepeatablesOnce, importer.RepeatablesOnce, importer.RepeatablesOnChange)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	result, err := importer.Import(cmd.Context(), source, parser, opts.migrationsDir, importer.Options{
		DryRun:       opts.dryRun,
		AllowPartial: opts.allowPartial,
		Repeatables:  repeatables,
	})
	if err != nil {
		if partial, ok := errors.AsType[*importer.PartialImportError](err); ok {
			// The declined set is the point of the refusal, so it is printed in
			// full rather than summarized into the error line.
			reportDeclined(cmd.ErrOrStderr(), partial.Declined)
		}
		return cmdutil.Fail(cmd, err)
	}

	out := cmd.OutOrStdout()
	if opts.dryRun {
		fmt.Fprintf(out, "Dry run: would write %d migration file(s) to %s\n", len(result.Files), opts.migrationsDir)
	} else {
		fmt.Fprintf(out, "Wrote %d migration file(s) to %s\n", len(result.Files), opts.migrationsDir)
		if result.SumFile != "" {
			fmt.Fprintf(out, "Wrote %s/%s\n", opts.migrationsDir, result.SumFile)
		}
	}
	for _, name := range result.Files {
		fmt.Fprintf(out, "  %s\n", name)
	}
	reportDeclined(cmd.ErrOrStderr(), result.Declined)
	reportSkipped(cmd.ErrOrStderr(), result.Skipped)
	return nil
}

// renderingParser sets parser to render typed changes for --dialect, against
// the capability preset --server-version names.
//
// Nothing here connects to a server, so without --server-version the preset is
// the dialect's default, chosen by nobody; the resolver's note says so when a
// version resolved to something other than the release line it named.
func renderingParser(cmd *cobra.Command, parser importer.Parser, opts *options) (importer.Parser, error) {
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return nil, err
	}
	dialect := engineruntime.TargetName(runtime, opts.dialect)
	if dialect == "" {
		return nil, fmt.Errorf("--dialect: unsupported dialect %q", opts.dialect)
	}
	target, err := servertarget.Resolve(dialect, opts.serverVersion)
	if err != nil {
		// The resolver's sentence names the value, the dialect and the remedy.
		return nil, fmt.Errorf("invalid --%s: %w", serverversion.FlagName, err)
	}
	if target.Note != "" {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", target.Note)
	}
	rendering, err := importer.WithRendering(parser, dialect, target.Capabilities, runtime)
	if err != nil {
		return nil, fmt.Errorf("--dialect: %w", err)
	}
	return rendering, nil
}

// reportSkipped names every changeset the import left out because the source
// tool does not run it, and why: a Liquibase changeset with ignore="true", or
// one whose dbms does not select the database --liquibase-dbms names.
//
// Leaving it out is faithful -- Liquibase did not run it -- so the import is not
// refused. It is still reported, on stderr beside the declined files, because a
// changeset that is in the changelog and not in the directory would otherwise be
// found only by comparing the two.
//
// A change left out of a changeset that was imported -- one whose own dbms
// selects another database -- is listed apart from the changesets, because the
// changeset it belongs to is in the directory.
func reportSkipped(errOut io.Writer, skipped []importer.SkippedChangeset) {
	var changesets, changes []importer.SkippedChangeset
	for _, entry := range skipped {
		if entry.Change == "" {
			changesets = append(changesets, entry)
		} else {
			changes = append(changes, entry)
		}
	}
	if len(changesets) > 0 {
		fmt.Fprintf(errOut, "Skipped %d changeset(s):\n", len(changesets))
		for _, entry := range changesets {
			fmt.Fprintf(errOut, "  %s %s: %s\n", entry.Path, entry.Changeset, entry.Reason)
		}
	}
	if len(changes) > 0 {
		fmt.Fprintf(errOut, "Skipped %d change(s) inside imported changesets:\n", len(changes))
		for _, entry := range changes {
			fmt.Fprintf(errOut, "  %s %s %s: %s\n", entry.Path, entry.Changeset, entry.Change, entry.Reason)
		}
	}
}

// reportDeclined names every source file the import did not convert, and why.
//
// It writes to stderr for the same reason the apply path does: the list is a
// warning about the input rather than part of the output a caller pipes on. A
// silent skip is the defect this answers -- the importer cannot tell a README
// from an author's migration that missed the naming rule by one character, so
// reporting both the same way means reporting neither (stokaro/ptah#2231).
func reportDeclined(errOut io.Writer, declined []importer.DeclinedFile) {
	if len(declined) == 0 {
		return
	}
	fmt.Fprintf(errOut, "Declined %d source file(s):\n", len(declined))
	for _, entry := range declined {
		fmt.Fprintf(errOut, "  %s: %s\n", entry.Path, entry.Reason)
	}
}
