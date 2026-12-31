package atlas

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/migratevalidate"
	"ptah.run/internal/envbinding"
	"ptah.run/migration/importer"
)

func newAtlasMigrateImportCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	var opts atlasmigrateimport.Options
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import migrations from another tool",
		Long: `Atlas OSS ` + "`atlas migrate import`" + ` command path.

Imports a local migration directory from an Atlas-supported migration tool into
Atlas single-file migration layout and writes atlas.sum. The source format can
be selected with --dir-format or with the format query parameter on --from, for
example file://migrations?format=flyway.

Ptah currently imports local file:// directories only. The destination directory
must be different from the source directory and must not already contain SQL
migration files or atlas.sum.

The imported files are named so that they run in the order of the source tool,
and in front of a migration added later. A source version that does not sort
that way gets another spelling, such as 02 for 2, and is reported on stderr.
migrate apply takes --baseline 2 for it as well.

SQL files that the import leaves behind are named on stderr. A file the source
tool runs and atlas.sum does not cover, such as a Flyway callback, refuses the
import.

A Flyway repeatable migration takes the number after the last versioned
migration and runs once. The import does not run it again when it changes.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAtlasMigrateImport(cmd, policy, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.FromURL, "from", "file://migrations", "Source migration directory URL")
	envbinding.BindAs(flags.Lookup("from"), "import-directory")
	flags.StringVar(&opts.ToURL, "to", "file://migrations", "Destination migration directory URL")
	envbinding.BindAs(flags.Lookup("to"), "import-destination")
	flags.StringVar(&opts.DirFormat, "dir-format", "atlas", "Source migration directory format: atlas, golang-migrate, goose, flyway, liquibase, or dbmate")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("name the directories with --from and --to"))
	return cmd
}

// runAtlasMigrateImport writes the imported directory and says nothing about
// it. Atlas CE reports a successful import only through the files on disk, so
// the destination directory and its atlas.sum are the whole result; a progress
// listing here is output the compatibility surface is not supposed to produce.
//
// Silence is achieved by not writing, never by pointing this command's writer
// at io.Discard. Unlike the adapter verbs, `migrate import` is registered
// directly on the compatibility tree, so the command this runs on is the
// persistent child that survives every Execute on a reused root — not a native
// target minted per execution. Cobra's getOut prefers a command's own non-nil
// outWriter over its parent's, so assigning io.Discard here would pin it
// forever and a later root SetOut would stop reaching `migrate import --help`.
// Failures still route through cmdutil.Fail, which keeps every error loud.
//
// The three steps are capture, gate, write, in that order and with nothing
// between them, for the reason `migrate apply` uses the same order (#973):
// the source directory's atlas.sum has to be verified before its layout is
// parsed, and before any byte is written. Writing first and refusing afterwards
// would leave the converted directory — and the fresh atlas.sum computed over
// it — behind, which is the laundering half of #1095 and survives any test that
// only checks the exit code.
func runAtlasMigrateImport(
	cmd *cobra.Command,
	policy atlascompatpolicy.Policy,
	opts atlasmigrateimport.Options,
) error {
	opts, fromDir, err := resolveAtlasMigrateImportSource(opts)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The source has to exist before its layout can be compared to the target
	// layout; see [resolveAtlasMigrateImportSource] for the measured order and
	// for why the comparison itself stays where it is.
	if err := cmdutil.StatDir(fromDir); err != nil {
		return cmdutil.Fail(cmd, migratevalidate.AtlasDirectoryError(fromDir, err))
	}
	captured, err := atlasmigrateimport.CaptureImport(opts)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// `--to` is required to carry a scheme, and it is required HERE. Measured
	// on the pinned community binary v1.3.0 with a source that exists:
	// `--to dst --dir-format flyway` prints the scheme refusal and writes
	// nothing, while `--to dst` with the atlas layout prints the
	// already-in-target-format refusal instead — so the scheme check follows
	// the comparison [atlasmigrateimport.CaptureImport] performs, and both
	// precede any byte being written.
	if err := atlasargs.RequireDirScheme(opts.ToURL); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := verifyAtlasImportSourceChecksum(cmd, captured.Source, captured.Format); err != nil {
		return err
	}
	// The pinned community binary opens the target after it has read and
	// verified the source, so a bad layout in --to is answered here.
	targetFormat, err := resolveAtlasMigrateImportTarget(opts)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := policy.ValidateMigrationSource(captured.Source); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	result, err := captured.Write(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	reportUnusedTargetLayout(cmd, targetFormat)
	reportDroppedRollbacks(cmd, result.DroppedRollbacks)
	reportLeftOutFiles(cmd, result.LeftOutFiles)
	reportSkippedChangesets(cmd, result.SkippedChangesets)
	reportRenumberedVersions(cmd, result.RenumberedVersions)

	return nil
}

// reportUnusedTargetLayout says that a layout named in --to was not used. The
// import always writes Atlas files, as the pinned community binary does for the
// same value, so the file names are the only other sign of it.
func reportUnusedTargetLayout(cmd *cobra.Command, format atlasmigrateimport.Format) {
	if format == atlasmigrateimport.FormatAtlas {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"warning: an import always writes the atlas layout, so format=%s in --to has no effect\n", format)
}

// reportLeftOutFiles names each SQL file of the source that the imported directory
// does not hold. The source tool does not run such a file, so the import succeeds;
// the report is for the author who meant it as a migration. It goes to stderr, like
// the dropped rollbacks.
func reportLeftOutFiles(cmd *cobra.Command, left []atlasmigrateimport.LeftOutFile) {
	if len(left) == 0 {
		return
	}
	fmt.Fprintln(cmd.ErrOrStderr(), "warning: these SQL files were not imported:")
	for _, file := range left {
		fmt.Fprintf(cmd.ErrOrStderr(), "  %s: %s\n", file.Path, file.Reason)
	}
}

// reportRenumberedVersions names each version the import spells in another way
// than the source file does.
//
// An Atlas directory runs in file-name order, so the import changes a version
// whose name would sort in the wrong place. The revision table records the version
// as the imported file spells it, and the community binary takes that spelling
// alone for `--baseline`. So the operator has to learn it. It goes to stderr, like
// the dropped rollbacks.
func reportRenumberedVersions(cmd *cobra.Command, renumbered []atlasmigrateimport.RenumberedVersion) {
	if len(renumbered) == 0 {
		return
	}
	fmt.Fprintln(cmd.ErrOrStderr(), "warning: Atlas runs files in name order, so these versions have a new spelling:")
	for _, version := range renumbered {
		fmt.Fprintf(cmd.ErrOrStderr(), "  %s: %s is now %s\n", version.Path, version.From, version.To)
	}
}

// reportSkippedChangesets names the Liquibase changesets the import left out
// because their `ignore` is true.
//
// Liquibase never runs or records such a changeset, so leaving it out keeps
// the history, and the import succeeds. Atlas CE copies a formatted-SQL
// file whole and would run it; saying which changesets were left out is what
// keeps that difference from being a silent one. It goes to stderr, like the
// dropped rollbacks.
func reportSkippedChangesets(cmd *cobra.Command, skipped []importer.SkippedChangeset) {
	if len(skipped) == 0 {
		return
	}
	fmt.Fprintln(cmd.ErrOrStderr(), "warning: Liquibase never runs these changesets, so they were not imported:")
	for _, entry := range skipped {
		fmt.Fprintf(cmd.ErrOrStderr(), "  %s %s: %s\n", entry.Path, entry.Changeset, entry.Reason)
	}
}

// reportDroppedRollbacks names each rollback the conversion left behind: the
// source file, and for Liquibase the changeset in it.
//
// An Atlas single-file migration is up-only, so the undo file or down section a
// source layout carries has nowhere to go. That is the conversion's shape; doing
// it in silence would leave an operator no way to learn their undo scripts
// stayed in the source directory (stokaro/ptah#3116, stokaro/ptah#3753).
//
// It goes to stderr, so the report does not enter output a caller parses.
func reportDroppedRollbacks(cmd *cobra.Command, dropped []atlasmigrateimport.DroppedRollback) {
	if len(dropped) == 0 {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(), "warning: an Atlas migration holds no rollback, so %s not imported:\n",
		droppedRollbackSubject(dropped))
	for _, rollback := range dropped {
		fmt.Fprintf(cmd.ErrOrStderr(), "  %s\n", strings.TrimSpace(rollback.Path+" "+rollback.Changeset))
	}
}

// droppedRollbackSubject says whose rollback was left behind, with its verb: a
// Liquibase changeset's, or a whole source file's.
func droppedRollbackSubject(dropped []atlasmigrateimport.DroppedRollback) string {
	changesets := slices.ContainsFunc(dropped, func(rollback atlasmigrateimport.DroppedRollback) bool {
		return rollback.Changeset != ""
	})
	switch {
	case changesets && len(dropped) == 1:
		return "the rollback of this changeset was"
	case changesets:
		return fmt.Sprintf("the rollbacks of these %d changesets were", len(dropped))
	default:
		return "the rollback in " + pluralizeFiles(len(dropped)) + " was"
	}
}

// pluralizeFiles keeps the count out of the sentence above.
func pluralizeFiles(count int) string {
	if count == 1 {
		return "this source file"
	}
	return fmt.Sprintf("these %d source files", count)
}

// resolveAtlasMigrateImportSource resolves `migrate import`'s source directory
// through the same rules every other compat verb applies to its `--dir`, and
// returns options carrying the ONE resolved layout plus the local source path.
//
// `migrate import` was the verb this hoist never reached. It kept a private
// resolver — [atlasmigrateimport] `sourceFormat` — that lowercases and trims
// its input and reads a present-but-empty `?format=` as "no selection". Every
// other verb resolves through [atlasmigrate.ResolveApplyDirFormat], which
// matches values verbatim and lets an empty query value select the native
// Atlas layout. Measured against the pinned community binary v1.3.0 on a
// Flyway source directory, each row read from an unpiped invocation:
//
//	--dir-format FLYWAY                        CE 1  ptah 0, WROTE
//	--dir-format ' flyway '                    CE 1  ptah 0, WROTE
//	--from 'file://src?format=FLYWAY'          CE 1  ptah 0, WROTE
//	--from 'file://src?format=' --dir-format flyway
//	                                           CE 1  ptah 0, WROTE
//	--from src (no scheme)                     CE 1  ptah 0, WROTE
//
// All five are exit 0 where that binary exits 1, on the compat verb that
// WRITES a directory — the direction parity must never take — and the first
// four are the same coercion stokaro/ptah#1013 removed from `migrate diff` and
// `migrate lint`. The rows that must not move, same fixture and same binary:
//
//	--dir-format flyway                        CE 0, WROTE  ptah 0, WROTE
//	--from 'file://src?format=flyway'          CE 0, WROTE  ptah 0, WROTE
//	--from 'file://src?nonsense=1' --dir-format flyway
//	                                           CE 0, WROTE  ptah 0, WROTE
//	--from 'file://src?format=flyway&format=goose'
//	                                           CE 0, WROTE  ptah 0, WROTE
//
// The resolved layout is written back onto the options and the query is
// dropped from the source URL, so [atlasmigrateimport.CaptureImport]'s own
// resolver reads a single lowercase value with no query and cannot reach a
// different answer. Resolving twice and hoping the two agree is what let the
// empty-query row through: this surface would have said "atlas" while the
// importer read "flyway".
//
// WHY THE SOURCE EXISTENCE CHECK IS THE CALLER'S. The importer refuses a
// source already in the target layout before it opens anything, and its
// comment says moving the capture ahead of that refusal "would only trade one
// refusal message for another while changing what a nonexistent --from
// reports". That ordering is deliberate and is left alone. What it costs is
// the report: `--from file://nope` answered
// `cannot import a migration directory already in "atlas" format` for a
// directory that does not exist. The pinned community binary answers
// `sql/migrate: stat nope: no such file or directory` there, and answers the
// format refusal only for a source that exists — so the existence check is a
// read-only stat at this boundary, ahead of the importer, and the importer's
// own order is untouched. Native `ptah migrations import` takes a plain
// `--source-dir` path through a different command and is unaffected.
func resolveAtlasMigrateImportSource(
	opts atlasmigrateimport.Options,
) (atlasmigrateimport.Options, string, error) {
	// The scheme requirement is first, and on `--from` rather than `--to`:
	// measured, `--from src --to dst` with both spelled bare blames `--from`,
	// and `--from src --dir-format bogus` prints the scheme refusal rather
	// than the format one.
	if err := atlasargs.RequireDirScheme(opts.FromURL); err != nil {
		return opts, "", err
	}
	// The `import --from: ` prefix is the one this surface already printed for
	// a non-local source URL, kept verbatim: the pinned community binary has no
	// counterpart for a registry directory, so there is nothing to match and
	// nothing to gain from renaming a diagnostic that is already ours.
	from, err := atlasargs.ParseLocalDir(opts.FromURL)
	if err != nil {
		return opts, "", fmt.Errorf("import --from: %w", err)
	}
	format, err := atlasmigrate.ResolveApplyDirFormat(opts.DirFormat, from.Query)
	if err != nil {
		return opts, "", atlasDirFormatError("import", atlasDirFormatSpelling(from.Query), err)
	}
	opts.FromURL = atlasDirWithoutQuery(opts.FromURL)
	opts.DirFormat = string(format)
	// An empty path is `file://` alone, which the importer reads as the working
	// directory. Statting the same thing it will open keeps one answer to
	// "which directory is the source".
	fromDir := from.Path
	if fromDir == "" {
		fromDir = "."
	}
	return opts, fromDir, nil
}

// resolveAtlasMigrateImportTarget reads the layout the --to URL names, under
// the rules of every other directory URL, and refuses one no tool has. The
// import writes the Atlas layout whatever the answer; see
// [reportUnusedTargetLayout].
func resolveAtlasMigrateImportTarget(opts atlasmigrateimport.Options) (atlasmigrateimport.Format, error) {
	to, err := atlasargs.ParseLocalDir(opts.ToURL)
	if err != nil {
		return "", fmt.Errorf("import --to: %w", err)
	}
	format, err := atlasmigrate.ResolveApplyDirFormat("", to.Query)
	if err != nil {
		return "", atlasDirFormatError("import", "--to", err)
	}
	return format, nil
}

// verifyAtlasImportSourceChecksum enforces the atlas.sum integrity gate on the
// captured SOURCE directory of an import.
//
// It is the verb-neutral gate under the import policy — a present atlas.sum
// must verify, an absent one is not an error — and it is a call site rather
// than a second verifier on purpose. `migrate import` reads the same
// directories, through the same capture, over the same per-format covered set
// as the verbs that already refuse a drifted one (`migrate apply`, `status` and
// `set`) and the two that compute that set (`hash` and `validate`). Expressing
// the rule twice is how two views of one directory drift apart (#974, #976).
//
// The refusal is returned unwrapped, like every other caller of the gate: the
// migratevalidate helpers have already written the checksum block to stdout and
// return an exitcode.New(1, ...) error the root command prints as
// `Error: checksum mismatch`. Routing it through cmdutil.Fail would prepend
// `error: ` and move the text to the other stream, losing the byte parity with
// the pinned community binary that is the point.
//
// The native Atlas branch of the gate is unreachable here: an atlas-format
// source is refused by [atlasmigrateimport.CaptureImport] before the capture,
// because importing a directory already in the target layout is refused by both
// tools.
func verifyAtlasImportSourceChecksum(
	cmd *cobra.Command,
	fsys fs.FS,
	format atlasmigrateimport.Format,
) error {
	return verifyCoveredAtlasDirChecksum(cmd, fsys, format, verifyAtlasSumWhenPresent)
}
