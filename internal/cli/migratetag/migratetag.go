// Package migratetag implements the native `ptah migrations tag` command: it
// records, lists, and removes the tags that name a migration-directory state,
// so `ptah migrations down --to-tag` has something to resolve against.
package migratetag

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing/fstest"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/revisiontarget"
	"ptah.run/migration/migrator"
)

const (
	dbURLFlag   = "db-url"
	versionFlag = "version"
	deleteFlag  = "delete"
)

type options struct {
	revisiontarget.Options

	version string
	remove  bool
}

// NewMigrateTagCommand returns the migrations tag command.
func NewMigrateTagCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "tag [name]",
		Short: "Record, list, or remove a migration tag",
		Long: `Record a tag naming the migration version a database has reached, list the
tags recorded against it, or remove one.

A tag names a migration-directory state, the way a registry tag names an
artifact, and "ptah migrations down --to-tag" reverts to the version a tag
selects. Recording a tag that already exists moves it: these are movable
pointers, like the tags "ptah migrations push --tag" writes.

With no name, every recorded tag is listed. With a name and --version, the tag
is recorded at that version; with a name alone, it is recorded at the version
the database has currently reached. With --delete, the named tag is removed;
--delete takes no --version.

A tag records a version number. Where an Atlas history holds a version that is
not a decimal number above zero, such as v1, no rollback can use a tag, and none
is recorded.

Tags are metadata. Recording or removing one never runs migration SQL and
never changes which migrations are applied.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMigrateTag(cmd, opts, args)
		},
	}
	flags := cmd.Flags()
	opts.RegisterFlags(flags)
	flags.StringVar(&opts.version, versionFlag, "",
		"Migration version the tag names (default: the version the database has reached)")
	flags.BoolVar(&opts.remove, deleteFlag, false, "Remove the named tag instead of recording it")
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.MigrationsEngine)
	cmdutil.ConfigureCommandArgs(cmd, cobra.MaximumNArgs(1))
	return cmd
}

func runMigrateTag(cmd *cobra.Command, opts options, args []string) error {
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.ConfigPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := opts.ApplyProject(cmd, projectCfg); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	if err := opts.RequireDatabase(projectCfg); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	name := ""
	if len(args) == 1 {
		name = args[0]
	}
	if opts.remove && name == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--%s needs the name of the tag to remove", deleteFlag))
	}
	if opts.remove && cmd.Flags().Changed(versionFlag) {
		// A tag is removed by its name alone, so --version could only look
		// like a condition that the removal checks.
		return cmdutil.Fail(cmd, fmt.Errorf("--%s removes a tag by its name and takes no --%s", deleteFlag, versionFlag))
	}
	if name == "" && cmd.Flags().Changed(versionFlag) {
		// --version with nothing to attach it to would silently list instead
		// of recording, which reads as success for a command that did nothing.
		return cmdutil.Fail(cmd, fmt.Errorf("--%s needs a tag name to record it against", versionFlag))
	}
	settings, err := opts.Parse()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	conn, err := revisiontarget.Connect(cmd.Context(), opts.DatabaseURL, settings.ConnectTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer dbschema.CloseAndWarn(conn)

	// The tag namespace and the current version are both revision-table
	// state, so this command registers no migrations: an empty filesystem
	// keeps it from reading a directory it never uses, and from failing on a
	// directory that happens to be malformed. The history also says where a
	// tag cannot name a migration; see [migrator.Migrator.RecordMigrationTag].
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	mig = mig.
		WithMigrationsTable(opts.MigrationsSchema, opts.MigrationsTable).
		WithMigrationsEngine(opts.MigrationsEngine).
		WithRevisionTableFormat(settings.RevisionFormat)

	switch {
	case opts.remove:
		if err := mig.DeleteMigrationTag(cmd.Context(), name); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Removed tag %s.\n", name)
		return nil
	case name != "":
		version, err := recordTag(cmd, mig, name, opts)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Tagged version %d as %s.\n", version, name)
		return nil
	}
	tags, err := mig.MigrationTags(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return writeTags(cmd.OutOrStdout(), tags)
}

// recordTag points the tag at the version given on --version, or at the
// version the database has currently reached, and returns that version.
func recordTag(cmd *cobra.Command, mig *migrator.Migrator, name string, opts options) (int64, error) {
	trimmed := strings.TrimSpace(opts.version)
	if trimmed == "" {
		return mig.RecordCurrentMigrationTag(cmd.Context(), name)
	}
	version, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("--%s %q is not a valid migration version: %w", versionFlag, opts.version, err)
	}
	if version < 0 {
		return 0, fmt.Errorf("--%s must not be negative", versionFlag)
	}
	if err := mig.RecordMigrationTag(cmd.Context(), name, version); err != nil {
		return 0, err
	}
	return version, nil
}

// writeTags renders the tag listing. An empty namespace says so in words
// rather than printing a header over nothing.
func writeTags(w io.Writer, tags []migrator.MigrationTag) error {
	if len(tags) == 0 {
		_, err := fmt.Fprintln(w, "No migration tags recorded.")
		return err
	}
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "TAG\tVERSION\tRECORDED"); err != nil {
		return err
	}
	for _, tag := range tags {
		if _, err := fmt.Fprintf(table, "%s\t%d\t%s\n",
			tag.Tag, tag.Version, tag.RecordedAt.UTC().Format(time.RFC3339)); err != nil {
			return err
		}
	}
	return table.Flush()
}
