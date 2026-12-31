package schema

import (
	"fmt"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemastats"
	"ptah.run/internal/unreadviews"
)

const (
	statsDBURLFlag  = "db-url"
	statsSchemaFlag = "schemas"
)

type schemaStatsOptions struct {
	selection      *atlasschema.InspectOptions
	connectTimeout string
	dbURL          string
	schemas        string
}

// NewSchemaStatsCommand returns the native `schema stats` command, so the
// Atlas-compatible surface can forward its own verb to the same body.
func NewSchemaStatsCommand() *cobra.Command {
	return newSchemaStatsCommand()
}

// newSchemaStatsCommand implements `schema stats`.
//
// # What it reports, and what it deliberately does not
//
// Every metric is a COUNT of objects Ptah's reader returns. There is no row
// count, no table size and no index bloat: those are properties of the DATA,
// and reading them means scanning or trusting the planner's statistics, which
// is a much more expensive promise than "describe the schema". A caller who
// wants them has the database's own statistics views (stokaro/ptah#1711).
//
// The counts are therefore exactly as complete as the reader that produced
// them. Where Ptah reads no triggers for a dialect the trigger count is zero,
// and that zero means "Ptah sees none here" -- the same thing an empty
// collection means everywhere else in this tool.
func newSchemaStatsCommand() *cobra.Command {
	return NewSchemaStatsCommandWithSelection(nil)
}

// NewSchemaStatsCommandWithSelection applies inspection selectors before
// counting the live objects. The adapter resolves flag and project precedence.
func NewSchemaStatsCommandWithSelection(selection *atlasschema.InspectOptions) *cobra.Command {
	opts := schemaStatsOptions{selection: selection}
	cmd := &cobra.Command{
		Use:   "stats",
		Short: "Count the objects in a live schema and emit them as OpenMetrics",
		Long: `Read a live database and emit a count of each schema object kind in the
OpenMetrics text format, so an existing metrics pipeline can chart schema shape
over time.

Every metric is a count of objects Ptah's reader returns: tables, columns,
indexes, constraints, views, functions, sequences and the rest. Nothing here
describes the DATA — no row counts, no table sizes, no index bloat. Those are
properties of the contents rather than of the schema, and reading them means
scanning or trusting the planner's statistics; the database's own statistics
views answer that question better.

Output goes to stdout and ends with the OpenMetrics "# EOF" line, so a
collector can tell a complete scrape from a truncated one. Metrics are labelled
with the dialect and, when --schemas selects one, the schema, so a pipeline
reading several databases can tell them apart without a job per database.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSchemaStats(cmd, opts)
		},
	}
	flags := cmd.Flags()
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	flags.StringVar(&opts.dbURL, statsDBURLFlag, "",
		"Database URL to read (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.schemas, statsSchemaFlag, "",
		"Comma-separated schemas to count: PostgreSQL-family and SQL Server schemas, or YDB directories relative "+
			"to the database root. Empty uses the connection default, and on YDB every directory. "+dbcli.SchemasURLLimit+dbcli.SchemasQuoting)
	dbcli.RefuseEmptySchemasEnv(flags, statsSchemaFlag, dbcli.ConnectionDefaultSchemas)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaStats(cmd *cobra.Command, opts schemaStatsOptions) error {
	if opts.dbURL == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--%s is required", statsDBURLFlag))
	}
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.ParseSchemasForURLs(opts.schemas, opts.dbURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	timeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), timeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancel()
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --%s: %w", statsDBURLFlag, err))
	}
	defer func() { _ = conn.Close() }()

	ctx := readscope.Report(cmd.Context())
	if sel := opts.selection; sel != nil {
		ctx = atlasfilter.ReadScope(ctx, runtime.Selections(), sel.Exclude, sel.Include)
	}
	live, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, schemas)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("read schema: %w", err))
	}
	// The counts only report and write nothing derived from the database, so a
	// view the read holds no definition of is noted rather than refused: the
	// server answers its definition to no grant when it is encrypted, and the
	// verb takes no selection to leave it out with.
	if sel := opts.selection; sel != nil {
		options := *sel
		options.Runtime = runtime
		options.Diagnostics = cmd.ErrOrStderr()
		live, err = atlasschema.SelectInspectSchema(ctx, live, conn.Info(), options)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	live = unreadviews.ReportedWith(cmd.ErrOrStderr(), live, "which the counts below leave out")
	schema, err := dbschematogo.ConvertDBSchemaToGoSchema(cmd.Context(), live, conn.Info().Dialect, runtime)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("convert schema: %w", err))
	}
	stats, err := schemastats.Collect(cmd.Context(), schema, conn.Info().Dialect, runtime)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("count schema objects: %w", err))
	}
	labels := map[string]string{"dialect": conn.Info().Dialect}
	if opts.schemas != "" {
		labels["schemas"] = opts.schemas
	}
	if err := schemastats.WriteOpenMetrics(cmd.OutOrStdout(), stats, labels); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("write metrics: %w", err))
	}
	return nil
}
