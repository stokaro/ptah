package schema

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/schemaserve"
)

const (
	serveRootDirFlag    = "root-dir"
	serveSchemaFileFlag = "schema-file"
	serveDBURLFlag      = "db-url"
	serveAddrFlag       = "addr"
	serveRefreshFlag    = "refresh"
	serveTitleFlag      = "title"

	// serveShutdownGrace bounds how long a stop waits for a request in flight.
	// The page is cheap to render, so a request that outlives this is one that
	// is stuck rather than one that is busy.
	serveShutdownGrace = 5 * time.Second
)

type schemaServeOptions struct {
	connectTimeout string
	rootDirs       []string
	schemaFiles    []string
	dbURL          string
	addr           string
	refresh        time.Duration
	title          string
	schemasRaw     string
	configPath     string
}

// NewSchemaServeCommand returns the native `schema serve` command.
func NewSchemaServeCommand() *cobra.Command {
	return newSchemaServeCommand()
}

func newSchemaServeCommand() *cobra.Command {
	opts := schemaServeOptions{}
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Serve a live view of the schema and the database it describes",
		Long: `Serve a page showing the declared schema and how the live database differs
from it, refreshed while somebody is watching.

The schema itself is rendered by the same code as ` + "`schema export --to html`" + `,
so the served view and the exported document cannot disagree about what a
schema looks like. What this adds is what only means something over time:
drift, and when it was last measured.

It is read-only. Every route answers GET and HEAD and nothing else, and no code
path here writes to the database. Nothing about it becomes a dependency of a
migration -- ` + "`ptah migrations`" + ` works identically with this never started.

There is no account, no login and no upload. It binds to a local address and
reads a database you already have credentials for.

  ptah schema serve --db-url "$DATABASE_URL" --root-dir ./models
  ptah schema serve --db-url "$DATABASE_URL" --schema-file schema.sql
  ptah schema serve --db-url "$DATABASE_URL" --root-dir ./models --addr 127.0.0.1:7070 --refresh 15s

--refresh 0 serves a page that does not reload itself.

The declared schema comes from --root-dir, --schema-file, or both together.
Either is read again on every request, so an edit to a schema file shows up on
the next reload with no restart.

--schema-file takes a local .sql, .yaml, .hcl or .dbml file. An oci:// artifact
is refused: reading again on every request is the whole contract here, and
pulling from a registry that often is a schedule nobody asked for, while pulling
once would show a copy that has stopped matching the reference. ` + "`schema drift`" + `
takes it and answers once, which is the bargain that fits it.

The top-level exclude list of ./ptah.yaml leaves the objects it names out of
the comparison and out of the page, as it leaves them out of ` + "`schema diff`" + `.
An extension ignore_extensions names is never reported as drift.`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSchemaServe(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.connectTimeout, dbcli.ConnectTimeoutFlagName, dbcli.DefaultConnectTimeout.String(), "Maximum time for each database comparison, including the catalog read")
	flags.StringSliceVar(&opts.rootDirs, serveRootDirFlag, nil, "Directory to scan for Go annotations (repeatable)")
	flags.StringArrayVar(&opts.schemaFiles, serveSchemaFileFlag, nil,
		"SQL, YAML, HCL, or DBML desired-schema file (repeatable; combines with --root-dir)")
	flags.StringVar(&opts.dbURL, serveDBURLFlag, "", "Database URL to compare against")
	flags.StringVar(&opts.addr, serveAddrFlag, "127.0.0.1:7070", "Address to listen on")
	flags.DurationVar(&opts.refresh, serveRefreshFlag, 30*time.Second, "How often the page reloads itself; 0 disables")
	flags.StringVar(&opts.title, serveTitleFlag, "", "Title for the page")
	flags.StringVar(&opts.schemasRaw, dbcli.SchemasFlagName, "", "Comma-separated schemas to read. "+dbcli.SchemasURLLimit+dbcli.SchemasQuoting)
	dbcli.RefuseEmptySchemasEnv(flags, dbcli.SchemasFlagName, "use the project's schemas, else let the URL decide")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaServe(cmd *cobra.Command, opts schemaServeOptions) error {
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	dbURL := dbcli.EffectiveString(cmd, serveDBURLFlag, opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL))
	if dbURL == "" {
		return cmdutil.Fail(cmd, dbcli.MissingProjectValue(projectCfg, errors.New("database URL is required")))
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, opts.schemasRaw, projectCfg.SchemasValue(), dbURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	runtime, err := engineruntime.Resolve(cmd.Context(), engineruntime.DatabaseURL(dbURL))
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The verb has no --exclude of its own, so the project's list is the whole
	// selection: without it the page reports every object the project leaves
	// to another tool as drift.
	exclude, _, err := dbcli.EffectiveExclude(cmd, "", nil, projectCfg, runtime.Selections())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, "", nil, projectCfg, runtime.Selections())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	ignored, err := dbcli.EffectiveIgnoredExtensions(cmd, projectCfg)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	timeout, err := dbcli.ParseConnectTimeout(dbcli.EffectiveString(cmd, dbcli.ConnectTimeoutFlagName, opts.connectTimeout, projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout)))
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if timeout == 0 {
		return cmdutil.Fail(cmd, fmt.Errorf("--connect-timeout must be positive for schema serve"))
	}
	handler, err := schemaserve.Handler(cmd.Context(), schemaserve.Options{
		ConnectTimeout:    timeout,
		Runtime:           runtime,
		DatabaseURL:       dbURL,
		RootDirs:          opts.rootDirs,
		SchemaFiles:       opts.schemaFiles,
		Schemas:           schemas,
		Include:           include,
		IncludeSource:     includeSource,
		Exclude:           exclude,
		HistoryTables:     historyTables,
		IgnoredExtensions: ignored,
		Title:             opts.title,
		Refresh:           opts.refresh,

		DiffPolicy: atlasschema.ProjectDiffPolicy(projectCfg),
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	listener, err := net.Listen("tcp", opts.addr)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("listen on %s: %w", opts.addr, err))
	}
	// The address is printed from the listener rather than from the flag,
	// because port 0 is a legitimate request for whichever port is free and the
	// flag does not say which one that turned out to be.
	fmt.Fprintf(cmd.OutOrStdout(), "Serving a read-only schema view on http://%s\n", listener.Addr())

	handler = schemaserve.GuardHost(listener.Addr(), opts.addr, handler)
	return serveUntilDone(cmd.Context(), listener, handler)
}

// serveUntilDone runs the server until the context is cancelled, then stops it
// without dropping a request that is already being answered.
func serveUntilDone(ctx context.Context, listener net.Listener, handler http.Handler) error {
	server := &http.Server{
		Handler: handler,
		// A dashboard reads from a database on every request, so the read
		// header timeout is the one that guards the socket rather than the
		// handler.
		ReadHeaderTimeout: 10 * time.Second,
		// Each request reads the database under the command's provider
		// selection, which its context carries. Its cancellation is not
		// inherited: shutting down still lets a request being answered finish.
		BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	errs := make(chan error, 1)
	go func() { errs <- server.Serve(listener) }()

	select {
	case err := <-errs:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), serveShutdownGrace)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	}
}
