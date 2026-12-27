// Package readdb implements "ptah db read", which introspects a live database
// and displays its tables, columns, indexes, and constraints.
package readdb

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/renderer"
	"ptah.run/dbschema"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/chpolicyexport"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/defaultprivnote"
	"ptah.run/internal/hashshard"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/logingrants"
	"ptah.run/internal/rolescope"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/timescale"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadroles"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/unreadviews"
)

const (
	dbURLFlag = "db-url"
)

type options struct {
	dbURL          string
	connectTimeout string
	schemas        string
	exclude        []string
}

func NewReadDBCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "read",
		Short: "Read schema from database",
		Long: `Read and display the current schema from the specified database.

This command connects to the database and reads the existing schema,
displaying tables, columns, indexes, and constraints in a formatted output.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return readDBCommand(cmd, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterSchemasFlag(flags, &opts.schemas)
	dbcli.RegisterReadExcludeFlag(cmd, &opts.exclude)
}

func readDBCommand(cmd *cobra.Command, opts *options) error {
	if opts.dbURL == "" {
		return fmt.Errorf("database URL is required")
	}

	stderr := cmd.ErrOrStderr()
	fmt.Fprintf(stderr, "Reading schema from database: %s\n", dburldisplay.Format(opts.dbURL))

	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return err
	}
	schemas, err := dbcli.ParseSchemasForURLs(opts.schemas, opts.dbURL)
	if err != nil {
		return err
	}

	// Connect to the database
	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancelConnect()
	if err != nil {
		fmt.Fprintf(stderr, "Error connecting to database: %v\n\n", err)
		fmt.Fprintln(stderr, "Make sure:")
		fmt.Fprintln(stderr, "1. The database URL is correct")
		fmt.Fprintln(stderr, "2. The database server is running")
		fmt.Fprintln(stderr, "3. You have the correct permissions")
		fmt.Fprintln(stderr, "4. The database exists")
		if connectTimeout > 0 {
			fmt.Fprintf(stderr, "5. The connection completes within --connect-timeout (currently %s)\n", connectTimeout)
		} else {
			fmt.Fprintln(stderr, "5. --connect-timeout is disabled; the call will not time out at the application layer")
		}
		return err
	}
	defer dbschema.CloseAndWarn(conn)

	fmt.Fprintf(stderr, "Connected to %s database successfully!\n", conn.Info().Dialect)

	// Read the schema
	schema, err := dbcli.ReadSchemaExcluding(cmd, conn, schemas, opts.exclude)
	if err != nil {
		return fmt.Errorf("error reading schema: %w", err)
	}

	// A description scoped to the roles the schemas use omits roles that exist
	// on the server, and an operator reading the output has no other way to
	// learn that. See stokaro/ptah#1267.
	rolescope.ReportUndescribed(stderr, conn.Info().Dialect, schema)

	// A table the read found and left out is in no statement printed below,
	// so without the note the output reads as a database without it.
	unreadtables.Report(stderr, schema)
	// So is a view the read holds no definition of. The read only reports,
	// so it notes the view where every conversion of the read refuses it.
	schema = unreadviews.Reported(stderr, schema)

	// A role holding a principal whose privileges the read did not read in
	// full holds privileges no statement printed below states.
	unreadroles.Report(stderr, schema)
	// No statement printed below creates a login, so none grants to one.
	logingrants.Report(stderr, schema)

	// An object of a kind Ptah does not model is in no statement printed below
	// either.
	unmodelednote.Report(cmd.Context(), stderr, "the database", schema)

	// A ClickHouse row policy whose table is gone has no statement a schema
	// can declare it with; the warning names the one that drops it.
	schema, err = chpolicyexport.Without(cmd.Context(), stderr, schema)
	if err != nil {
		return err
	}

	// A SQLite virtual table whose module this build cannot load leaves that
	// module's own storage described as ordinary tables, and the statements
	// printed below are what an operator would replay. See stokaro/ptah#1028.
	sqlitevirtual.ReportUnclassified(stderr, schema)

	// A TimescaleDB hypertable is described as an ordinary table and a
	// continuous aggregate is not described at all, so the statements printed
	// below are correct and incomplete. See stokaro/ptah#1026.
	timescale.ReportUndescribed(stderr, schema)

	// A default privilege set without IN SCHEMA or FOR ALL ROLES is not
	// described, and applying the statements below elsewhere leaves it behind.
	// See stokaro/ptah#3737 and stokaro/ptah#3770.
	defaultprivnote.ReportUndescribed(stderr, schema)

	// A CockroachDB key or index built USING HASH is described without the
	// sharding, which no schema source can declare. See stokaro/ptah#3771.
	hashshard.ReportUndescribed(stderr, schema)
	// The definition of an invalid index does not say that the server does not
	// use it.
	invalidindex.ReportDescribed(stderr, schema)

	// Format and display the schema
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return err
	}
	dbsch, err := dbschematogo.ConvertDBSchemaToGoSchema(cmd.Context(), schema, conn.Info().Dialect, runtime)
	if err != nil {
		return fmt.Errorf("error converting schema: %w", err)
	}
	// The SQL is printed and run later, on a session nobody knows yet, so it
	// is written for the default sql_mode; see [backslashmode.ForLater].
	info := conn.Info()
	rendered, err := renderer.RenderSchema(cmd.Context(), runtime, renderer.SchemaRequest{
		Target: info.Dialect, Schema: dbsch, Capabilities: backslashmode.ForLater(info.Capabilities), Identifiers: info.IdentifierSemantics,
		DatabasePath: schema.DatabasePath,
	})
	if err != nil {
		return fmt.Errorf("error rendering schema: %w", err)
	}
	// A SQL Server statement ends its batch with GO, or a trigger or routine
	// takes the statements printed after it into its body; see
	// [sqlscript.BatchEnd].
	script := make([]string, 0, len(rendered.Statements))
	for _, statement := range rendered.Statements {
		script = append(script, sqlscript.WithBatchEnd(info.Dialect, statement))
	}
	fmt.Fprintln(cmd.OutOrStdout(), strings.Join(script, "\n\n"))

	return nil
}
