// Package dropall implements "ptah db drop-all", the destructive command that
// drops all tables and enums from the target database.
package dropall

import (
	"bufio"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/schemaclean"
)

const (
	dbURLFlag       = "db-url"
	dryRunFlag      = "dry-run"
	autoApproveFlag = "auto-approve"
)

type options struct {
	dbURL          string
	dryRun         bool
	autoApprove    bool
	connectTimeout string
}

func NewDropAllCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "drop-all",
		Short: "Drop supported objects in the cleanup scope (VERY DANGEROUS!)",
		Long: `Drop supported objects, including objects created outside Ptah.

🚨 EXTREME WARNING: this cannot be undone, and ALL DATA WILL BE LOST.

PostgreSQL cleans only the connected schema (public by default).
The plan names that schema and the other user schemas it leaves alone.
Which kinds go depends on the
dialect: tables everywhere, and views, materialized views, enums, types,
functions, sequences and foreign keys where that dialect's writer removes them.
SQLite keeps Ptah's revision table. Everything else in the database goes, so
"ptah migrations status" afterwards still reports the old version and
"ptah migrations up" finds nothing pending against an emptied database. Use
"ptah migrations baseline" to put the recorded history back in step.

A MySQL or MariaDB URL that names no database is the whole server: every user
database is dropped with everything in it, and the server's own databases,
such as mysql and sys, are kept. That scope is refused, dry run included,
unless PTAH_ALLOW_SERVER_CLEAN=1 is set; the refusal lists the databases.

A database an executable provider serves is cleaned by the provider, which
lists what its cleanup removes and removes all of it or nothing. The plan is
that list, each object under the provider's name for its kind. A provider that
offers no database cleanup is refused, and so is a database that holds an
object the provider cannot remove.

Run --dry-run first. It connects, lists the objects that would be dropped,
and changes nothing.

Without --dry-run the command asks for two confirmations before it proceeds.
--auto-approve skips both, and it is the one flag here with no PTAH_* variable,
so no environment can turn the prompts off by accident.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return dropAllCommand(cmd, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)

	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.BoolVar(&opts.dryRun, dryRunFlag, false, "Show what would be executed without making actual changes")
	flags.BoolVar(&opts.autoApprove, autoApproveFlag, false, "Skip interactive approval for destructive cleanup")
	// Not bound to a PTAH_* variable, unlike every other flag here: a variable
	// that skips the confirmation on a verb that drops every object in a
	// database is one an environment could set by accident. See the same
	// decision on `schema apply` (stokaro/ptah#852).
	if err := cmdflags.DisableEnvBinding(flags, autoApproveFlag); err != nil {
		panic(err)
	}
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
}

//nolint:gocyclo // Keep confirmation, dry run and execution on one resolved target.
func dropAllCommand(cmd *cobra.Command, opts *options) error {
	// Before every early return: a malformed value is refused on every run,
	// not only on one that reaches a whole server.
	serverClean, err := schemaclean.ResolveServerCleanPolicy()
	if err != nil {
		return err
	}
	if opts.dbURL == "" {
		return fmt.Errorf("database URL is required")
	}

	out := cmd.OutOrStdout()
	if opts.dryRun {
		fmt.Fprintf(out, "[DRY RUN] Would drop ALL tables and enums from database %s\n", dburldisplay.Format(opts.dbURL))
		fmt.Fprintln(out, "=== DRY RUN: DROP ALL TABLES FROM DATABASE ===")
	} else {
		fmt.Fprintf(out, "Dropping ALL tables and enums from database %s\n", dburldisplay.Format(opts.dbURL))
		fmt.Fprintln(out, "=== DROP ALL TABLES FROM DATABASE ===")
	}
	fmt.Fprintln(out)

	// 1. Connect to database
	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return err
	}

	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	conn, err := dbschema.ConnectToServer(connectCtx, opts.dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	fmt.Fprintf(out, "Connected to %s database successfully!\n", conn.Info().Dialect)
	if schemaclean.IsServer(conn) {
		// The URL names no database, so the scope is the server: every user
		// database is dropped whole (stokaro/ptah#3789).
		fmt.Fprintln(out, "The URL names no database: every user database on the server is dropped.")
	}
	fmt.Fprintln(out)

	if err := schemaclean.ValidateFullCleanup(cmd.Context(), conn); err != nil {
		return err
	}
	plan, err := schemaclean.Inspect(cmd.Context(), conn)
	if err != nil {
		return err
	}
	if err := serverClean.Refuse(conn.Info(), plan); err != nil {
		return err
	}
	// The changes print in the order the drops run, so a dry run shows a
	// dependent before what it depends on.
	scope, err := schemaclean.ScopeDescription(cmd.Context(), conn)
	if err != nil {
		return err
	}
	if scope != "" {
		fmt.Fprintln(out, scope)
	}
	fmt.Fprintf(out, "Planned cleanup changes: %d\n", len(plan.Changes))
	for _, change := range plan.ExecutionChanges() {
		fmt.Fprintf(out, "- %s\n", change.Summary())
	}
	fmt.Fprintln(out)

	// 2. Show extreme warning and ask for confirmation (skip confirmation in dry run or auto-approve mode)
	switch {
	case opts.dryRun:
		fmt.Fprintln(out, "[DRY RUN] This would permanently delete the supported objects in this cleanup scope!")
		fmt.Fprintln(out, "[DRY RUN] This would delete EVERYTHING in this cleanup scope, including objects Ptah did not create!")
		fmt.Fprintln(out, "[DRY RUN] This would result in ALL DATA BEING LOST!")
		fmt.Fprintln(out)
	case opts.autoApprove:
		fmt.Fprintln(out, "Auto-approval enabled; skipping interactive confirmation.")
		fmt.Fprintln(out)
	default:
		reader := bufio.NewReader(cmd.InOrStdin())
		fmt.Fprintln(out, "EXTREME WARNING: This operation will permanently delete the supported objects in this cleanup scope!")
		fmt.Fprintln(out, "This will delete EVERYTHING in this cleanup scope, including objects Ptah did not create!")
		fmt.Fprintln(out, "This action cannot be undone!")
		fmt.Fprintln(out, "ALL DATA WILL BE LOST!")
		fmt.Fprintln(out)
		fmt.Fprint(out, "Type 'DELETE EVERYTHING' to confirm this destructive operation: ")

		confirmation, err := readLine(reader)
		if err != nil {
			return fmt.Errorf("error reading input: %w", err)
		}

		if confirmation != "DELETE EVERYTHING" {
			fmt.Fprintln(out, "Operation canceled.")
			return nil
		}

		fmt.Fprintln(out)
		fmt.Fprint(out, "Last chance! Type 'YES I AM SURE' to proceed: ")
		confirmation, err = readLine(reader)
		if err != nil {
			return fmt.Errorf("error reading input: %w", err)
		}

		if confirmation != "YES I AM SURE" {
			fmt.Fprintln(out, "Operation canceled.")
			return nil
		}
	}

	// 3. Drop all tables and enums
	if opts.dryRun {
		fmt.Fprintf(out, "[DRY RUN] Would drop %d supported schema objects from database...\n", len(plan.Changes))
	} else {
		fmt.Fprintf(out, "Dropping %d supported schema objects from database...\n", len(plan.Changes))
	}
	_, err = schemaclean.Execute(cmd.Context(), conn, schemaclean.Options{DryRun: opts.dryRun})
	if err != nil {
		return fmt.Errorf("error dropping all tables: %w", err)
	}

	if opts.dryRun {
		fmt.Fprintln(out, "[DRY RUN] Drop all operations completed successfully!")
		fmt.Fprintln(out, "[DRY RUN] The cleanup scope would be empty for supported object types.")
	} else {
		fmt.Fprintln(out, "All tables and enums dropped successfully!")
		if scope == "" {
			fmt.Fprintln(out, "Database is now empty for supported cleanup object types.")
		} else {
			fmt.Fprintln(out, scope)
		}
	}
	return nil
}

// readLine reads a complete line from stdin, including spaces
func readLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	// Remove the trailing newline
	return strings.TrimSpace(line), nil
}
