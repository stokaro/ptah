// Package seed implements "ptah seed", which applies environment-scoped SQL
// seed files to a live database.
package seed

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/providercommand"
	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/seeder"
)

// NewSeedCommand returns the seed command.
func NewSeedCommand() *cobra.Command {
	var dbURL string
	var seedsDir string
	var env string
	var protectedEnvs []string
	var protectedTables []string
	var force bool
	var idempotent bool
	var allowProd bool
	var verbose bool
	var connectTimeoutRaw string

	cmd := &cobra.Command{
		Use:          "seed",
		Short:        "Apply environment-scoped SQL seed files",
		SilenceUsage: true,
		Long: `Apply SQL seed files from a seeds directory.

Seed files use the NNN_description.env.sql naming convention. Files matching
the requested --env and files ending in .all.sql are applied in version order.
Successful seeds are recorded in schema_seeds together with a checksum of the
file, so re-running the command is a no-op unless --force is set.

Editing an applied seed file is refused: the recorded checksum no longer matches
the file. Add a new seed file with the change, or pass --force to re-apply the
edited one.

With --provider-config, an executable provider runs each file through its seed
service and records it in a ledger of its own instead of schema_seeds.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// A string array flag replaces its defaults on the first input.
			// The CLI can add protected environments. Only --allow-prod bypasses them.
			environments := protectedEnvs
			if cmd.Flags().Changed("protected-env") {
				environments = append(seeder.DefaultProtectedEnvs(), protectedEnvs...)
			}
			return runSeed(cmd.Context(), runOptions{
				dbURL:             dbURL,
				seedsDir:          seedsDir,
				env:               env,
				protectedEnvs:     environments,
				protectedTables:   protectedTables,
				force:             force,
				idempotent:        idempotent,
				allowProd:         allowProd,
				verbose:           verbose,
				connectTimeoutRaw: connectTimeoutRaw,
			})
		},
	}

	cmd.Flags().StringVar(&dbURL, "db-url", "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	cmd.Flags().StringVar(&seedsDir, "seeds-dir", "seeds", "Directory containing seed files")
	cmd.Flags().StringVar(&env, "env", "", "Seed environment to apply (required), for example dev, test, or prod")
	cmd.Flags().StringArrayVar(&protectedEnvs, "protected-env", seeder.DefaultProtectedEnvs(), "Environment name that requires --allow-prod; repeat to add more")
	cmd.Flags().StringArrayVar(&protectedTables, "protected-table", nil, "Existing target table name that requires --allow-prod; repeat to add more")
	dbcli.RefuseEmptyListEnv(cmd.Flags(), "protected-table", dbcli.OmittedProtectedTable)
	cmd.Flags().BoolVar(&force, "force", false, "Re-run seeds even when they are already recorded in schema_seeds, including a seed file edited since it was applied")
	cmd.Flags().BoolVar(&idempotent, "idempotent", false, "Treat duplicate-key conflicts as already-applied seed data, rolling the file back to a per-file savepoint (on YDB, which has none, rolling the whole file back)")
	cmd.Flags().BoolVar(&allowProd, "allow-prod", false, "Allow seeding a protected production-like environment")
	cmd.Flags().BoolVar(&verbose, "verbose", false, "Enable verbose output")
	cmd.Flags().StringVar(
		&connectTimeoutRaw,
		dbcli.ConnectTimeoutFlagName,
		dbcli.DefaultConnectTimeout.String(),
		"Maximum time to wait when establishing the initial database connection (for example 5s or 1m). Use 0 to disable the timeout.",
	)

	cmdutil.ConfigureCommand(cmd)
	// An executable provider runs the seed files of the engines it serves,
	// through its seed service and its own ledger.
	return providercommand.Configure(cmd, cmdutil.Fail)
}

type runOptions struct {
	dbURL             string
	seedsDir          string
	env               string
	protectedEnvs     []string
	protectedTables   []string
	force             bool
	idempotent        bool
	allowProd         bool
	verbose           bool
	connectTimeoutRaw string
}

func runSeed(ctx context.Context, opts runOptions) error {
	if opts.dbURL == "" {
		return fmt.Errorf("database URL is required")
	}
	if opts.seedsDir == "" {
		return fmt.Errorf("seeds directory is required")
	}

	seedOpts := seeder.Options{
		Env:             opts.env,
		ProtectedEnvs:   opts.protectedEnvs,
		ProtectedTables: opts.protectedTables,
		Force:           opts.force,
		Idempotent:      opts.idempotent,
		AllowProd:       opts.allowProd,
	}
	if err := seeder.ValidateOptions(seedOpts); err != nil {
		return err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeoutRaw)
	if err != nil {
		return err
	}

	if opts.verbose {
		fmt.Printf("Connecting to database: %s\n", dburldisplay.Format(opts.dbURL))
	}
	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	fmt.Println("=== SEED ===")
	fmt.Printf("Database: %s\n", dburldisplay.Format(opts.dbURL))
	fmt.Printf("Dialect: %s\n", conn.Info().Dialect)
	fmt.Printf("Seeds directory: %s\n", opts.seedsDir)
	fmt.Printf("Environment: %s\n", strings.TrimSpace(opts.env))
	if opts.force {
		fmt.Println("Force: true")
	}
	if opts.idempotent {
		fmt.Println("Idempotent: true")
	}
	fmt.Println()

	result, err := seeder.Apply(ctx, conn, os.DirFS(opts.seedsDir), seedOpts)
	if err != nil {
		return fmt.Errorf("error applying seeds: %w", err)
	}

	fmt.Printf("Matching seeds: %d\n", result.Total)
	fmt.Printf("Applied seeds: %d\n", len(result.Applied))
	fmt.Printf("Skipped seeds: %d\n", len(result.Skipped))
	if opts.verbose {
		for _, seed := range result.Applied {
			fmt.Printf("Applied: %s\n", seed.Path)
		}
		for _, seed := range result.Skipped {
			fmt.Printf("Skipped: %s\n", seed.Path)
		}
	}
	if len(result.Applied) == 0 {
		fmt.Println("Database seed data is already up to date.")
	} else {
		fmt.Println("Seeds completed successfully.")
	}
	return nil
}
