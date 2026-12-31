// Command example demonstrates embedding ptah.run/migration/generator
// in a standalone program: it compares annotated Go entities against a live
// database, publishes the migration pair, and prints what was written. The
// package's testable examples are the reference for the API contracts; this
// program shows the same call wired to command-line arguments.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
)

func main() {
	err := run(context.Background(), os.Stdout, os.Args[1:])
	if err == nil {
		return
	}
	if !errors.Is(err, errUsage) {
		fmt.Fprintln(os.Stderr, "error:", err)
	}
	os.Exit(1)
}

// errUsage reports a call without the required arguments, which run has
// answered with the usage text.
var errUsage = errors.New("missing arguments")

// run generates the migration and writes the report to out.
//
// It never writes the database URL. A URL can carry a password in the user
// information, in a query parameter or in a driver address that no URL parser
// reads, so leaving the whole value out is the one rule that hides it in all of
// them. The suggested commands read it from an environment variable instead.
func run(ctx context.Context, out io.Writer, args []string) error {
	if len(args) < 3 {
		fmt.Fprintln(out, "Usage: go run main.go <entities_dir> <database_url> <output_dir> [migration_name]")
		fmt.Fprintln(out, "")
		fmt.Fprintln(out, "Examples:")
		fmt.Fprintln(out, "  go run main.go ./entities sqlite:///path/to/app.db ./migrations")
		fmt.Fprintln(out, "  go run main.go ./entities postgres://user:pass@localhost/db ./migrations add_users_table")
		fmt.Fprintln(out, "")
		fmt.Fprintln(out, "The database URL takes any scheme dbschema.ConnectToDatabase accepts,")
		fmt.Fprintln(out, "for example sqlite://, postgres://, mysql://, or mariadb://.")
		return errUsage
	}

	entitiesDir, databaseURL, outputDir := args[0], args[1], args[2]

	migrationName := "migration" // default
	if len(args) > 3 {
		migrationName = args[3]
	}

	runtime, err := builtin.New()
	if err != nil {
		return fmt.Errorf("select schema services: %w", err)
	}
	opts := generator.GenerateMigrationOptions{
		Runtime:       runtime,
		GoEntitiesDir: entitiesDir,
		DatabaseURL:   databaseURL,
		MigrationName: migrationName,
		OutputDir:     outputDir,
	}

	fmt.Fprintf(out, "Generating migration...\n")
	fmt.Fprintf(out, "  Entities directory: %s\n", entitiesDir)
	fmt.Fprintf(out, "  Output directory: %s\n", outputDir)
	fmt.Fprintf(out, "  Migration name: %s\n", migrationName)
	fmt.Fprintln(out)

	// Bound database access, planning, lock acquisition, and publication.
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	files, err := generator.GenerateMigration(ctx, opts)
	if err != nil {
		return fmt.Errorf("generate migration: %w", err)
	}

	// Nil files with a nil error means the comparison found no changes.
	if files == nil {
		fmt.Fprintln(out, "No schema changes detected - no migration needed.")
		fmt.Fprintln(out, "The database schema is already in sync with your Go entities.")
		return nil
	}

	fmt.Fprintln(out, "Migration generated successfully.")
	for _, pair := range files.Files {
		fmt.Fprintf(out, "  Version: %d\n", pair.Version)
		fmt.Fprintf(out, "  UP file:   %s\n", pair.UpFile)
		fmt.Fprintf(out, "  DOWN file: %s\n", pair.DownFile)
		if pair.ReportFile != "" {
			fmt.Fprintf(out, "  Report:    %s\n", pair.ReportFile)
		}
		if pair.NoTransaction {
			fmt.Fprintln(out, "  Transaction: disabled")
		}
	}
	fmt.Fprintln(out)

	for _, pair := range files.Files {
		fmt.Fprintf(out, "=== UP MIGRATION %d ===\n", pair.Version)
		upContent, err := os.ReadFile(pair.UpFile)
		if err != nil {
			log.Printf("Warning: Could not read UP migration file: %v", err)
		} else {
			fmt.Fprintln(out, string(upContent))
		}

		fmt.Fprintf(out, "=== DOWN MIGRATION %d ===\n", pair.Version)
		downContent, err := os.ReadFile(pair.DownFile)
		if err != nil {
			log.Printf("Warning: Could not read DOWN migration file: %v", err)
		} else {
			fmt.Fprintln(out, string(downContent))
		}
	}

	fmt.Fprintln(out, "Review the generated SQL carefully before applying the migration.")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "The commands below read the database URL from DATABASE_URL.")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "To apply the migration:")
	fmt.Fprintf(out, "  ptah migrations up --db-url \"$DATABASE_URL\" --migrations-dir %s\n", outputDir)
	fmt.Fprintln(out)
	fmt.Fprintln(out, "To roll back the migration:")
	fmt.Fprintf(out, "  ptah migrations down --db-url \"$DATABASE_URL\" --migrations-dir %s --target <previous_version>\n", outputDir)
	return nil
}
