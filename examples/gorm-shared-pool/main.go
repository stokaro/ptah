// Command gorm-shared-pool runs embedded Ptah migrations through the
// connection pool GORM already opened, then goes on querying through GORM.
//
// It reads the PostgreSQL address from DATABASE_URL, migrates twice to show
// that a second run finds nothing pending, and counts the rows the migrations
// wrote with a GORM query on the same pool.
package main

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io"
	"io/fs"
	"os"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Note is the row the migrations create and fill.
type Note struct {
	ID   int64
	Body string
}

func main() {
	if err := run(context.Background(), os.Getenv("DATABASE_URL"), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "gorm-shared-pool:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, address string, out io.Writer) error {
	if address == "" {
		return fmt.Errorf("set DATABASE_URL to a PostgreSQL address")
	}
	// GORM's PostgreSQL driver opens its pool through pgx, the driver Ptah
	// reads PostgreSQL with, so Ptah accepts the pool.
	db, err := gorm.Open(postgres.Open(address), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return fmt.Errorf("open GORM: %w", err)
	}
	pool, err := db.DB()
	if err != nil {
		return fmt.Errorf("read GORM's pool: %w", err)
	}
	defer pool.Close()
	// A migration run holds up to three of the pool's connections at once.
	pool.SetMaxOpenConns(10)

	for _, label := range []string{"first run", "second run"} {
		applied, err := migrate(ctx, pool)
		if err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		fmt.Fprintf(out, "%s: %d migrations applied\n", label, applied)
	}

	var notes int64
	if err := db.WithContext(ctx).Model(&Note{}).Count(&notes).Error; err != nil {
		return fmt.Errorf("query through GORM: %w", err)
	}
	fmt.Fprintf(out, "rows in notes, read through GORM: %d\n", notes)
	return nil
}

// migrate applies the pending embedded migrations through pool and reports
// how many there were. Closing the connection leaves the pool open.
func migrate(ctx context.Context, pool *sql.DB) (int, error) {
	conn, err := dbschema.ConnectWithPool(ctx, pool, "postgres")
	if err != nil {
		return 0, err
	}
	defer dbschema.CloseAndWarn(conn)

	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return 0, err
	}
	m, err := migrator.NewFSMigrator(conn, migrations)
	if err != nil {
		return 0, err
	}
	pending, err := m.GetPendingMigrations(ctx)
	if err != nil {
		return 0, err
	}
	if err := m.MigrateUp(ctx); err != nil {
		return 0, err
	}
	return len(pending), nil
}
