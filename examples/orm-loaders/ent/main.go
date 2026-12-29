// Command ent writes SQLite DDL for the Ent package in ./schema.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"entgo.io/ent/dialect/sql/schema"
	"entgo.io/ent/entc"
	"entgo.io/ent/entc/gen"
	// Register the SQLite driver for the private in-memory database.
	_ "modernc.org/sqlite"
)

func main() {
	if err := writeSchema(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func writeSchema(ctx context.Context, out io.Writer) (err error) {
	graph, err := entc.LoadGraph("./schema", &gen.Config{})
	if err != nil {
		return err
	}
	tables, err := graph.Tables()
	if err != nil {
		return err
	}
	db, err := sql.Open("sqlite", "file:ent?mode=memory&_pragma=foreign_keys(1)")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	db.SetMaxOpenConns(1)
	migration, err := schema.NewMigrate(entsql.OpenDB(dialect.SQLite, db))
	if err != nil {
		return err
	}
	if err = migration.Create(ctx, tables...); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `SELECT sql FROM sqlite_schema
 WHERE type IN ('table', 'index') AND sql IS NOT NULL AND name NOT GLOB 'sqlite_*'
 ORDER BY type DESC, name`)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var ddl string
		if err = rows.Scan(&ddl); err != nil {
			return err
		}
		if _, err = fmt.Fprintln(out, ddl+";"); err != nil {
			return err
		}
	}
	return rows.Err()
}
