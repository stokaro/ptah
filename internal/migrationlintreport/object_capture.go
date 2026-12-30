package migrationlintreport

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemaselection"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrator"
)

// The replay callback precedes each migration. Its state closes the previous
// selected version and can also open the next one. The final callback closes
// the last version, even when it has no successor.
type objectCapture struct {
	paths   map[string]string
	changes map[string]lint.DatabaseChange
	schemas []string
	pending string
	before  *catalog.Database
}

func newObjectCapture(analysis lint.Analysis, url string, changes map[string]lint.DatabaseChange) *objectCapture {
	if changes == nil {
		return nil
	}
	c := &objectCapture{changes: changes, paths: make(map[string]string)}
	if scope := schemaselection.FromURL(url).Scope; scope != "" {
		c.schemas = []string{scope}
	}
	for _, file := range analysis.SelectedFiles() {
		if file.IsUp && !file.Ignored {
			c.paths[lintRevisionVersionKey(file)] = file.Path
		}
	}
	return c
}

func (c *objectCapture) versionObserver() func(context.Context, *migrator.Migration, *dbschema.DatabaseConnection) error {
	if c == nil {
		return nil
	}
	return func(ctx context.Context, migration *migrator.Migration, conn *dbschema.DatabaseConnection) error {
		if migration == nil {
			return nil
		}
		return c.observe(ctx, conn, c.paths[migration.RevisionVersion()])
	}
}

func (c *objectCapture) replayedObserver(ctx context.Context) func(*dbschema.DatabaseConnection) error {
	if c == nil {
		return nil
	}
	return func(conn *dbschema.DatabaseConnection) error { return c.observe(ctx, conn, "") }
}

func (c *objectCapture) observe(ctx context.Context, conn *dbschema.DatabaseConnection, next string) error {
	if next == "" && c.pending == "" {
		return nil
	}
	schema, err := dbschema.ReadSchemaWithSchemasContext(readscope.Report(ctx), conn, c.schemas)
	if err != nil {
		return fmt.Errorf("inspect schema for object rules: %w", err)
	}
	if c.pending != "" {
		c.changes[c.pending] = lint.CompareObjects(c.before, schema)
	}
	c.pending, c.before = next, schema
	return nil
}

func (c *objectCapture) complete() error {
	if c != nil && len(c.paths) != len(c.changes) {
		return fmt.Errorf("schema object rules ran for %d of %d selected migrations", len(c.changes), len(c.paths))
	}
	return nil
}
