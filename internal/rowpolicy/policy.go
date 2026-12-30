// Package rowpolicy selects the tables and writes of a schema apply.
package rowpolicy

import (
	"context"
	"fmt"
	"path"
	"strings"

	"ptah.run/core/schemamodel"
)

// Policy applies to declarations in the selected schema sources.
type Policy struct {
	Mode    string
	MaxRows int
	Include []string
}

// Validate checks an explicit declaration. Atlas requires max_rows for SYNC.
func (p Policy) Validate() error {
	switch p.Mode {
	case "INSERT", "UPSERT":
	case "SYNC":
		if p.MaxRows <= 0 {
			return fmt.Errorf("SYNC requires a positive max_rows")
		}
	default:
		return fmt.Errorf("data mode must be INSERT, UPSERT or SYNC")
	}
	if p.MaxRows < 0 {
		return fmt.Errorf("max_rows must be positive")
	}
	for _, pattern := range p.Include {
		if _, err := path.Match(pattern, ""); err != nil || strings.TrimSpace(pattern) == "" {
			return fmt.Errorf("invalid data include pattern %q", pattern)
		}
	}
	return nil
}

type contextKey struct{}

// With marks schema apply reads, where literal INSERT statements describe
// desired rows. Other SQL readers can consume migration scripts as DDL.
func With(ctx context.Context, p Policy) context.Context {
	return context.WithValue(ctx, contextKey{}, p)
}

// Enabled reports whether SQL files should supply rows.
func Enabled(ctx context.Context) bool { _, ok := ctx.Value(contextKey{}).(Policy); return ok }

// Select applies an environment policy after schema placement. Excluding a
// table drops its declaration entirely. Treating it as empty would erase it.
func Select(ctx context.Context, decl schemamodel.ManagedData, defaultSchema string) (schemamodel.ManagedData, bool) {
	p, _ := ctx.Value(contextKey{}).(Policy)
	if p.Mode == "" {
		return decl, true
	}
	decl.Mode, decl.MaxRows = p.Mode, p.MaxRows
	if p.Include == nil {
		return decl, true
	}
	schema := decl.Schema
	if schema == "" {
		schema = defaultSchema
	}
	for _, pattern := range p.Include {
		table := decl.Table
		if strings.Contains(pattern, ".") {
			table = schemamodel.QualifyTableName(schema, table)
		}
		if ok, _ := path.Match(pattern, table); ok {
			return decl, true
		}
	}
	return decl, false
}
