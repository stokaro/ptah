package chrender

import (
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/clickhouse/chast"
)

func validateViewSecurity(ctx renderer.ExtensionContext, op *chast.ModifyViewSecurity) error {
	if ctx.Target != platform.ClickHouse {
		return fmt.Errorf("%w: ClickHouse MODIFY SQL SECURITY operation on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	return op.Validate()
}

// renderViewSecurity changes whose rights a view runs with in place, which
// keeps the rows a materialized view holds.
func renderViewSecurity(ctx renderer.ExtensionContext, op *chast.ModifyViewSecurity) ([]string, error) {
	return []string{fmt.Sprintf("ALTER TABLE %s MODIFY %s;", quoteTable(ctx.Parent.Name), op.Security.Clause())}, nil
}

func validateViewSecurityProbe(ctx renderer.ExtensionContext, op *chast.ProbeViewSecurity) error {
	if ctx.Target != platform.ClickHouse {
		return fmt.Errorf("%w: ClickHouse view security probe on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	return op.Validate()
}

// renderViewSecurityProbe creates the probe view and drops it. IF NOT EXISTS
// lets a plan pass where an interrupted one left the view behind, and the drop
// then removes it. EMPTY stands ahead of the clause, the one place where 24.10
// reads it: without the word the first refresh starts at once, and dropping the
// view while it runs leaves the server's transient table behind.
func renderViewSecurityProbe(_ renderer.ExtensionContext, op *chast.ProbeViewSecurity) ([]string, error) {
	name := quoteName(chast.ProbeViewSecurityName)
	if op.Database != "" {
		name = quoteName(op.Database) + "." + name
	}
	create := fmt.Sprintf("CREATE VIEW IF NOT EXISTS %s %s AS SELECT 1 AS probe;", name, op.Security.Clause())
	if op.RefreshEngine != "" {
		create = fmt.Sprintf("CREATE MATERIALIZED VIEW IF NOT EXISTS %s REFRESH EVERY 1 YEAR ENGINE = %s ORDER BY tuple() EMPTY %s AS SELECT 1 AS probe;",
			name, op.RefreshEngine, op.Security.Clause())
	}
	return []string{create, fmt.Sprintf("DROP VIEW IF EXISTS %s;", name)}, nil
}
