package atlasschema

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/core/renderer"
	"ptah.run/dbschema"
	"ptah.run/internal/roundingscan"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
)

// ApplyRendered takes a plan that has no saved comparison. Derive potential
// value loss from the actual execution units and the current column types.
// Execute repeats the check under the same locks as a CLI apply.
func ApplyRendered(ctx context.Context, conn *dbschema.DatabaseConnection, rendered planner.RenderedPlan, mode migrator.MigrationTxMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if conn == nil {
		return errors.New("schema apply execution requires a database connection")
	}
	info := conn.Info()
	if rendered.Dialect != info.Dialect {
		return fmt.Errorf("%w: plan dialect differs from the connection", renderer.ErrInvalidResult)
	}
	switch mode {
	case migrator.MigrationTxModeAll, migrator.MigrationTxModeFile, migrator.MigrationTxModeNone:
	default:
		return fmt.Errorf("invalid tx-mode %q", mode)
	}
	plan, err := CaptureApplyPlan(info, rendered)
	if err != nil {
		return err
	}
	statements := sqlUnitText(plan.units)
	if len(statements) > 0 && roundingscan.ReviewsStatements(info.Dialect) {
		current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, nil)
		if err != nil {
			return fmt.Errorf("read columns before schema apply: %w", err)
		}
		changes, err := roundingscan.FromStatements(info.Dialect, statements, heldColumns(current, info, ""), heldDomains(current, info))
		if err != nil {
			return err
		}
		plan.roundings, err = (roundingscan.Policy{}).Review(ctx, conn, changes)
		if err != nil {
			return err
		}
	}
	return plan.Execute(ctx, conn, mode)
}

// RolledBack recognizes a failed statement whose transaction restored the target.
func RolledBack(err error) bool {
	_, ok := errors.AsType[*rolledBackApplyError](err)
	return ok
}
