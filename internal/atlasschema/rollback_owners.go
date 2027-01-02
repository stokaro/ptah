package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// RollbackOwnerHook returns the hook of a rollback through the down files of
// mig that asks the server about the owners the selected files name, before
// the first of their statements runs; see [RefuseRollbackOwners].
func RollbackOwnerHook(mig *migrator.Migrator, conn *dbschema.DatabaseConnection) migrator.PreMigrationHook {
	return func(ctx context.Context, plan migrator.MigrationPlan) error {
		if plan.Direction != migrator.MigrationDirectionDown || conn == nil {
			return nil
		}
		bodies := make(map[int64]string)
		for _, migration := range mig.MigrationProvider().Migrations() {
			bodies[migration.Version] = migration.DownSQL
		}
		info := conn.Info()
		var statements []string
		for _, version := range plan.Versions {
			body := sqlutil.StripCommentsForDialect(bodies[version], info.Dialect)
			statements = append(statements, sqlutil.SplitStatementsWithCommentsForSession(body, info.Dialect, info.Capabilities)...)
		}
		return RefuseRollbackOwners(ctx, conn, statements)
	}
}

// RefuseRollbackOwners refuses statements, a rollback about to run on conn,
// when one gives an object back to a role the server does not hold, or to one
// the connection may not give it to. The migration that removed a view needed
// no right on its owner, since the owner of the schema may drop it, and the
// server refuses the statement only after the ones before it ran. The error is
// the one an apply gives for a rebuild ([OwnerTransferError],
// [OwnerSchemaError] and [MissingOwnerRoleError]).
//
// A down file can hold what a person wrote. Behind a statement that may change
// memberships in a way the reader does not read, such as a DO block, the server
// decides as the statement runs.
func RefuseRollbackOwners(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) error {
	err := refuseOwners(ctx, conn, rollbackOwners(conn.Info().Dialect, statements))
	if err == nil {
		return nil
	}
	if transfer, ok := errors.AsType[*OwnerTransferError](err); ok {
		transfer.Rollback = true
	}
	if schema, ok := errors.AsType[*OwnerSchemaError](err); ok {
		schema.Rollback = true
	}
	return fmt.Errorf("the rollback cannot give an object back to its owner: %w", err)
}

// rollbackOwners is [plannedOwners] without the statements the server decides
// about; see [RefuseRollbackOwners].
func rollbackOwners(dialect string, statements []string) []plannedOwner {
	return slices.DeleteFunc(plannedOwners(dialect, statements), func(owner plannedOwner) bool { return owner.opaque })
}
