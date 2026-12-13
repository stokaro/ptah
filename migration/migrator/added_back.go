package migrator

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/dbschema"
	"ptah.run/internal/migratorext"
)

// AddedBackConstraint is a constraint a migration drops and adds back, which
// a caller let through without review because the file restores it, such as
// the drop a planner writes around a column type change. Schema and Table are
// the table the constraint is on before the migration runs, and Name its
// name, as the catalog spells them. GeneratedName marks a constraint whose
// name the server chose: the add-back gets a new one, so the migrator finds
// the constraint again by its definition.
type AddedBackConstraint struct {
	Schema        string
	Table         string
	Name          string
	GeneratedName bool
}

// AddedBackLostError reports a migration the migrator rolled back because a
// constraint it drops and adds back ([MigrateUpOptions.AddedBack]) was not,
// after the migration's statements, on the table it was dropped from with the
// definition it had. Origin is that table as schema.table after the
// statements, empty where it was gone, Changed reports that Origin held a
// constraint of the name with another definition, and Landed names the other
// tables that held a constraint of the name.
type AddedBackLostError struct {
	Version    int64
	Constraint AddedBackConstraint
	Origin     string
	Changed    bool
	Landed     []string
}

// Error implements error.
func (e *AddedBackLostError) Error() string {
	dropped := e.Constraint.Schema + "." + e.Constraint.Table
	var where []string
	switch {
	case e.Origin == "":
		where = append(where, "the table it was dropped from is gone")
	case e.Changed:
		where = append(where, e.Origin+" holds "+e.Constraint.Name+" with another definition")
	case e.Origin != dropped:
		where = append(where, "the table it was dropped from is now "+e.Origin+" and does not hold it")
	default:
		where = append(where, e.Origin+" does not hold it")
	}
	if len(e.Landed) > 0 {
		where = append(where, e.Constraint.Name+" is on "+strings.Join(e.Landed, ", "))
	}
	return fmt.Sprintf(
		"migration %d drops constraint %s on %s and adds it back, but after its statements %s; the migration was rolled back; rerun with --allow-destructive after review",
		e.Version, e.Constraint.Name, dropped, strings.Join(where, ", and "),
	)
}

// addedBackContextKey carries the constraints each version of an up run
// drops and adds back, by version.
type addedBackContextKey struct{}

func withAddedBack(ctx context.Context, byVersion map[int64][]AddedBackConstraint) context.Context {
	if len(byVersion) == 0 {
		return ctx
	}
	return context.WithValue(ctx, addedBackContextKey{}, byVersion)
}

func addedBackOf(ctx context.Context, migration *Migration) []AddedBackConstraint {
	byVersion, _ := ctx.Value(addedBackContextKey{}).(map[int64][]AddedBackConstraint)
	return byVersion[migration.Version]
}

// admitAddedBack asks opts which constraints each migration drops and adds
// back, and refuses the run before anything executes where one of them could
// not be verified: an engine whose ALTER TABLE may run code a user wrote
// lets the drop through only where the migrator reads the constraint again
// inside a transaction that rolls DDL back ([migratorext.AddedBackGuard]).
// It returns ctx carrying what it read.
func (m *Migrator) admitAddedBack(
	ctx context.Context,
	opts MigrateUpOptions,
	migrations []*Migration,
) (context.Context, error) {
	if opts.AddedBack == nil {
		return ctx, nil
	}
	byVersion := make(map[int64][]AddedBackConstraint)
	for _, migration := range migrations {
		constraints := opts.AddedBack(migration.Version)
		if len(constraints) == 0 {
			continue
		}
		mode, err := m.resolveUpMigrationTxMode(migration)
		if err != nil {
			return ctx, err
		}
		if err := m.refuseUnverifiedAddBack(migration, constraints, mode); err != nil {
			return ctx, err
		}
		byVersion[migration.Version] = constraints
	}
	return withAddedBack(ctx, byVersion), nil
}

// refuseUnverifiedAddBack refuses constraints, which migration drops and adds
// back in mode, where the add-back cannot be verified before the migration
// commits.
func (m *Migrator) refuseUnverifiedAddBack(migration *Migration, constraints []AddedBackConstraint, mode MigrationTxMode) error {
	services := m.services()
	if len(constraints) == 0 || services.AlterRunsNoUserCode {
		return nil
	}
	if services.AddedBack != nil && m.conn != nil && m.conn.Info().Capabilities.Has(capability.TransactionalDDL) &&
		mode != MigrationTxModeNone {
		return nil
	}
	first := constraints[0]
	return fmt.Errorf(
		"migration %d drops constraint %s on %s.%s and adds it back; a statement between them may run code that moves "+
			"the add-back to another table, and Ptah verifies the add-back only inside a transaction that rolls DDL back, "+
			"which this migration does not run in on %s; rerun with --allow-destructive after review",
		m.versionText(migration.Version), first.Name, first.Schema, first.Table, cmp.Or(m.connectionDialect(), "this engine"),
	)
}

// addedBackCheck is what the migrator read, before a migration's body ran,
// about the constraints the migration drops and adds back.
type addedBackCheck struct {
	version int64
	guard   migratorext.AddedBackGuard
	states  []migratorext.AddedBackState
}

// readAddedBack reads, on conn inside the migration's transaction and before
// its body runs, the constraints migration drops and adds back. A dry run
// reads nothing, since its body changes nothing.
func (m *Migrator) readAddedBack(ctx context.Context, conn *dbschema.DatabaseConnection, migration *Migration) (addedBackCheck, error) {
	constraints := addedBackOf(ctx, migration)
	services := m.services()
	if len(constraints) == 0 || services.AlterRunsNoUserCode || conn == nil || conn.Writer().IsDryRun() {
		return addedBackCheck{}, nil
	}
	if err := m.refuseUnverifiedAddBack(migration, constraints, MigrationTxModeFile); err != nil {
		return addedBackCheck{}, err
	}
	refs := make([]migratorext.AddedBackRef, 0, len(constraints))
	for _, constraint := range constraints {
		refs = append(refs, migratorext.AddedBackRef(constraint))
	}
	states, err := services.AddedBack.Before(ctx, indexQueryer(conn), refs)
	if err != nil {
		return addedBackCheck{}, fmt.Errorf("failed to read the constraints migration %d drops and adds back: %w", m.versionText(migration.Version), err)
	}
	return addedBackCheck{version: migration.Version, guard: services.AddedBack, states: states}, nil
}

// verify reads each constraint again after the body, on the same session and
// in the same transaction, and fails where one is not on the table object it
// was read on with the definition it had.
func (c addedBackCheck) verify(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	for _, state := range c.states {
		outcome, err := c.guard.After(ctx, indexQueryer(conn), state)
		if err != nil {
			return err
		}
		if !outcome.Kept {
			return &AddedBackLostError{
				Version: c.version, Constraint: AddedBackConstraint(state.Ref),
				Origin: outcome.Origin, Changed: outcome.Changed, Landed: outcome.Landed,
			}
		}
	}
	return nil
}

// refuseAddedBackOutsideATransaction refuses a migration that drops and adds
// back a constraint the migrator would have to verify, when the migration
// runs outside a transaction after all, as a body replayed without one does.
func (m *Migrator) refuseAddedBackOutsideATransaction(ctx context.Context, migration *Migration) error {
	return m.refuseUnverifiedAddBack(migration, addedBackOf(ctx, migration), MigrationTxModeNone)
}
