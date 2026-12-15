package migratorext

import (
	"context"
	"slices"
)

// AddedBackRef is a constraint a migration drops and adds back, spelled the
// way the engine's catalog stores it: the schema and the table it is on before
// the migration runs, and its name. GeneratedName marks a constraint whose
// name the server chose; the add-back gets a new one, so the constraint is
// found again by its definition rather than by its name.
type AddedBackRef struct {
	Schema        string
	Table         string
	Name          string
	GeneratedName bool
}

// AddedBackState is a constraint [AddedBackGuard.Before] read: the ref, the
// table object that holds it, in the engine's own identity (a PostgreSQL oid,
// a SQL Server object_id), and its definition as the server renders it,
// together with what decides whether it holds for the rows the table has.
type AddedBackState struct {
	Ref        AddedBackRef
	Table      string
	Definition string
	// Equivalent is the number of constraints with this definition read
	// on Table. A generated-name add-back must restore that count because
	// an existing equivalent constraint could otherwise stand in for it.
	Equivalent int
}

// AddedBackGuard reads, inside the transaction a migration runs in, where a
// constraint the migration drops and adds back is, before and after the body.
// The static reading of the file cannot prove that the statements between the
// drop and the add-back run no code a user wrote: a trigger, a CHECK that
// calls a function or a domain default can change how the add-back's table
// name resolves, or replace the table. So the migrator verifies the result
// before it commits, and rolls the migration back where the constraint did
// not come back to the same table with the same definition.
type AddedBackGuard interface {
	// Before reads each constraint ref names. A constraint that is not on
	// its table is an error: the drop the migration was let through for is
	// not the drop it runs.
	Before(ctx context.Context, q RowsQueryer, refs []AddedBackRef) ([]AddedBackState, error)
	// After reads state's constraint again after the body, on the same
	// session, and judges it with [JudgeAddedBack].
	After(ctx context.Context, q RowsQueryer, state AddedBackState) (AddedBackOutcome, error)
}

// AddedBackCandidate is a constraint the read after a body found, on the
// table object a constraint was dropped from or under its name elsewhere:
// the table object that holds it, its definition in the shape
// [AddedBackState] holds, its name, and its table as schema.table.
type AddedBackCandidate struct {
	Table      string
	Definition string
	Name       string
	Qualified  string
}

// AddedBackOutcome is where a constraint a migration drops and adds back is
// after the body. Kept reports that the table object it was dropped from
// holds it with the definition it had. Otherwise Origin is that table as
// schema.table now, empty where it is gone, Changed reports that Origin holds
// a constraint of the name with another definition, and Landed names the
// other tables that hold a constraint of the name.
type AddedBackOutcome struct {
	Kept    bool
	Origin  string
	Changed bool
	Landed  []string
}

// JudgeAddedBack decides state's outcome from candidates, the constraints a
// read after the body found, and origin, the table object state names as
// schema.table now. The table is compared by its object identity, never by
// its name: a DDL trigger can rename the table and create another under the
// name, and a moved search_path makes the same name another table. A
// constraint whose name the server chose matches by its definition alone.
func JudgeAddedBack(state AddedBackState, origin string, candidates []AddedBackCandidate) AddedBackOutcome {
	outcome := AddedBackOutcome{Origin: origin}
	equivalent := 0
	for _, candidate := range candidates {
		named := candidate.Name == state.Ref.Name
		sameTable := candidate.Table == state.Table
		if sameTable && (named || state.Ref.GeneratedName) && candidate.Definition == state.Definition {
			equivalent++
			continue
		}
		switch {
		case named && sameTable:
			outcome.Changed = true
		case named && !slices.Contains(outcome.Landed, candidate.Qualified):
			outcome.Landed = append(outcome.Landed, candidate.Qualified)
		}
	}
	if equivalent >= max(1, state.Equivalent) {
		return AddedBackOutcome{Kept: true, Origin: origin}
	}
	return outcome
}
