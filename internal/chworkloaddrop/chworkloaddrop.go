// Package chworkloaddrop refuses a ClickHouse migration run whose DROP
// WORKLOAD or DROP RESOURCE would remove an entity that another workload on
// the server still names, before the first statement of the run.
//
// The server refuses such a drop itself, measured on 24.11.5, 25.8.33 and
// 26.11.9: `Workload entity 'a' cannot be dropped. It is referenced by: b`,
// with or without IF EXISTS. But ClickHouse runs DDL outside a transaction,
// so the statements of the run before the refused drop stay applied and the
// migration is left failed part of the way through. A workload the run does
// not drop is one the migrations do not manage, and dropping its parent is
// what would orphan it, so the run is refused whole and names the parent and
// every descendant in the way. A drop of a parent after each of its
// descendants, in the same migration or an earlier one of the run, passes.
//
// The migrator calls [CheckSources] beside its other run checks. [Check] is
// the same decision over entities and statements the caller supplies.
package chworkloaddrop

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/chworkload"
)

// Source is one migration file of a run: the name a refusal points at and
// its statements in the order they run.
type Source struct {
	Name       string
	Statements []string
}

// Entity is one workload entity the server holds: its name, its form,
// RESOURCE or WORKLOAD, and the names its definition names, a workload's
// parent and the resources its settings name.
type Entity struct {
	Name       string
	Noun       string
	References []string
}

// OrphanError is a drop the run would make while the server, at that point
// of the run, still holds entities that name the dropped one. Nothing of the
// run has been executed when it is returned.
type OrphanError struct {
	// Source is the migration file holding the drop.
	Source string
	// Noun is the dropped entity's form, RESOURCE or WORKLOAD.
	Noun string
	// Name is the dropped entity.
	Name string
	// Dependents are the entities in the way, sorted: every workload below a
	// dropped workload, or every workload whose settings name a dropped
	// resource.
	Dependents []string
}

func (e *OrphanError) Error() string {
	if e.Noun == "RESOURCE" {
		return fmt.Sprintf("%s drops resource %s, and the server holds workloads that name it in their settings, which the run "+
			"does not drop or replace before it: %s; ClickHouse refuses the drop and runs DDL outside a transaction, so nothing "+
			"was run. Drop or replace those workloads first in the same migration, or keep %s",
			e.Source, e.Name, strings.Join(e.Dependents, ", "), e.Name)
	}
	return fmt.Sprintf("%s drops workload %s, and the server holds workloads below it that the run does not drop before it: "+
		"%s; ClickHouse refuses to drop a workload that has children and runs DDL outside a transaction, so nothing was run. "+
		"Drop those workloads first in the same migration, or keep %s",
		e.Source, e.Name, strings.Join(e.Dependents, ", "), e.Name)
}

// Check walks the statements of sources in order over the entities the server
// holds, applying each CREATE, CREATE OR REPLACE and DROP of a workload
// entity, and returns an [*OrphanError] for the first drop of an entity that
// another entity names at that point. A drop of an entity neither the server
// nor an earlier statement holds is left to the server, and so is every
// statement [chworkload.ReadChange] cannot read.
func Check(held []Entity, sources []Source) error {
	state := make(map[string]Entity, len(held))
	for _, entity := range held {
		state[entity.Name] = entity
	}
	for _, source := range sources {
		for _, statement := range source.Statements {
			change, ok := chworkload.ReadChange(statement)
			if !ok {
				continue
			}
			_, exists := state[change.Name]
			switch {
			case change.Drop && exists:
				if dependents := dependentsOf(state, change.Name); len(dependents) > 0 {
					return &OrphanError{Source: source.Name, Noun: state[change.Name].Noun, Name: change.Name, Dependents: dependents}
				}
				delete(state, change.Name)
			case !change.Drop && (!change.IfNotExists || !exists):
				state[change.Name] = Entity{Name: change.Name, Noun: change.Noun, References: change.References}
			}
		}
	}
	return nil
}

// dependentsOf returns the entities that keep name from being dropped, sorted:
// for a workload every workload below it, and for a resource every workload
// whose settings name it.
func dependentsOf(state map[string]Entity, name string) []string {
	var found []string
	if state[name].Noun == "RESOURCE" {
		for _, entity := range state {
			if slices.Contains(entity.References, name) {
				found = append(found, entity.Name)
			}
		}
		slices.Sort(found)
		return found
	}
	queue := []string{name}
	seen := map[string]bool{name: true}
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		for _, entity := range state {
			if !seen[entity.Name] && entity.Noun == "WORKLOAD" && slices.Contains(entity.References, parent) {
				seen[entity.Name] = true
				found = append(found, entity.Name)
				queue = append(queue, entity.Name)
			}
		}
	}
	slices.Sort(found)
	return found
}

// CheckSources reads the workload entities of the server conn reaches and
// runs [Check] over sources. It refuses nothing on another dialect, on a run
// that drops no workload entity, or where the server does not answer the
// read, such as one before 24.11 that has no system.workloads: the server
// then answers each statement as it would without this check.
func CheckSources(ctx context.Context, conn *dbschema.DatabaseConnection, sources []Source) error {
	if conn == nil || conn.Info().Dialect != platform.ClickHouse || !dropsAnEntity(sources) {
		return nil
	}
	held, ok := readEntities(ctx, conn)
	if !ok {
		return nil
	}
	return Check(held, sources)
}

func dropsAnEntity(sources []Source) bool {
	return slices.ContainsFunc(sources, func(source Source) bool {
		return slices.ContainsFunc(source.Statements, func(statement string) bool {
			change, ok := chworkload.ReadChange(statement)
			return ok && change.Drop
		})
	})
}

// readEntities reads every resource and workload the server holds. A
// workload's references come from its create_query, read with the grammar a
// declaration is read with, and fall back to its parent column alone where
// that grammar does not read the statement.
func readEntities(ctx context.Context, conn *dbschema.DatabaseConnection) ([]Entity, bool) {
	var held []Entity
	resources, err := conn.QueryContext(ctx, "SELECT name FROM system.resources")
	if err != nil {
		return nil, false
	}
	defer func() { _ = resources.Close() }()
	for resources.Next() {
		var name string
		if err := resources.Scan(&name); err != nil {
			return nil, false
		}
		held = append(held, Entity{Name: name, Noun: "RESOURCE"})
	}
	if err := resources.Err(); err != nil {
		return nil, false
	}
	workloads, err := conn.QueryContext(ctx, "SELECT name, parent, create_query FROM system.workloads")
	if err != nil {
		return nil, false
	}
	defer func() { _ = workloads.Close() }()
	for workloads.Next() {
		var name, parent, createQuery string
		if err := workloads.Scan(&name, &parent, &createQuery); err != nil {
			return nil, false
		}
		entity := Entity{Name: name, Noun: "WORKLOAD"}
		if parent != "" {
			entity.References = []string{parent}
		}
		if change, ok := chworkload.ReadChange(createQuery); ok && !change.Drop {
			entity.References = change.References
		}
		held = append(held, entity)
	}
	return held, workloads.Err() == nil
}
