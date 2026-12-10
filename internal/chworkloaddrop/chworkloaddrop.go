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
// The check reads every statement that creates, replaces or drops an entity,
// since a creation can put a child below a parent the run drops later, and
// reads each statement a PARALLEL WITH group joins. The server runs a group's
// statements at once, in no order it states, so a drop in a group is checked
// against the entities as they stand before the group and again with every
// creation of the group made and none of its other drops, and refused where
// either holds a dependent. `DROP WORKLOAD c PARALLEL WITH DROP WORKLOAD p` is
// refused, since nothing orders the two, and so is `CREATE OR REPLACE WORKLOAD
// c IN q PARALLEL WITH DROP WORKLOAD p` while c is below p: measured on
// 26.11.9, the server refused that group in 15 of 30 runs (code 36). The
// check reads statements with the shared ClickHouse lexer, as the migrator
// splits them and the server reads them. It fails closed: in a run that drops
// an entity, a statement that begins as such a change but cannot be read
// refuses the run, because the check cannot say what it does.
//
// The migrator calls [CheckSources] beside its other run checks. [Check] is
// the same decision over entities and statements the caller supplies.
package chworkloaddrop

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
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

// OrphanError is a drop the run would make while, at that point of the run,
// entities still name the dropped one. Nothing of the run has been executed
// when it is returned.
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
	// Created are the dependents that an earlier statement of the run
	// creates; the server holds the others.
	Created []string
}

func (e *OrphanError) Error() string {
	if e.Noun == "RESOURCE" {
		return fmt.Sprintf("%s drops resource %s while workloads still name it in their settings at that point of the run: %s; "+
			"ClickHouse refuses the drop and runs DDL outside a transaction, so nothing was run. "+
			"Drop or replace those workloads first in the same migration, or keep %s",
			e.Source, e.Name, e.dependents(), e.Name)
	}
	return fmt.Sprintf("%s drops workload %s while workloads remain below it at that point of the run: %s; "+
		"ClickHouse refuses to drop a workload that has children and runs DDL outside a transaction, so nothing was run. "+
		"Drop those workloads first in the same migration, or keep %s",
		e.Source, e.Name, e.dependents(), e.Name)
}

// dependents lists the dependents, each with who holds it.
func (e *OrphanError) dependents() string {
	names := make([]string, len(e.Dependents))
	for i, name := range e.Dependents {
		names[i] = name + " (held by the server)"
		if slices.Contains(e.Created, name) {
			names[i] = name + " (created by the run)"
		}
	}
	return strings.Join(names, ", ")
}

// UnreadableError is a statement of a run that drops a workload entity, which
// begins as a change to an entity and which the check cannot read. Nothing of
// the run has been executed when it is returned.
type UnreadableError struct {
	// Source is the migration file holding the statement.
	Source string
	// Statement is the statement as the file holds it.
	Statement string
	// Err is why it cannot be read; it wraps [chworkload.ErrUnreadable].
	Err error
}

func (e *UnreadableError) Error() string {
	return fmt.Sprintf("%s changes a ClickHouse workload entity in a statement Ptah cannot read, %s (%v); the run drops a "+
		"workload entity, and without reading every change Ptah cannot tell whether a drop leaves a workload without its "+
		"parent, so nothing was run", e.Source, strconv.Quote(strings.Join(strings.Fields(e.Statement), " ")), e.Err)
}

func (e *UnreadableError) Unwrap() error { return e.Err }

// Check walks the statements of sources in order over the entities the server
// holds, applying each CREATE, CREATE OR REPLACE and DROP of a workload
// entity, and returns an [*OrphanError] for the first drop of an entity that
// another entity names at that point. A drop of an entity neither the server
// nor an earlier statement holds is left to the server. A run that drops no
// entity is not walked; in one that does, a statement that begins as a change
// to an entity and that [chworkload.ReadChange] cannot read returns an
// [*UnreadableError].
func Check(held []Entity, sources []Source) error {
	if !dropsAnEntity(sources) {
		return nil
	}
	run := walk{state: make(map[string]Entity, len(held)), created: make(map[string]bool)}
	for _, entity := range held {
		run.state[entity.Name] = entity
	}
	for _, source := range sources {
		for _, statement := range source.Statements {
			if err := run.apply(source.Name, statement); err != nil {
				return err
			}
		}
	}
	return nil
}

// walk is the state of the entities at one point of a run.
type walk struct {
	// state holds every entity by name.
	state map[string]Entity
	// created holds the entities an earlier statement of the run created.
	created map[string]bool
}

// apply applies one statement of source to the walk, the statements of its
// PARALLEL WITH group at once, or returns why the run is refused at it. The
// server runs the group's statements in no order it states, so each drop is
// checked against the entities before the group and against them with every
// creation of the group applied, and no drop of the group is applied before
// every drop is checked.
func (w *walk) apply(source, statement string) error {
	var changes []chworkload.Change
	for _, part := range chworkload.ParallelStatements(statement) {
		change, ok, err := chworkload.ReadChange(part)
		if err != nil {
			return &UnreadableError{Source: source, Statement: statement, Err: err}
		}
		if ok {
			changes = append(changes, change)
		}
	}
	before := maps.Clone(w.state)
	for _, change := range changes {
		if _, exists := w.state[change.Name]; !change.Drop && (!change.IfNotExists || !exists) {
			w.created[change.Name] = w.created[change.Name] || !exists
			w.state[change.Name] = Entity{Name: change.Name, Noun: change.Noun, References: change.References}
		}
	}
	if err := w.checkDrops(source, before, changes); err != nil {
		return err
	}
	for _, change := range changes {
		if change.Drop {
			delete(w.state, change.Name)
			delete(w.created, change.Name)
		}
	}
	return nil
}

// checkDrops refuses the first drop of changes, one PARALLEL WITH group, that
// leaves a dependent behind in before, the entities as they stood before the
// group, or in the walk's state with the group's creations applied.
func (w *walk) checkDrops(source string, before map[string]Entity, changes []chworkload.Change) error {
	for _, change := range changes {
		dropped, exists := w.state[change.Name]
		if !change.Drop || !exists {
			continue
		}
		dependents := dependentsOf(before, dropped)
		for _, name := range dependentsOf(w.state, dropped) {
			if !slices.Contains(dependents, name) {
				dependents = append(dependents, name)
			}
		}
		if len(dependents) == 0 {
			continue
		}
		slices.Sort(dependents)
		refusal := &OrphanError{Source: source, Noun: dropped.Noun, Name: change.Name, Dependents: dependents}
		for _, name := range dependents {
			if w.created[name] {
				refusal.Created = append(refusal.Created, name)
			}
		}
		return refusal
	}
	return nil
}

// dependentsOf returns the entities of state that keep dropped from being
// dropped, sorted: for a workload every workload below it, and for a resource
// every workload whose settings name it.
func dependentsOf(state map[string]Entity, dropped Entity) []string {
	name := dropped.Name
	var found []string
	if dropped.Noun == "RESOURCE" {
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
// that drops no workload entity, or on a server before 24.11, which holds no
// entity. Where the server does not answer the read, as for an account that
// may not read system.resources or system.workloads, it runs [Check] over no
// held entity and returns a warning naming why the drops of the run went
// unchecked against the server's entities: the server then answers each drop
// as it would without this check.
func CheckSources(ctx context.Context, conn *dbschema.DatabaseConnection, sources []Source) (warning string, err error) {
	if conn == nil || conn.Info().Dialect != platform.ClickHouse || !dropsAnEntity(sources) {
		return "", nil
	}
	info := conn.Info()
	if major, minor, known := releaseLine(info.Version); known && (major < 24 || major == 24 && minor < 11) {
		return "", nil
	}
	held, readErr := readEntities(ctx, conn)
	if readErr != nil {
		warning = "Could not read the server's ClickHouse workload entities, so the drops of this run are not checked against " +
			"them; the server refuses a drop that leaves a workload without its parent only when the drop runs, after the " +
			"statements before it: " + readErr.Error()
	}
	return warning, Check(held, sources)
}

// releaseLine reads the major and minor release out of a server version such
// as 24.11.5.49.
func releaseLine(version string) (major, minor int, known bool) {
	parts := strings.SplitN(version, ".", 3)
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, majorErr := strconv.Atoi(parts[0])
	minor, minorErr := strconv.Atoi(parts[1])
	return major, minor, majorErr == nil && minorErr == nil
}

// dropsAnEntity reports a run holding a DROP RESOURCE or DROP WORKLOAD, read
// or not, alone or in a PARALLEL WITH group.
func dropsAnEntity(sources []Source) bool {
	return slices.ContainsFunc(sources, func(source Source) bool {
		return slices.ContainsFunc(source.Statements, func(statement string) bool {
			return slices.ContainsFunc(chworkload.ParallelStatements(statement), func(part string) bool {
				change, ok, _ := chworkload.ReadChange(part)
				return ok && change.Drop
			})
		})
	})
}

// readEntities reads every resource and workload the server holds. A
// workload's references come from its create_query, read with the grammar a
// migration's statement is read with, and fall back to its parent column alone
// where that grammar does not read the statement.
func readEntities(ctx context.Context, conn *dbschema.DatabaseConnection) ([]Entity, error) {
	var held []Entity
	resources, err := conn.QueryContext(ctx, "SELECT name FROM system.resources")
	if err != nil {
		return nil, fmt.Errorf("read system.resources: %w", err)
	}
	defer func() { _ = resources.Close() }()
	for resources.Next() {
		var name string
		if err := resources.Scan(&name); err != nil {
			return nil, fmt.Errorf("read system.resources: %w", err)
		}
		held = append(held, Entity{Name: name, Noun: "RESOURCE"})
	}
	if err := resources.Err(); err != nil {
		return nil, fmt.Errorf("read system.resources: %w", err)
	}
	workloads, err := conn.QueryContext(ctx, "SELECT name, parent, create_query FROM system.workloads")
	if err != nil {
		return nil, fmt.Errorf("read system.workloads: %w", err)
	}
	defer func() { _ = workloads.Close() }()
	for workloads.Next() {
		var name, parent, createQuery string
		if err := workloads.Scan(&name, &parent, &createQuery); err != nil {
			return nil, fmt.Errorf("read system.workloads: %w", err)
		}
		entity := Entity{Name: name, Noun: "WORKLOAD"}
		if parent != "" {
			entity.References = []string{parent}
		}
		if change, ok, err := chworkload.ReadChange(createQuery); ok && err == nil && !change.Drop {
			entity.References = change.References
		}
		held = append(held, entity)
	}
	if err := workloads.Err(); err != nil {
		return nil, fmt.Errorf("read system.workloads: %w", err)
	}
	return held, nil
}
