package postgres

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgeffects"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/tableidentity"
)

// commonOwner is the contribution owner of the PostgreSQL family's own steps.
const commonOwner = "ptah.run/postgres"

// scheduleFeatures dispatches a diff's feature changes, and the tables it
// creates with named children, to their owners and joins the contributed
// operations to the common sequence through [featurehost.Graph], which places
// each step in its window, orders the effects of different owners by their
// lifecycle and refuses what no window can order. A created table's CREATE TABLE carries its attached settings and inline
// children. Each owner receives [featureplan.CreateTable] to account for those
// children or create separately declared children in its window. A diff
// with no feature change and no such table is returned as it was planned,
// without asking the runtime.
//
// The default creation window is after the tables, columns and sequences a
// feature object may read and before the views that may read it, which is
// where a TimescaleDB aggregate goes; the default removal window is after the
// views are dropped and before the tables. The dependent window is after the
// views, the role changes, the row-security switches and the common policies,
// and before every removal step. The column changes, routine replacements and
// type rebuilds the plan makes run before it: PostgreSQL refuses ALTER COLUMN
// TYPE on a column a policy uses, and a refused routine replacement or a
// rebuilt domain or composite type drops an object a policy still uses, so a
// plan that combines one of them with a policy that stays or changes fails at
// that statement.
//
// The lifecycle span is the point just ahead of the column changes, for an object
// that stands in the way of one of them and that nothing else needs, such as an
// exclusion constraint a changed column type cannot serve, or a removed policy.
//
// The prerequisite creation window is after the schema preconditions and the
// extensions the plan installs, before every other creation, and the
// prerequisite removal window is after the last removal.
//
// The type creation window encloses common type operations after enums and
// routines that name no created type, before tables and dependent routines.
// The type removal window encloses common type drops after tables, routines
// and roles, before enum drops. Captured references order steps within each span.
// A type over the row type of a table the plan creates or drops joins the
// default windows instead; each common statement tells the owner which types
// it uses (see typeReads), so the owner can tell which of them it can move.
func (p *Planner) scheduleFeatures(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff, nodes []ast.Node, windows featurehost.Windows) ([]ast.Node, error) {
	target := p.targetDialect()
	if diff == nil || !hasFeatureChanges(target, diff) {
		return nodes, nil
	}
	statements, err := p.featureStatementStyle()
	if err != nil {
		return nil, err
	}
	semantics := diff.EffectiveIdentifierSemantics(target)
	request := featureplan.Request{Target: target, Identifiers: semantics, Capabilities: p.capabilities(), Changes: keepPublicationOwners(diff, diff.FeatureChanges),
		DatabasePath: diff.CurrentDatabasePath,
		Types:        p.typeContext(diff),
		Policy:       featureplan.Policy{Statements: statements}}
	names := make(map[objectidentity.Key]string)
	builder := objectidentity.NewBuilder(semantics)
	for _, table := range diff.TablesModified {
		// On CockroachDB the settings of surviving tables are planned where
		// row-level TTL needs them; see [Planner.planTableFeatures].
		if len(table.FeatureChanges) == 0 || target == platform.CockroachDB {
			continue
		}
		subject := tableidentity.Named(builder, table.TableName)
		if table.Desired.HasTable() {
			subject = builder.TableParts(table.Desired.Table.Schema, table.Desired.Table.Name)
		}
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Desired: table.Desired, Current: table.Current})
		request.Changes = append(request.Changes, table.FeatureChanges...)
		names[subject.Key()] = table.TableName
	}
	// Every child owner accounts for the parent creation, whether CREATE TABLE
	// contains the child or the owner creates it in a separate step.
	for _, creation := range diff.TablesAdded {
		if creation.OwnedObjects.IsZero() {
			continue
		}
		subject := builder.TableParts(creation.Table.Schema, creation.Table.Name)
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Action: featureplan.CreateTable,
			Desired: schemacapture.TableDeclaration{OwnedObjects: creation.OwnedObjects, FeatureCoverage: creation.FeatureCoverage,
				Table: creation.Table, Fields: creation.Fields, Enums: creation.Enums, Constraints: creation.Constraints}})
		names[subject.Key()] = creation.Name
	}
	handedOver, err := handedOverRoutines(diff)
	if err != nil {
		return nil, err
	}
	metadata := make([]featureplan.CommonStep, len(nodes))
	for i, effects := range pgeffects.Sequence(builder, nodes) {
		// A statement whose own footprint is unknown stays unknown: a read
		// beside it would claim to describe it.
		if effects != nil && (i >= windows.Removal || !dropsAnObjectWithTypes(nodes[i])) {
			effects = append(effects, typeReads(diff, nodes[i], request.Types)...)
		}
		metadata[i].Effects = slices.DeleteFunc(effects, func(effect plangraph.Effect) bool { return handedOver[effect.Subject.Key()] })
	}
	graph, err := featurehost.NewGraph(commonOwner, nodes, metadata, windows)
	if err != nil {
		return nil, err
	}
	request.CommonSteps = graph.CommonSteps()
	features, err := featurehost.Plan(ctx, runtime, request, names, featureplan.PhaseDependent, featureplan.PhasePrerequisite, featureplan.PhaseType, featureplan.PhaseLifecycle)
	if err != nil {
		return nil, err
	}
	steps, err := graph.ScheduleSteps(ctx, features)
	if err != nil {
		return nil, err
	}
	var scheduled []ast.Node
	for _, step := range steps {
		scheduled = append(scheduled, step.Payload...)
	}
	return scheduled, nil
}

// handedOverRoutines are the routines a feature owner creates or drops, such as
// an aggregate. Where a common statement creates or drops a function of the same
// name and argument types, one of the two takes the name of the other, and
// [releaseNamespaceNames] orders them over the scheduled plan; the windows put the
// creation first, which the graph would refuse.
func handedOverRoutines(diff *difftypes.SchemaDiff) (map[objectidentity.Key]bool, error) {
	created, err := schemaext.CreatedRoutines(diff.FeatureChanges)
	if err != nil {
		return nil, err
	}
	removed, err := schemaext.RemovedRoutines(diff.FeatureChanges)
	if err != nil {
		return nil, err
	}
	keys := make(map[objectidentity.Key]bool)
	for _, routine := range slices.Concat(created, removed) {
		keys[routine.ID.Key()] = true
	}
	return keys, nil
}

func hasFeatureChanges(target string, diff *difftypes.SchemaDiff) bool {
	return len(diff.FeatureChanges) > 0 || (target != platform.CockroachDB && slices.ContainsFunc(diff.TablesModified, func(table difftypes.TableDiff) bool {
		return len(table.FeatureChanges) > 0
	})) || slices.ContainsFunc(diff.TablesAdded, func(creation difftypes.TableCreation) bool { return !creation.OwnedObjects.IsZero() })
}

// planTableFeatures lowers the owner-planned changes of surviving CockroachDB
// tables, and accounts for the owned state of every removed table that carries
// some, on every target of the family. Other targets join the settings of
// surviving tables to the plan graph in [Planner.scheduleFeatures]. The
// operations are emitted at the caller's position in the plan, which is after
// the columns an owned setting may refer to exist and before any column is
// dropped. CockroachDB row-level TTL is the setting that needs it: its
// expression may name a column the same plan adds, and the column it currently
// names cannot be dropped while the policy refers to it (stokaro/ptah#1027).
//
// The common phases are not a graph here, so an owner's ordering against them
// is the position itself; an owner that asks to rewrite a common step is
// refused rather than scheduled as if it had not asked. An operation of the
// dependent phase takes the same position, which is after every creation and
// change it may name and before every drop. One of the lifecycle phase stands in
// the way of a column change, so [tableFeatures] keeps it apart to go ahead of them.
func (p *Planner) planTableFeatures(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) (tableFeatures, error) {
	statements, err := p.featureStatementStyle()
	if err != nil {
		return tableFeatures{}, err
	}
	target := p.targetDialect()
	request := featureplan.Request{
		Target: target, Identifiers: diff.EffectiveIdentifierSemantics(target), Capabilities: p.capabilities(),
		DatabasePath: diff.CurrentDatabasePath,
		Types:        p.typeContext(diff),
		Policy:       featureplan.Policy{Statements: statements},
	}
	names := make(map[objectidentity.Key]string)
	builder := objectidentity.NewBuilder(request.Identifiers)
	for _, table := range diff.TablesModified {
		if len(table.FeatureChanges) == 0 || target != platform.CockroachDB {
			continue
		}
		subject := tableidentity.Named(builder, table.TableName)
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Desired: table.Desired, Current: table.Current})
		request.Changes = append(request.Changes, table.FeatureChanges...)
		names[subject.Key()] = table.TableName
	}
	// A removed table is the runtime's business only when it carries owned
	// state: a table without any has nothing for an owner to account for, and
	// asking would make every table drop depend on a parent planning service
	// the target may not register.
	for _, removal := range diff.TablesRemoved {
		table := featureplan.Table{Subject: tableidentity.Named(builder, removal.Name), Action: featureplan.DropTable, Current: removal.Current}
		kinds, err := table.CapturedKinds()
		if err != nil {
			return tableFeatures{}, err
		}
		if len(kinds) == 0 {
			continue
		}
		request.Tables = append(request.Tables, table)
		names[table.Subject.Key()] = removal.Name
	}
	if len(request.Tables) == 0 {
		return tableFeatures{}, nil
	}
	features, err := featurehost.Plan(ctx, runtime, request, names, featureplan.PhaseDependent, featureplan.PhaseLifecycle)
	if err != nil {
		return tableFeatures{}, err
	}
	if len(features.Rewrites) != 0 {
		return tableFeatures{}, fmt.Errorf("%w: %s planning has no common steps for a feature to rewrite", schemaext.ErrInvalidValue, target)
	}
	plan, err := plangraph.Schedule(ctx, features.Contributions...)
	if err != nil {
		return tableFeatures{}, err
	}
	var planned tableFeatures
	for _, step := range plan.Steps {
		if features.Phases[step.ID] == featureplan.PhaseLifecycle {
			planned.aheadOfColumns = append(planned.aheadOfColumns, step.Payload...)
			continue
		}
		planned.afterColumns = append(planned.afterColumns, step.Payload...)
	}
	return planned, nil
}

// tableFeatures is what [Planner.planTableFeatures] plans, by where the plan
// takes it: lifecycle steps ahead of the column changes, and dependent steps
// after them. The plan moves the drops of a removed table's policies that read
// an object the view rebuild drops out of afterColumns, to run before the
// rebuild ([policiesAheadOfRebuild]).
type tableFeatures struct {
	aheadOfColumns []ast.Node
	afterColumns   []ast.Node
}

func (p *Planner) featureStatementStyle() (featureplan.StatementStyle, error) {
	switch p.statements {
	case planext.StatementStyleAnnotated:
		return featureplan.StatementStyleAnnotated, nil
	case planext.StatementStyleExact:
		return featureplan.StatementStyleExact, nil
	default:
		return 0, fmt.Errorf("%w: unknown statement style %d", schemaext.ErrInvalidValue, p.statements)
	}
}
