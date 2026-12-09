package mysql

import (
	"context"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgeffects"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/tableref"
)

// commonOwner is the contribution owner of the common steps a plan of this
// planner joins feature operations to, ptah.run/common/ and the target's
// name, so a conflict or a cycle a plan reports names the target it plans
// for. Two properties of the name matter:
//
//   - It differs from every feature owner's, such as the MySQL owner's
//     ptah.run/mysql. The graph takes two steps of one owner as one writer,
//     so an owner that shared the common steps' name would write the same
//     object as they do without a conflict.
//   - It sorts before every feature owner's. Among the steps ready to run,
//     the graph runs a step of the default placement by owner and name, so in
//     the lifecycle span a feature step runs after every common step its
//     dependencies leave unordered, as late as the span allows, and an early
//     one first. Outside a span a feature step shares a window with no common
//     step, and the name orders nothing.
func commonOwner(target string) string { return "ptah.run/common/" + target }

// hostsFeatures reports whether this planner dispatches feature changes to
// their owners. Every dialect it serves does: SQL Server, Oracle, MySQL and
// MariaDB, whose owner plans the changes of its index options.
func (p *Planner) hostsFeatures() bool {
	switch p.targetDialect() {
	case platform.SQLServer, platform.Oracle, platform.MySQL, platform.MariaDB:
		return true
	default:
		return false
	}
}

// hostsTypes reports whether an owner plans data types on this planner's
// target, in the type windows a plan records: Oracle's domains and object
// types. No other dialect this planner serves has an owner of a type.
func (p *Planner) hostsTypes() bool { return p.targetDialect() == platform.Oracle }

// hostsPrerequisites reports whether the planner has windows for
// [featureplan.PhasePrerequisite]. SQL Server's does: a table or an index may
// be stored on a filegroup or a partition scheme, so those are created before
// the tables and dropped after them. No other target of this planner has an
// owner whose object a table is stored on.
func (p *Planner) hostsPrerequisites() bool { return p.targetDialect() == platform.SQLServer }

// lifecycleSpan is the span of [featureplan.PhaseLifecycle] between start and
// end on MySQL and MariaDB, and nil on any other target, which has no owner
// that needs one. A change of a table's partitioning has to run before the
// column and key changes the partitioning it removes stands in the way of,
// and after the ones the partitioning it writes needs, so its owner orders it
// against the table's statements rather than in one window. The span runs
// from start, where the routines and the new tables a column or a key may
// name are created, to end, after the last change of a surviving table and
// before tables are dropped.
func (p *Planner) lifecycleSpan(start, end int) *featurehost.Span {
	if p.targetDialect() != platform.MySQL && p.targetDialect() != platform.MariaDB {
		return nil
	}
	return &featurehost.Span{Start: start, End: end}
}

// dropsRoutinesLate reports whether routines are dropped after the tables and
// the feature objects that may call them rather than with the other routine
// changes. SQL Server does, because its security policies call predicate
// functions; on the other dialects of this planner no owner's object calls a
// routine.
func (p *Planner) dropsRoutinesLate() bool { return p.targetDialect() == platform.SQLServer }

// revokesFirst reports whether a plan runs its revokes before it creates or
// changes anything else. MySQL, MariaDB and SQL Server do, because a revoke or
// a grant on a whole table reaches the column privileges of the same name
// there; see [Planner.planRevokesFirst]. Oracle revokes where it drops the
// roles, after the tables, and revokes nothing on an object the plan drops;
// see [Planner.removeGrantsAndRoles].
func (p *Planner) revokesFirst() bool {
	switch p.targetDialect() {
	case platform.MySQL, platform.MariaDB, platform.SQLServer:
		return true
	default:
		return false
	}
}

// deniesOnObjects reports whether a partial revoke the read reports on a
// whole object, rather than on one of its columns, is a DENY the target writes
// as `DENY privilege ON object TO grantee`. SQL Server's is: its reader reports
// a DENY that way, and the REVOKE row it keeps only for a column. No other
// target of this planner reads a partial revoke.
// [Planner.deniesGivenBack] reads it.
func (p *Planner) deniesOnObjects() bool {
	return p.targetDialect() == platform.SQLServer
}

// writesGrantOption reports whether the renderer writes WITH GRANT OPTION.
// Oracle's does not: Oracle refuses one to a role with ORA-01926, measured on
// 23.26.2, and a grant carries no mark of whether its grantee is a role or a
// user. A restored observed grant can use [Planner.restoredGrantOption].
func (p *Planner) writesGrantOption() bool {
	return p.targetDialect() != platform.Oracle
}

// revokesGrantOptionFirst reports whether a revoke of a privilege the role
// holds WITH GRANT OPTION takes the option away before the privilege. SQL
// Server needs it: measured on SQL Server 2019, 2022 and 2025, `REVOKE SELECT
// ON t FROM r` over a grantable SELECT answers Msg 4611, "To revoke or deny
// grantable privileges, specify the CASCADE option", and
// `REVOKE GRANT OPTION FOR SELECT ON t FROM r CASCADE` leaves a plain SELECT
// that the REVOKE then takes. The same holds for a column permission.
func (p *Planner) revokesGrantOptionFirst() bool { return p.targetDialect() == platform.SQLServer }

// revokesAsGrantor reports whether a revoke must name the principal that gave
// the permission. SQL Server keeps a separate row for each grantor, and a
// revoke without AS removes only the executing principal's row.
func (p *Planner) revokesAsGrantor() bool { return p.targetDialect() == platform.SQLServer }

// refuseUnhostedFeatureChanges refuses the feature changes this planner has
// no window for: every one on a target without owners, and the settings of a
// materialized view, which no dialect of this planner has a window for.
func (p *Planner) refuseUnhostedFeatureChanges(diff *difftypes.SchemaDiff) error {
	if p.hostsFeatures() {
		return schemaprecondition.RefuseMaterializedViewFeatureChanges(p.targetDialect(), diff)
	}
	return schemaprecondition.RefuseFeatureChanges(p.targetDialect(), diff)
}

// scheduleFeatures dispatches a diff's feature changes, standalone
// and attached to surviving tables, to their owners and joins the operations
// to the common sequence in the windows recorded while it was planned. A diff
// with no feature change is returned as it was planned, without asking the
// runtime.
//
// Every common statement carries the effects [pgeffects] reads from the
// common nodes, which name the tables, columns, views, routines and roles a
// SQL Server plan writes the same way a PostgreSQL one does. An owner orders
// itself against them, and [featurehost.Graph.Schedule] orders different
// owners' effects against each other.
func (p *Planner) scheduleFeatures(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff, nodes []ast.Node, windows featurehost.Windows) ([]ast.Node, []string, error) {
	if !p.hostsFeatures() || diff == nil || !hasFeatureChanges(diff) {
		return nodes, nil, nil
	}
	target := p.targetDialect()
	semantics := diff.EffectiveIdentifierSemantics(target)
	builder := objectidentity.NewBuilder(semantics)
	request := featureplan.Request{Target: target, Identifiers: semantics, Capabilities: p.capabilities(), Changes: slices.Clone(diff.FeatureChanges),
		DatabasePath: diff.CurrentDatabasePath,
		Types:        featureplan.TypeContext{Desired: schemaext.DefinedTypes(diff.Features.DesiredObjects), Current: schemaext.DefinedTypes(diff.Features.CurrentObjects)}}
	names := make(map[objectidentity.Key]string)
	for _, table := range diff.TablesModified {
		if len(table.FeatureChanges) == 0 {
			continue
		}
		subject := builder.Table(table.TableName)
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Desired: table.Desired, Current: table.Current})
		request.Changes = append(request.Changes, table.FeatureChanges...)
		names[subject.Key()] = table.TableName
	}
	metadata := make([]featureplan.CommonStep, len(nodes))
	for i, effects := range withKeyReplacements(builder, nodes, pgeffects.Sequence(builder, nodes)) {
		metadata[i].Effects = effects
	}
	graph, err := featurehost.NewGraph(commonOwner(target), nodes, metadata, windows)
	if err != nil {
		return nil, nil, err
	}
	request.CommonSteps = graph.CommonSteps()
	phases := []featureplan.Phase{featureplan.PhaseDependent}
	if windows.Types != nil {
		phases = append(phases, featureplan.PhaseType)
	}
	if windows.Prerequisites != nil {
		phases = append(phases, featureplan.PhasePrerequisite)
	}
	if windows.Lifecycle != nil {
		phases = append(phases, featureplan.PhaseLifecycle)
	}
	features, err := featurehost.Plan(ctx, runtime, request, names, phases...)
	if err != nil {
		return nil, nil, err
	}
	scheduled, err := graph.Schedule(ctx, features)
	if err != nil {
		return nil, nil, err
	}
	return scheduled, createdOwnedSchemas(features), nil
}

// withKeyReplacements adds to the common effects the keys each statement
// writes. A one-statement index replacement, `ALTER TABLE t DROP INDEX k, ADD
// INDEX k (...)`, alters the index: it exists before the statement and after
// it, with the declared definition. So does the MySQL family's one-statement
// primary key replacement, `DROP PRIMARY KEY, ADD PRIMARY KEY (...)`, alter
// the table's primary key; a statement that only adds the key creates it, and
// one that only drops it drops it. An owner whose setting the statement writes
// too learns from it that the common plan already applies the declaration. A
// visibility change in place writes no index effect, since it leaves the rest
// of the definition as the server holds it. Only the MySQL family plans the
// index replacement; no other target of this planner has a node that adds one.
func withKeyReplacements(builder objectidentity.Builder, nodes []ast.Node, effects [][]plangraph.Effect) [][]plangraph.Effect {
	for i, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		table := builder.Table(alter.Name)
		if ref, valid := tableref.Parse(alter.Name); valid {
			table = builder.TableParts(ref.Schema, ref.Name)
		}
		var droppedKey, addedKey bool
		for _, operation := range alter.Operations {
			switch operation := operation.(type) {
			case *ast.ReplaceIndexOperation:
				if operation.Index == nil || operation.Index.Name == "" {
					continue
				}
				subject := builder.IndexParts(table.Schema.Source, table.Name.Source, operation.Index.Name)
				effects[i] = append(effects[i], plangraph.Effect{Subject: subject, Action: plangraph.Alter})
				for _, drop := range operation.Drops {
					effects[i] = append(effects[i], plangraph.Effect{
						Subject: builder.IndexParts(table.Schema.Source, table.Name.Source, drop), Action: plangraph.Drop,
					})
				}
			case *ast.DropConstraintOperation:
				droppedKey = droppedKey || operation.PrimaryKey
			case *ast.AddConstraintOperation:
				addedKey = addedKey || (operation.Constraint != nil && operation.Constraint.Type == ast.PrimaryKeyConstraint)
			}
		}
		if action, written := keyAction[[2]bool{droppedKey, addedKey}]; written {
			effects[i] = append(effects[i], plangraph.Effect{Subject: objectidentity.PrimaryKeyOf(table), Action: action})
		}
	}
	return effects
}

// keyAction is what a statement does to a table's primary key, by whether it
// drops one and whether it adds one.
var keyAction = map[[2]bool]plangraph.Action{
	{true, true}:  plangraph.Alter,
	{false, true}: plangraph.Create,
	{true, false}: plangraph.Drop,
}

func hasFeatureChanges(diff *difftypes.SchemaDiff) bool {
	return len(diff.FeatureChanges) > 0 || slices.ContainsFunc(diff.TablesModified, func(table difftypes.TableDiff) bool {
		return len(table.FeatureChanges) > 0
	})
}
