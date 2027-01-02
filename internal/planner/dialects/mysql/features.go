package mysql

import (
	"context"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/deporder"
	"ptah.run/internal/pgeffects"
	"ptah.run/internal/planner/constraintplan"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableidentity"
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
		return schemaprecondition.RefuseViewFeatureChanges(p.targetDialect(), diff)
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
		subject := tableidentity.Named(builder, table.TableName)
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Desired: table.Desired, Current: table.Current})
		request.Changes = append(request.Changes, table.FeatureChanges...)
		names[subject.Key()] = table.TableName
	}
	metadata := make([]featureplan.CommonStep, len(nodes))
	holders := schemaext.SchemaNames(diff.Features.DesiredObjects)
	written := withIndexReplacements(builder, nodes, request.Changes, withKeyReplacements(builder, nodes, pgeffects.Sequence(builder, nodes)))
	for i, effects := range written {
		metadata[i].Effects = slices.Concat(effects, holderReads(semantics, nodes[i], holders))
	}
	if windows.Release != nil {
		release := *windows.Release
		taken := constraintNamesTaken(builder, nodes, target)
		objectNamesOf(taken, nodes, createdObjectNames)
		holds := holdersNamed(diff.Features.CurrentObjects, taken)
		release.Takes = func(subject objectidentity.ID) bool {
			may, _ := holds(subject)
			return may
		}
		windows.Release = &release
	}
	if windows.Reclaim != nil {
		reclaim := *windows.Reclaim
		freed := constraintNamesFreed(builder, diff, target, p.constraintsDroppedAhead(diff))
		// A drop ahead of the creation window, such as a view a handover
		// drops ([viewHandovers]), runs before every feature create, so
		// nothing has to wait for it.
		objectNamesOf(freed, nodes[windows.Creation:], droppedObjectNames)
		reclaim.Frees = holdersNamed(diff.Features.DesiredObjects, freed)
		windows.Reclaim = &reclaim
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

// withIndexReplacements adds to the common effects the drop and the creation of
// each index in changes, whose settings an owner changes. A target that
// replaces an index with DROP INDEX and CREATE INDEX writes the declared
// settings with the creation, so an owner that finds both leaves the change to
// them: Oracle would otherwise rebuild the index right before it is dropped.
func withIndexReplacements(
	builder objectidentity.Builder,
	nodes []ast.Node,
	changes []schemaext.ChangeRecord,
	effects [][]plangraph.Effect,
) [][]plangraph.Effect {
	changed := make(map[objectidentity.Key]bool)
	for _, change := range changes {
		if change.Subject.Kind == objectidentity.KindIndex {
			changed[change.Subject.Key()] = true
		}
	}
	for i, node := range nodes {
		var effect plangraph.Effect
		switch statement := node.(type) {
		case *ast.IndexNode:
			effect = plangraph.Effect{Subject: builder.Index(statement.Table, statement.Name), Action: plangraph.Create}
		case *ast.DropIndexNode:
			effect = plangraph.Effect{Subject: builder.Index(statement.Table, statement.Name), Action: plangraph.Drop}
		default:
			continue
		}
		if changed[effect.Subject.Key()] {
			effects[i] = append(effects[i], effect)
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

// sharesConstraintNamespace reports whether the target keeps constraints in
// one namespace with the other objects of a schema
// ([descriptor.Comparison.SharedObjectNamespace]). There a feature object
// holds its name until its drop runs and a constraint holds its own until
// its removal runs, so [Planner.releaseWindow] and [Planner.reclaimWindow]
// order a feature drop or create around the constraint that takes or frees
// the name.
func (p *Planner) sharesConstraintNamespace() bool {
	described, ok := platform.Lookup(p.targetDialect())
	return ok && described.Comparison.SharedObjectNamespace.Constraints
}

// releaseWindow is the release window at index at ([featurehost.ReleaseWindow])
// where the target shares the constraint namespace
// ([Planner.sharesConstraintNamespace]): the drop of a feature object goes
// ahead of a constraint a common statement adds under its name. It answers
// nil on any other target. [Planner.scheduleFeatures] fills in the names the
// common statements take.
func (p *Planner) releaseWindow(at int) *featurehost.ReleaseWindow {
	if !p.sharesConstraintNamespace() {
		return nil
	}
	return &featurehost.ReleaseWindow{At: at}
}

// reclaimWindow is the reclaim window at index at ([featurehost.ReclaimWindow])
// where the target shares the constraint namespace: the create of a feature
// object goes after the removal of a constraint that holds its name, by its
// own DROP CONSTRAINT or with its table, and after the drop of a table, a
// view, a routine or a sequence of its name. It answers nil on any other
// target.
// [Planner.scheduleFeatures] fills in the names the removals free.
func (p *Planner) reclaimWindow(at int) *featurehost.ReclaimWindow {
	if !p.sharesConstraintNamespace() {
		return nil
	}
	return &featurehost.ReclaimWindow{At: at}
}

// holdersNamed answers, for subject, an object of a kind whose objects hold a
// name in the object namespace of their schema ([schemaext.SchemaNameHolder])
// among objects, whether names may hold its name and whether it surely does
// ([schemaNames.holds]). An object of another kind never moves, such as an
// extended property, whose identity has no table parent either.
func holdersNamed(objects schemaext.Objects, names schemaNames) func(objectidentity.ID) (may, sure bool) {
	kinds := make(map[objectidentity.Kind]bool)
	for _, ref := range schemaext.SchemaNames(objects) {
		kinds[ref.Kind] = true
	}
	return func(subject objectidentity.ID) (bool, bool) {
		if !kinds[subject.Kind] {
			return false, false
		}
		return names.holds(subject)
	}
}

// holderReads are the reads, by the view or the function node creates or
// replaces, of the holders among holders its body names
// ([deporder.ReferencesRelation]). SQL Server resolves the names of a view
// and of an inline function when it creates them, so a synonym the body
// reads has to exist first, and these reads order the create of each such
// holder ahead of the node ([featurehost.Windows]). A name the body uses for
// something else, such as a column, reads as a holder too; that only moves
// the holder's create earlier, which nothing it names forbids.
func holderReads(semantics identifier.Semantics, node ast.Node, holders []objectidentity.ID) []plangraph.Effect {
	var body string
	switch typed := node.(type) {
	case *ast.CreateViewNode:
		body = typed.Body
	case *ast.CreateFunctionNode:
		body = typed.Body
	default:
		return nil
	}
	builder := objectidentity.NewBuilder(semantics)
	var reads []plangraph.Effect
	for _, holder := range holders {
		if !deporder.ReferencesRelation(body, tableref.Canonical(holder.Schema.Source, holder.Name.Source), semantics) {
			continue
		}
		read := builder.TablePartsVerbatim(significantName(semantics, holder.Schema.Source), significantName(semantics, holder.Name.Source))
		read.Kind = holder.Kind
		reads = append(reads, plangraph.Effect{Subject: read, Action: plangraph.Read})
	}
	return reads
}

// significantName is name as semantics compares it: without the trailing
// spaces of a target that ignores them, as a feature step keys its subject.
func significantName(semantics identifier.Semantics, name string) string {
	if semantics.TrailingSpacesIgnored {
		return strings.TrimRight(name, " ")
	}
	return name
}

// schemaNames is a set of names in the object namespaces of schemas, as the
// identifier semantics of builder compare them ([schemaNames.holds]).
type schemaNames struct {
	builder objectidentity.Builder
	// same holds the identity key of each name ([objectidentity.Part]).
	same map[string]bool
	// spelled holds each name under its spelling without case.
	spelled map[string][]objectidentity.ID
}

// newSchemaNames is an empty set compared under the semantics of builder.
func newSchemaNames(builder objectidentity.Builder) schemaNames {
	return schemaNames{builder: builder, same: make(map[string]bool), spelled: make(map[string][]objectidentity.ID)}
}

// add puts the name of a constraint of table in the set.
func (n schemaNames) add(table, name string) {
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	schema := n.builder.Table(table).Schema.Source
	if parsed, ok := tableref.Parse(table); ok {
		schema = parsed.Schema
	}
	id := n.builder.TableParts(schema, name)
	n.same[identityKeyOf(id)] = true
	n.spelled[spellingKeyOf(id)] = append(n.spelled[spellingKeyOf(id)], id)
}

// holds reports whether the set may hold the name of subject in its schema,
// and whether it surely does. It surely does where the identifier semantics
// read one of its names and subject's as one name: the same spelling, or two
// spellings a server the comparison asked put in one class. It may where one
// of its names is spelled as subject's without case too, unless the server
// put the two in two classes: measured on SQL Server 2025, a database under
// Latin1_General_CS_AS holds a table S and a synonym s side by side, and one
// under a case-insensitive collation refuses the second with error 2714.
func (n schemaNames) holds(subject objectidentity.ID) (may, sure bool) {
	id := n.builder.TableParts(subject.Schema.Source, strings.TrimSpace(subject.Name.Source))
	if n.same[identityKeyOf(id)] {
		return true, true
	}
	semantics := n.builder.Semantics()
	return slices.ContainsFunc(n.spelled[spellingKeyOf(id)], func(held objectidentity.ID) bool {
		return !partsApart(semantics, held.Schema.Source, id.Schema.Source) && !partsApart(semantics, held.Name.Source, id.Name.Source)
	}), false
}

// identityKeyOf keys id as its identifier semantics compare it.
func identityKeyOf(id objectidentity.ID) string {
	return id.Schema.Normalized + "\x00" + id.Name.Normalized
}

// spellingKeyOf keys id by its spelling without case.
func spellingKeyOf(id objectidentity.ID) string {
	return strings.ToLower(id.Schema.Source) + "\x00" + strings.ToLower(id.Name.Source)
}

// partsApart reports whether semantics place a and b, two parts of a name,
// in two classes: each has a class, and the classes differ. A part a server
// was not asked about has none, and neither has any part under rules that
// know no collation.
func partsApart(semantics identifier.Semantics, a, b string) bool {
	keyA, keyB := semantics.TableConflictKey(a), semantics.TableConflictKey(b)
	return keyA != keyB && keyA != unclassifiedName && keyB != unclassifiedName
}

// unclassifiedName is the conflict key of a name the identifier semantics
// give no class.
var unclassifiedName = identifier.ComparisonCatalogUnknown.ConflictKey("")

// constraintNamesTaken answers the names the statements of nodes give a
// constraint on dialect, each in the schema of its table.
func constraintNamesTaken(builder objectidentity.Builder, nodes []ast.Node, dialect string) schemaNames {
	taken := newSchemaNames(builder)
	for _, node := range nodes {
		table, names := constraintNamesOf(node, dialect)
		for _, name := range names {
			taken.add(table, name)
		}
	}
	return taken
}

// objectNamesOf puts in held the names in the object namespace of their
// schema that the statements of nodes create or drop, as names reads them off
// each statement. A table, a view, a routine and a sequence share that namespace
// with a synonym and a security policy, so a common statement that creates
// one takes a name a feature object the plan drops holds
// ([featurehost.ReleaseWindow]), and one that drops one frees a name a
// feature object the plan creates takes ([featurehost.ReclaimWindow]).
// Measured on SQL Server 2025, CREATE SYNONYM s fails with error 2714 while
// the table s exists, and so does CREATE TABLE s while the synonym s does.
func objectNamesOf(held schemaNames, nodes []ast.Node, names func(ast.Node) []string) {
	for _, node := range nodes {
		for _, name := range names(node) {
			leaf := name
			if ref, ok := tableref.Parse(name); ok {
				leaf = ref.Name
			}
			held.add(name, leaf)
		}
	}
}

// createdObjectNames answers the name of the table, view, routine or
// sequence node creates, schema-qualified as the node writes it.
func createdObjectNames(node ast.Node) []string {
	switch node := node.(type) {
	case *ast.CreateTableNode:
		return []string{node.Name}
	case *ast.CreateViewNode:
		return []string{node.Name}
	case *ast.CreateMaterializedViewNode:
		return []string{node.Name}
	case *ast.CreateFunctionNode:
		return []string{node.Name}
	case *ast.CreateSequenceNode:
		return []string{sequenceName(node.Schema, node.Name)}
	default:
		return nil
	}
}

// droppedObjectNames answers the names of the tables, views, routines or
// sequences node drops. Every common drop of such an object runs before the
// reclaim window, and the ones ahead of the creation window before every
// feature create.
func droppedObjectNames(node ast.Node) []string {
	switch node := node.(type) {
	case *ast.DropTableNode:
		if len(node.Names) > 0 {
			return node.Names
		}
		return []string{node.Name}
	case *ast.DropViewNode:
		return []string{node.Name}
	case *ast.DropMaterializedViewNode:
		return []string{node.Name}
	case *ast.DropFunctionNode:
		var names []string
		for _, target := range node.Targets() {
			names = append(names, target.Name)
		}
		return names
	case *ast.DropSequenceNode:
		return []string{sequenceName(node.Schema, node.Name)}
	default:
		return nil
	}
}

// sequenceName is the name of a sequence a node writes in schema, qualified
// where the node states the schema apart from the name.
func sequenceName(schema, name string) string {
	if schema == "" {
		return name
	}
	return tableref.Canonical(schema, name)
}

// constraintNamesFreed answers the names of the constraints diff removes on
// dialect, each in the schema of its table: the ones it drops by name, and
// every constraint and named DEFAULT of a table it drops, as the comparison
// read the table or, in a rollback, as the forward plan created it. A table
// with a key column whose read lists no primary key frees the name the render
// writes for a key nobody named ([schemaprep.DerivedPrimaryKeyName]) too,
// since a table the forward plan created carries its key on the column. A
// read that lists the key frees the name it lists, and nothing holds the
// derived one: measured on SQL Server 2025, a table whose key the server
// named PK__nt__3213E83FD94F154F holds no nt_pkey, and a synonym nt_pkey
// that a new view reads is created ahead of the view, before the table goes.
// A constraint ahead lists is left out: it goes ahead of the views
// ([Planner.constraintsDroppedAhead]), so nothing has to wait for it.
func constraintNamesFreed(builder objectidentity.Builder, diff *difftypes.SchemaDiff, dialect string, ahead map[difftypes.ConstraintIdentity]struct{}) schemaNames {
	freed := newSchemaNames(builder)
	for _, removal := range diff.ConstraintsRemoved {
		if _, early := ahead[removal.Identity]; !early {
			freed.add(removal.TableName, removal.Name)
		}
	}
	for _, removal := range diff.TablesRemoved {
		for _, constraint := range removal.Current.Constraints {
			freed.add(removal.Name, constraint.Name)
		}
		for _, column := range removal.Current.Table.Columns {
			freed.add(removal.Name, column.DefaultConstraintName)
		}
		derived, writes := schemaprep.DerivedPrimaryKeyName(removal.Name, dialect)
		if writes && slices.ContainsFunc(removal.Current.Table.Columns, func(column catalog.Column) bool { return column.IsPrimaryKey }) &&
			!slices.ContainsFunc(removal.Current.Constraints, listedPrimaryKey) {
			freed.add(removal.Name, derived)
		}
	}
	return freed
}

// listedPrimaryKey reports a primary key a read lists under a name.
func listedPrimaryKey(constraint catalog.Constraint) bool {
	return strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") && strings.TrimSpace(constraint.Name) != ""
}

// constraintsDroppedAhead answers the CHECKs and the foreign keys diff
// removes from a table it keeps, whose name a feature object of the desired
// schema holds in the object namespace of the table's schema, on a target
// that keeps constraints in that namespace. A holder declared without a
// schema is in the default one. A constraint of a table the plan drops goes
// with its table: the comparison lists it among the removals too, and dropped
// ahead it adds a DROP CONSTRAINT the DROP TABLE makes needless. A constraint
// the plan adds back under its name needs no case of its own, because the
// declaration check refuses a declared synonym or security policy beside a
// declared constraint of its name. [Planner.dropConstraintsAhead] drops them
// ahead of the views and the feature creations, and the reclaim window does
// not wait for them ([constraintNamesFreed]). Neither kind has dependents, so
// its drop may run that early. Dropped with the other constraint removals,
// after the views, it holds the name until a synonym of that name that a view
// reads has to exist: measured on SQL Server 2025, the reclaim window and the
// read-ahead span then contradict, and the plan is refused with "no order
// creates synonym dbo.s before its reader", for a CHECK and for a foreign key
// alike (stokaro/ptah#7462).
func (p *Planner) constraintsDroppedAhead(diff *difftypes.SchemaDiff) map[difftypes.ConstraintIdentity]struct{} {
	if !p.sharesConstraintNamespace() || diff == nil {
		return nil
	}
	holders := schemaext.SchemaNames(diff.Features.DesiredObjects)
	if len(holders) == 0 {
		return nil
	}
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(p.targetDialect()))
	dropped := make(map[objectidentity.Key]bool, len(diff.TablesRemoved))
	for _, name := range diff.TablesRemoved.Names() {
		dropped[builder.Table(name).Key()] = true
	}
	ahead := make(map[difftypes.ConstraintIdentity]struct{})
	for _, removal := range diff.ConstraintsRemoved {
		kind := strings.TrimSpace(removal.Type)
		if !strings.EqualFold(kind, "CHECK") && !strings.EqualFold(kind, "FOREIGN KEY") || removal.TableName == "" ||
			dropped[builder.Table(removal.TableName).Key()] {
			continue
		}
		names := newSchemaNames(builder)
		names.add(removal.TableName, removal.Name)
		if slices.ContainsFunc(holders, func(holder objectidentity.ID) bool {
			may, _ := names.holds(holder)
			return may
		}) {
			ahead[removal.Identity] = struct{}{}
		}
	}
	return ahead
}

// dropConstraintsAhead appends the drop of each constraint of diff that ahead
// lists ([Planner.constraintsDroppedAhead]), in the order the diff lists
// them, and leaves out each one a set of already lists: a CHECK over a column whose
// type or collation changes is dropped ahead of the column change
// ([Planner.planColumnChangeChecks]), and a foreign key over such a column
// with the column changes too, earlier still. Dropped here too, it ran a
// second DROP CONSTRAINT IF EXISTS that found nothing.
func (p *Planner) dropConstraintsAhead(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	ahead map[difftypes.ConstraintIdentity]struct{},
	already ...map[difftypes.ConstraintIdentity]struct{},
) []ast.Node {
	if len(ahead) == 0 {
		return result
	}
	dropped := make(constraintplan.Drops, len(ahead))
	for _, set := range already {
		maps.Copy(dropped, set)
	}
	for _, removal := range diff.ConstraintsRemoved {
		if _, early := ahead[removal.Identity]; early {
			result = p.appendConstraintDrop(result, removal, dropped)
		}
	}
	return result
}

// constraintNamesOf answers the table node creates or changes and the
// constraint names it gives on dialect: the named CHECKs and DEFAULTs of its
// columns, its named constraints, and the name the render writes for a
// primary key of a created table nobody named
// ([schemaprep.DerivedPrimaryKeyName]). A DEFAULT is a constraint of its own
// on SQL Server, added under its name in CREATE TABLE, in ADD COLUMN and in
// ADD CONSTRAINT ... DEFAULT ... FOR ([ast.DefaultValue.ConstraintName]), so
// it takes the name as a CHECK does. Measured on SQL Server 2025, CREATE TABLE
// with CONSTRAINT df_x DEFAULT 0 fails with error 2714 beside a synonym df_x.
// A renamed constraint takes its new name: measured on SQL Server 2022,
// sp_rename to df_x beside that synonym fails with error 15335.
func constraintNamesOf(node ast.Node, dialect string) (string, []string) {
	var names []string
	named := func(name string) {
		if strings.TrimSpace(name) != "" {
			names = append(names, name)
		}
	}
	switch node := node.(type) {
	case *ast.CreateTableNode:
		for _, column := range node.Columns {
			named(column.CheckName)
			named(defaultConstraintName(column.Default))
		}
		for _, constraint := range node.Constraints {
			named(constraint.Name)
		}
		if derived, writes := schemaprep.DerivedPrimaryKeyName(node.Name, dialect); writes && unnamedCreatedKey(node) {
			named(derived)
		}
		return node.Name, names
	case *ast.AlterTableNode:
		for _, operation := range node.Operations {
			switch operation := operation.(type) {
			case *ast.AddColumnOperation:
				if operation.Column != nil {
					named(operation.Column.CheckName)
					named(defaultConstraintName(operation.Column.Default))
				}
			case *ast.AlterColumnOperation:
				if operation.Action == ast.AlterColumnSetDefault {
					named(defaultConstraintName(operation.Default))
				}
			case *ast.AddConstraintOperation:
				if operation.Constraint != nil {
					named(operation.Constraint.Name)
				}
			case *ast.RenameConstraintOperation:
				named(operation.To)
			}
		}
		return node.Name, names
	default:
		return "", nil
	}
}

// defaultConstraintName is the name a column default is added under, empty
// for no default and for one the server names.
func defaultConstraintName(value *ast.DefaultValue) string {
	if value == nil {
		return ""
	}
	return value.ConstraintName
}

// unnamedCreatedKey reports whether table declares a primary key nobody
// named, on a column or as a constraint, whose name the server did not choose
// ([ast.CreateTableNode.PrimaryKeyServerNamed]).
func unnamedCreatedKey(table *ast.CreateTableNode) bool {
	if table.PrimaryKeyServerNamed {
		return false
	}
	for _, column := range table.Columns {
		if column != nil && column.Primary {
			return !slices.ContainsFunc(table.Constraints, namedPrimaryKey)
		}
	}
	return slices.ContainsFunc(table.Constraints, func(constraint *ast.ConstraintNode) bool {
		return constraint != nil && constraint.Type == ast.PrimaryKeyConstraint && strings.TrimSpace(constraint.Name) == ""
	})
}

// namedPrimaryKey reports a PRIMARY KEY constraint that carries a name.
func namedPrimaryKey(constraint *ast.ConstraintNode) bool {
	return constraint != nil && constraint.Type == ast.PrimaryKeyConstraint && strings.TrimSpace(constraint.Name) != ""
}

func hasFeatureChanges(diff *difftypes.SchemaDiff) bool {
	return len(diff.FeatureChanges) > 0 || slices.ContainsFunc(diff.TablesModified, func(table difftypes.TableDiff) bool {
		return len(table.FeatureChanges) > 0
	})
}
