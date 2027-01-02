package sqlschema

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerorder"
)

// A CREATE statement with a guard may name an object that already exists, and
// the guard says what the server does then. IF NOT EXISTS skips the whole
// statement, so the first declaration stands with nothing of the second: not
// its columns, keys or indexes. OR REPLACE replaces the earlier definition with
// its own. Measured on PostgreSQL 15.19 for a table, a sequence, an index, a
// materialized view, a view, a function, a procedure and a trigger.
//
// Whether a name is in use is the server's question, so the statements the
// stored-name pass found skipped are the ones the conversion skips
// ([Document.skips]). On a dialect whose namespaces it follows whole, the
// PostgreSQL family, a view or a sequence takes a table's name, a serial column
// takes its sequence's, and an unnamed key takes its index's. On the other
// dialects it follows the kinds that share the tables' namespace
// ([storedNames.followShared]). The conversion also looks for an object it
// already declared: any table, view, materialized view or sequence of the name
// where the dialect's descriptor says those share one namespace, as on
// CockroachDB, and a table or a sequence of the statement's own kind on the
// other dialects.
//
// The earlier declaration is looked for in the statements of this read and in
// the earlier files of the document, the files of a schema directory or the
// other sources of one load, and an OR REPLACE replaces it where it is. What
// the server keeps of an object it replaces, its comment, stays when the new
// statement sets none.

// appendGuardedCreateTable converts node unless the server skips it.
func appendGuardedCreateTable(database *schemamodel.Database, document *Document, node *ast.CreateTableNode, sourcePlatform string) error {
	if skipsCreateTable(database, document, node, sourcePlatform) {
		return document.refuseSkippedRename(node)
	}
	if document.checkCrossFile && !sharesTableNames(sourcePlatform) && !cutsNames(sourcePlatform) &&
		resolveTable([]*schemamodel.Database{document.base}, ToTable(node, sourcePlatform).QualifiedName(), sourcePlatform) != nil {
		return fmt.Errorf("%w: table %q already exists", ErrNameInUse, node.Name)
	}
	if node.SelectBody != "" {
		return queryTableRefusal("CREATE TABLE "+node.Name, node.Name)
	}
	if node.StructureFrom != "" {
		return appendTableCopy(database, document, node, sourcePlatform)
	}
	return appendCreateTable(database, document, node, sourcePlatform)
}

// appendSequence records the sequence node declares, with its owner, unless
// the server skips the statement. NONE explicitly detaches an existing owner.
//
// The owner is read only where the statement runs. Measured on PostgreSQL
// 16.16, 17.11 and 18.6, a CREATE SEQUENCE IF NOT EXISTS of a sequence that
// exists is skipped with a notice whatever its OWNED BY names, a column without
// its table and one of a table in another schema included.
func appendSequence(database *schemamodel.Database, document *Document, node *ast.CreateSequenceNode, sourcePlatform string) error {
	sequence := toSequence(node, sourcePlatform)
	if skipsCreateSequence(database, document, node, sequence, sourcePlatform) {
		return nil
	}
	switch node.OwnedBy {
	case "NONE":
		sequence.OwnedBy = "NONE"
	case "":
	default:
		owner, err := readOwner(database, document, "CREATE SEQUENCE "+schemaQualified(node.Schema, node.Name),
			sequence.Schema, node.OwnedBy, sourcePlatform)
		if err != nil {
			return err
		}
		sequence.OwnedBy = owner
	}
	database.Sequences = append(database.Sequences, sequence)
	return nil
}

// appendFunction records the routine node declares, in the place of the one
// it replaces.
func appendFunction(database *schemamodel.Database, document *Document, node *ast.CreateFunctionNode, sourcePlatform string) {
	function := toFunction(node, sourcePlatform)
	if !node.Replace || !replaceFunction(declaredIn(database, document), function, sourcePlatform) {
		database.Functions = append(database.Functions, function)
	}
}

// appendTrigger records the trigger node declares, in the place of the one it
// replaces.
//
// A trigger order clause, FOLLOWS or PRECEDES, places the trigger among the
// ones this read declared before it, as the server places it
// ([triggerorder.Placed]).
func appendTrigger(database *schemamodel.Database, document *Document, node *ast.CreateTriggerNode, sourcePlatform string) {
	trigger := toTrigger(node, sourcePlatform)
	if node.Replace && replaceTrigger(declaredIn(database, document), trigger, sourcePlatform, document.nameFolding) {
		return
	}
	clause, other := "", ""
	switch {
	case strings.TrimSpace(node.Follows) != "":
		clause, other = "FOLLOWS", normalizeSQLIdentifier(sourcePlatform, node.Follows)
	case strings.TrimSpace(node.Precedes) != "":
		clause, other = "PRECEDES", normalizeSQLIdentifier(sourcePlatform, node.Precedes)
	}
	database.Triggers = triggerorder.Placed(database.Triggers, trigger, clause, other, strings.ToLower)
}

// appendCreateView records the view node declares, in the place of the one it
// replaces.
//
// On a server whose CREATE OR REPLACE VIEW replaces an object of another kind
// ([descriptor.TableNamespace.ReplaceTakesOtherKinds]), the table or the
// materialized view of the view's name leaves the model first, with what goes
// with it, as a DROP of it would take it out ([removeReplacedRelation]).
func appendCreateView(ctx context.Context, database *schemamodel.Database, document *Document, node *ast.CreateViewNode, sourcePlatform string) error {
	view, err := toView(node, sourcePlatform)
	if err != nil {
		return err
	}
	if skips, err := skipsCreateView(database, document, node, view, sourcePlatform); skips || err != nil {
		return err
	}
	if document.checkCrossFile && !node.Replace && !factsOf(sourcePlatform).tableNamespace.Views && !cutsNames(sourcePlatform) {
		earlier := declaredViews([]*schemamodel.Database{document.base}, sourcePlatform)
		if resolveDeclaredName(sourcePlatform, unqualified(view.Name, sourcePlatform), earlier.names) >= 0 {
			return fmt.Errorf("%w: view %q already exists", ErrNameInUse, view.Name)
		}
	}
	if node.Replace && factsOf(sourcePlatform).tableNamespace.ReplaceTakesOtherKinds {
		if err := removeReplacedRelation(ctx, database, document, node.Name, sourcePlatform); err != nil {
			return err
		}
	}
	if !node.Replace || !replaceView(declaredIn(database, document), view, sourcePlatform) {
		database.Views = append(database.Views, view)
	}
	return nil
}

// removeReplacedRelation takes out of the model the table or the materialized
// view a CREATE OR REPLACE VIEW of written replaces.
//
// Measured on ClickHouse 26.11.9.22: after `CREATE TABLE r1 (id Int32) ENGINE =
// MergeTree ORDER BY id`, three rows inserted and `CREATE OR REPLACE VIEW r1 AS
// SELECT 1 AS x`, system.tables holds r1 as a View alone, a SELECT from r1 reads
// the view's one row, and the table and its three rows are in
// system.dropped_tables, as a DROP TABLE leaves them. A materialized view is
// replaced the same way, with its inner table. A plan from such a file against
// a database that holds the table drops the table in a statement of its own,
// which every apply reports as destructive.
func removeReplacedRelation(ctx context.Context, database *schemamodel.Database, document *Document, written, sourcePlatform string) error {
	if _, declared := findAlterTarget(database, document.base, written, sourcePlatform); declared {
		return applyDropTable(ctx, database, document.base, document, &ast.DropTableNode{Name: written}, sourcePlatform)
	}
	declared := declaredViews(declaredIn(database, document), sourcePlatform)
	index := resolveDeclaredName(sourcePlatform, unqualified(normalizeSQLTableReference(sourcePlatform, written), sourcePlatform), declared.names)
	if index < 0 || !declared.materialized[index] {
		return nil
	}
	return applyViewDrop(ctx, database, document, viewDrop{statement: "CREATE OR REPLACE VIEW", written: written, materialized: true}, sourcePlatform)
}

// declaredIn is the models an earlier declaration may sit in: this read's,
// then the document's earlier files'.
func declaredIn(database *schemamodel.Database, document *Document) []*schemamodel.Database {
	if document == nil || document.base == nil {
		return []*schemamodel.Database{database}
	}
	return []*schemamodel.Database{database, document.base}
}

// skips reports whether the server skips stmt, as the stored-name pass found.
func (d *Document) skips(stmt ast.Node) bool {
	return d != nil && d.names != nil && d.names.skipped[stmt]
}

// followsNames reports whether the stored-name pass alone decides what the
// server skips for this document. On a server that cuts no names the pass
// follows only the tables' namespace ([storedNames.followShared]), so the
// conversion looks for an earlier declaration as well.
func (d *Document) followsNames(sourcePlatform string) bool {
	return d != nil && d.names != nil && d.names.sourcePlatform == sourcePlatform && !d.names.sharedOnly
}

// skipsCreateTable reports whether the server skips node: a CREATE TABLE IF NOT
// EXISTS whose name reaches a table already declared, or any relation
// [holdsRelation] finds, on a dialect the stored-name pass does not follow.
func skipsCreateTable(database *schemamodel.Database, document *Document, node *ast.CreateTableNode, sourcePlatform string) bool {
	if !node.IfNotExists || document.followsNames(sourcePlatform) {
		return false
	}
	declared := declaredIn(database, document)
	qualified := ToTable(node, sourcePlatform).QualifiedName()
	if factsOf(sourcePlatform).statements.RelationsShareNames {
		return holdsRelation(declared, qualified, sourcePlatform)
	}
	return resolveTable(declared, qualified, sourcePlatform) != nil
}

// skipsCreateView reports whether the server skips node, a CREATE VIEW IF NOT
// EXISTS whose name an object declared before it holds, on a dialect the
// stored-name pass does not follow whole: a view or a materialized view, or a
// table or a sequence where the guard skips over every kind. On a server whose
// guard skips a view only over a view
// ([descriptor.TableNamespace.ViewGuardsOwnKinds]) a table or a sequence of the
// name refuses the statement, as the server refuses it.
func skipsCreateView(
	database *schemamodel.Database, document *Document, node *ast.CreateViewNode, view schemamodel.View, sourcePlatform string,
) (bool, error) {
	if !node.IfNotExists || document.followsNames(sourcePlatform) {
		return false, nil
	}
	declared := declaredIn(database, document)
	if resolveDeclaredName(sourcePlatform, unqualified(view.Name, sourcePlatform), declaredViews(declared, sourcePlatform).names) >= 0 {
		return true, nil
	}
	if !holdsRelation(declared, view.Name, sourcePlatform) {
		return false, nil
	}
	if factsOf(sourcePlatform).tableNamespace.ViewGuardsOwnKinds {
		return false, fmt.Errorf("CREATE VIEW IF NOT EXISTS %s: a table or a sequence holds the name, and the server refuses the view over it", node.Name)
	}
	return true, nil
}

// skipsCreateSequence reports whether the server skips a CREATE SEQUENCE IF NOT
// EXISTS of sequence: one declared under the same name in the same schema, or
// any relation [holdsRelation] finds, on a dialect the stored-name pass does
// not follow.
func skipsCreateSequence(database *schemamodel.Database, document *Document, node *ast.CreateSequenceNode, sequence schemamodel.Sequence, sourcePlatform string) bool {
	if !node.IfNotExists || document.followsNames(sourcePlatform) {
		return false
	}
	if factsOf(sourcePlatform).statements.RelationsShareNames {
		return holdsRelation(declaredIn(database, document), schemamodel.QualifyTableName(sequence.Schema, sequence.Name), sourcePlatform)
	}
	key := sequenceKey(sequence, sourcePlatform)
	for _, source := range []*schemamodel.Database{database, document.base} {
		if source == nil {
			continue
		}
		for _, declared := range source.Sequences {
			if sequenceKey(declared, sourcePlatform) == key {
				return true
			}
		}
	}
	return false
}

// holdsRelation reports whether a table, a view, a materialized view or a
// sequence declared in declared holds qualified, on a dialect whose descriptor
// says those kinds share one namespace per schema (RelationsShareNames). A
// guarded CREATE TABLE or CREATE SEQUENCE is skipped there whichever kind
// holds the name: measured on CockroachDB v26.3.2, `CREATE VIEW t AS SELECT 1;
// CREATE TABLE IF NOT EXISTS t (a int)` leaves the view and no table, and a
// lookup among the tables alone plans the table the server never created
// (stokaro/ptah#5042). The default schema is dropped from both sides, so
// `public.t` and `t` are one name.
func holdsRelation(declared []*schemamodel.Database, qualified, sourcePlatform string) bool {
	var names []string
	for _, database := range declared {
		for _, table := range database.Tables {
			names = append(names, unqualified(table.QualifiedName(), sourcePlatform))
		}
		for _, view := range database.Views {
			names = append(names, unqualified(view.Name, sourcePlatform))
		}
		for _, view := range database.MaterializedViews {
			names = append(names, unqualified(view.Name, sourcePlatform))
		}
		for _, sequence := range database.Sequences {
			names = append(names, unqualified(schemamodel.QualifyTableName(sequence.Schema, sequence.Name), sourcePlatform))
		}
	}
	return resolveDeclaredName(sourcePlatform, unqualified(qualified, sourcePlatform), names) >= 0
}

// sequenceKey is the schema and the name a sequence is found by, with the
// dialect's default schema for one written without a schema.
func sequenceKey(sequence schemamodel.Sequence, sourcePlatform string) [2]string {
	schema := sequence.Schema
	if schema == "" {
		schema = factsOf(sourcePlatform).defaultSchema
	}
	return [2]string{schema, sequence.Name}
}

// unqualified drops the dialect's default schema from a qualified name, so
// `public.v` and `v` name one object on PostgreSQL. The schema is compared as
// [resolveDeclaredName] compares names, so `DBO.t` and `t` name one table on
// SQL Server, and a name whose own text holds a dot, `"public.v"`, keeps it.
func unqualified(name, sourcePlatform string) string {
	ref, parsed := tableref.Parse(name)
	if !parsed || !ref.Qualified || !inDefaultSchema(ref.Schema, sourcePlatform) {
		return name
	}
	return schemamodel.QualifyTableName("", ref.Name)
}

// unqualifiedTableName is [unqualified] of table's qualified name, taken from
// the table's schema and name rather than parsed back out of the qualified
// name: a lookup computes it for every table the schema declares.
func unqualifiedTableName(table *schemamodel.Table, sourcePlatform string) string {
	if table.Schema != "" && inDefaultSchema(table.Schema, sourcePlatform) {
		return schemamodel.QualifyTableName("", table.Name)
	}
	return table.QualifiedName()
}

// inDefaultSchema reports whether schema is the dialect's default schema,
// compared as [resolveDeclaredName] compares names. A dialect without a
// default schema has none to be in.
func inDefaultSchema(schema, sourcePlatform string) bool {
	facts := factsOf(sourcePlatform)
	if facts.defaultSchema == "" {
		return false
	}
	if fold := identifier.Comparison(facts.names.Lookup); fold != "" {
		return fold.IdentityKey(schema) == fold.IdentityKey(facts.defaultSchema)
	}
	return schema == facts.defaultSchema
}

// replaceView puts view in the place of the view of its name an earlier
// statement declared, for a CREATE OR REPLACE VIEW, and reports whether there
// was one.
func replaceView(declared []*schemamodel.Database, view schemamodel.View, sourcePlatform string) bool {
	written := unqualified(view.Name, sourcePlatform)
	for _, database := range declared {
		names := make([]string, len(database.Views))
		for i, existing := range database.Views {
			names[i] = unqualified(existing.Name, sourcePlatform)
		}
		if i := resolveDeclaredName(sourcePlatform, written, names); i >= 0 {
			view.Comment = cmp.Or(view.Comment, database.Views[i].Comment)
			database.Views[i] = view
			return true
		}
	}
	return false
}

// replaceFunction puts function in the place of the routine it replaces, for a
// CREATE OR REPLACE FUNCTION or PROCEDURE, or SQL Server's CREATE OR ALTER, and
// reports whether there was one. A routine is found by its kind and its name,
// as the server finds it, and on a server that overloads routines by its
// argument types too: an overload with other arguments is another routine
// there. The comment of the routine replaced stays where the server keeps it.
func replaceFunction(declared []*schemamodel.Database, function schemamodel.Function, sourcePlatform string) bool {
	overloads := routinesOverload(sourcePlatform)
	written := replacementRoutineName(function.Name, sourcePlatform)
	for _, database := range declared {
		var names []string
		var indexes []int
		for i, existing := range database.Functions {
			if existing.IsProcedure() == function.IsProcedure() &&
				(!overloads || routineargs.InputTypes(existing.Parameters) == routineargs.InputTypes(function.Parameters)) {
				names = append(names, replacementRoutineName(existing.Name, sourcePlatform))
				indexes = append(indexes, i)
			}
		}
		if i := replacementRoutineIndex(sourcePlatform, written, names); i >= 0 {
			index := indexes[i]
			if keepsRoutineComment(sourcePlatform) {
				function.Comment = cmp.Or(function.Comment, database.Functions[index].Comment)
			}
			database.Functions[index] = function
			return true
		}
	}
	return false
}

func replacementRoutineIndex(sourcePlatform, written string, names []string) int {
	if factsOf(sourcePlatform).routines == descriptor.RoutineCompoundStatement {
		return slices.Index(names, written)
	}
	return resolveDeclaredName(sourcePlatform, written, names)
}

// MariaDB and MySQL fold routine names independently of database names.
func replacementRoutineName(name, sourcePlatform string) string {
	name = unqualified(name, sourcePlatform)
	if factsOf(sourcePlatform).routines != descriptor.RoutineCompoundStatement {
		return name
	}
	if ref, parsed := tableref.Parse(name); parsed {
		return tableref.Canonical(ref.Schema, mysqlroutine.IdentityKey(ref.Name))
	}
	return name
}

// routinesOverload reports whether the dialect's server tells two routines of
// one name apart by their argument types. The PostgreSQL family does, and its
// routines are written with a quoted body. MySQL 8.4.11, MariaDB 11.8.9 and
// SQL Server 2022 hold one routine per name, measured where the renderer
// refuses two overloads for them; MariaDB 11.8.9 and 12.3.3 take `CREATE OR
// REPLACE PROCEDURE q(a int)` in the place of `q()`.
func routinesOverload(sourcePlatform string) bool {
	return factsOf(sourcePlatform).routines == descriptor.RoutineQuotedBody
}

// keepsRoutineComment reports whether the dialect's server keeps a routine's
// comment through CREATE OR REPLACE. PostgreSQL replaces the routine in place,
// and its comment stays. The MySQL family's routines are written as compound
// statements, and MariaDB 11.8.9 and 12.3.3 drop the comment: `CREATE OR
// REPLACE FUNCTION f()` after `CREATE FUNCTION f() ... COMMENT 'old'` leaves
// an empty ROUTINE_COMMENT.
func keepsRoutineComment(sourcePlatform string) bool {
	return factsOf(sourcePlatform).routines != descriptor.RoutineCompoundStatement
}

// setTriggerStatus applies the status a status-only node states, Oracle's
// ALTER TRIGGER name ENABLE or DISABLE, to the trigger of that name declared
// before it in database or document. The names are compared as the server
// stores them ([resolveDeclaredName]): `orders_bi` reaches a trigger declared
// as ORDERS_BI and not one declared as "orders_bi". A trigger's name is unique
// in its schema on Oracle, so the name alone finds it. A name no declared
// trigger has is refused: the statement would fail on the server with
// ORA-04080, and dropped here it would leave the trigger in the status the
// file did not mean.
func setTriggerStatus(database *schemamodel.Database, document *Document, node *ast.CreateTriggerNode, sourcePlatform string) error {
	written := identifierPart(sourcePlatform, node.Name)
	for _, declared := range declaredIn(database, document) {
		names := make([]string, len(declared.Triggers))
		for i, trigger := range declared.Triggers {
			names[i] = identifierPart(sourcePlatform, trigger.Name)
		}
		if index := resolveDeclaredName(sourcePlatform, written, names); index >= 0 {
			declared.Triggers[index].Disabled = node.Disabled
			return nil
		}
	}
	return fmt.Errorf("ALTER TRIGGER %s: no trigger of that name is declared before it; declare the trigger, "+
		"or write its status in its CREATE TRIGGER", node.Name)
}

// replaceTrigger puts trigger in the place of the trigger of its name on its
// table, for a CREATE OR REPLACE TRIGGER, and reports whether there was one.
func replaceTrigger(declared []*schemamodel.Database, trigger schemamodel.Trigger, sourcePlatform string, folding catalog.NameFolding) bool {
	if factsOf(sourcePlatform).routines == descriptor.RoutineTransactSQL {
		written := unqualified(trigger.Table, sourcePlatform) + "." + trigger.Name
		for _, database := range declared {
			names := make([]string, len(database.Triggers))
			for i, existing := range database.Triggers {
				names[i] = unqualified(existing.Table, sourcePlatform) + "." + existing.Name
			}
			if i := resolveDeclaredName(sourcePlatform, written, names); i >= 0 {
				trigger.Comment = cmp.Or(trigger.Comment, database.Triggers[i].Comment)
				database.Triggers[i] = trigger
				return true
			}
		}
		return false
	}
	key := TriggerKey(sourcePlatform, folding)
	tableKey := NameKey(sourcePlatform, folding)
	table := tableKey(unqualified(trigger.Table, sourcePlatform))
	name := key(trigger.Name)
	for _, database := range declared {
		for i := range database.Triggers {
			existing := database.Triggers[i]
			if key(existing.Name) == name && tableKey(unqualified(existing.Table, sourcePlatform)) == table {
				trigger.Comment = cmp.Or(trigger.Comment, existing.Comment)
				database.Triggers[i] = trigger
				return true
			}
		}
	}
	return false
}
