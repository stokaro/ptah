// Package keyrename places the in-place renames of primary keys in a finished
// plan.
//
// A planner renames a key among the constraints it adds, after the tables it
// creates and before the tables it drops. On a server where a key's name is
// taken in the whole schema, either of them can hold the name on one side of the
// rename: a dropped table keeps the name the key takes until its DROP TABLE, and
// a created table takes the name the key gives up before the rename runs.
// Measured on Oracle Free 23.26, the rename answers ORA-02264, and on PostgreSQL
// 18.7 and YugabyteDB 2026.1.2.0 `relation "k2" already exists`. [Place] moves
// the rename to where the name is free.
//
// Which rename goes ahead of which is settled before the plan is built, by
// [ptah.run/internal/constraintscope.OrderPrimaryKeyRenames].
package keyrename

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/pgname"
	"ptah.run/internal/tableref"
)

// Namespace says which other names the name of a primary key has to differ from.
type Namespace uint8

const (
	// Constraints is a namespace of every constraint of the schema, whatever
	// its type, as on SQL Server. The index behind a key has the name of the key
	// and shares it with the indexes of its table.
	Constraints Namespace = iota
	// ConstraintsAndTheirIndexes is a namespace of every constraint of the
	// schema beside one of its indexes, as on Oracle. A key's index has the name
	// the key was created with, and RENAME CONSTRAINT leaves it: a key or an
	// index that takes the name the renamed key gives up needs the index renamed
	// too ([ast.RenameConstraintOperation.Index]).
	ConstraintsAndTheirIndexes
	// Relations is the namespace of tables, views, sequences and indexes, which
	// holds a key through its index, as on PostgreSQL and YugabyteDB. A CHECK and
	// a foreign key have no index, and share names with the other constraints of
	// their table alone.
	Relations
	// TableIndexes is the namespace of the indexes of one table, the ones behind
	// its keys included, as on CockroachDB. A constraint shares names with the
	// other constraints of its table, whatever their types.
	TableIndexes
)

// Place returns nodes with each in-place rename of a primary key after the
// statement that frees the name it takes and before the statement that takes the
// name it gives up. A rename stays where the planner wrote it while both hold
// there. A plan that frees the one name after it takes the other has no place for
// the rename and is refused, since nothing of it has run yet.
func Place(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics, namespace Namespace) ([]ast.Node, error) {
	plan := newPlan(nodes, diff, semantics, namespace)
	if len(plan.renames) == 0 {
		return nodes, nil
	}
	if err := plan.bound(); err != nil {
		return nil, err
	}
	return plan.placed(), nil
}

// names is the constraint and relation names a statement takes, and the ones it
// frees, each keyed by [plan.inSchema] or [plan.inTable].
type names struct{ takes, frees []string }

// rename is one key rename of a plan. at is its index among the nodes, after the
// index of the statement that frees the name it takes, and before that of the
// statement that takes the name it gives up. freed and taken are those two names:
// its own, or the one of another rename of its chain that bounds it. from and to
// are the keys the key and its index hold the two names by.
type rename struct {
	at, after, before int
	freed, taken      string
	table             string
	operation         *ast.RenameConstraintOperation
	from, to          []string
}

type plan struct {
	nodes     []ast.Node
	diff      *difftypes.SchemaDiff
	semantics identifier.Semantics
	namespace Namespace
	renames   []*rename
	// dropped holds the names a dropped table held, by its identity key.
	dropped map[string][]string
	// unread marks, by the same key, a dropped table whose names the plan does not
	// know. The rollback of a created table has one where the projection of the
	// table stopped.
	unread map[string]bool
}

func newPlan(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics, namespace Namespace) *plan {
	p := &plan{nodes: nodes, diff: diff, semantics: semantics, namespace: namespace}
	if diff == nil {
		return p
	}
	renamed := make(map[difftypes.ConstraintIdentity]bool)
	for _, add := range diff.ConstraintsAdded {
		if constraintscope.PrimaryKeyRename(add) {
			renamed[constraintscope.Identity(semantics, add.TableName, add.RenamedFrom)] = true
		}
	}
	if len(renamed) == 0 {
		return p
	}
	for at, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok || len(alter.Operations) != 1 {
			continue
		}
		operation, ok := alter.Operations[0].(*ast.RenameConstraintOperation)
		if !ok || !renamed[constraintscope.Identity(semantics, alter.Name, operation.From)] {
			continue
		}
		p.renames = append(p.renames, &rename{
			at: at, after: -1, before: len(nodes), freed: operation.To, taken: operation.From, table: alter.Name, operation: operation,
			from: p.constraint(alter.Name, operation.From, "PRIMARY KEY"), to: p.constraint(alter.Name, operation.To, "PRIMARY KEY"),
		})
	}
	p.dropped, p.unread = p.droppedTableNames(), make(map[string]bool)
	for _, removal := range diff.TablesRemoved {
		if removal.Current.Table.Name == "" {
			p.unread[semantics.QualifiedTableIdentityKey(removal.Name)] = true
		}
	}
	return p
}

// droppedTableNames holds, for each table the plan drops, the names that leave with
// it.
func (p *plan) droppedTableNames() map[string][]string {
	dropped := make(map[string][]string, len(p.diff.TablesRemoved))
	for _, removal := range p.diff.TablesRemoved {
		var held []string
		for _, constraint := range removal.Current.Constraints {
			held = append(held, p.constraint(removal.Name, constraint.Name, constraint.Type)...)
		}
		for _, index := range removal.Current.Indexes {
			held = append(held, p.index(removal.Name, index.Name)...)
		}
		dropped[p.semantics.QualifiedTableIdentityKey(removal.Name)] = held
	}
	for _, removal := range p.diff.ConstraintsRemoved {
		table := p.semantics.QualifiedTableIdentityKey(removal.TableName)
		if held, found := dropped[table]; found {
			dropped[table] = append(held, p.constraint(removal.TableName, removal.Name, removal.Type)...)
		}
	}
	return dropped
}

// constraint is the keys a constraint of table holds its name by. constraintType is
// its type as a diff writes it.
func (p *plan) constraint(table, name, constraintType string) []string {
	if name == "" {
		return nil
	}
	kind := strings.ToUpper(strings.TrimSpace(constraintType))
	indexed := kind != "CHECK" && kind != "FOREIGN KEY"
	var keys []string
	if p.namespace == Constraints || p.namespace == ConstraintsAndTheirIndexes || p.namespace == Relations && indexed {
		keys = append(keys, p.inSchema(table, name))
	}
	if indexed && (p.namespace == Constraints || p.namespace == TableIndexes) {
		keys = append(keys, p.inTable(table, name))
	}
	if p.namespace == Relations || p.namespace == TableIndexes {
		keys = append(keys, p.amongConstraints(table, name))
	}
	return keys
}

// index is the key an index of table holds its name by.
func (p *plan) index(table, name string) []string {
	switch {
	case name == "":
		return nil
	case p.namespace == Constraints, p.namespace == TableIndexes:
		return []string{p.inTable(table, name)}
	default:
		return []string{p.inSchema(table, name)}
	}
}

// relation is the key a table, a view or a sequence holds its name by, where it
// shares names with a key's index.
func (p *plan) relation(name string) []string {
	if p.namespace != Relations {
		return nil
	}
	bare := name
	if ref, ok := tableref.Parse(name); ok {
		bare = ref.Name
	}
	return []string{p.inSchema(name, bare)}
}

// inSchema is name in the schema of table, as the target compares it.
func (p *plan) inSchema(table, name string) string {
	schema := p.semantics.DefaultSchema
	if ref, ok := tableref.Parse(table); ok && ref.Schema != "" {
		schema = ref.Schema
	}
	return "schema\x00" + p.semantics.TableIdentityKey(schema) + "\x00" + p.semantics.IndexIdentityKey(name)
}

// inTable is name among the indexes of table, as the target compares it.
func (p *plan) inTable(table, name string) string {
	return "table\x00" + p.semantics.QualifiedTableIdentityKey(table) + "\x00" + p.semantics.IndexIdentityKey(name)
}

// amongConstraints is name among the constraints of table, as the target compares
// it.
func (p *plan) amongConstraints(table, name string) string {
	return "constraint\x00" + p.semantics.QualifiedTableIdentityKey(table) + "\x00" + p.semantics.IndexIdentityKey(name)
}

// shared reports whether two sets of keys have one in common.
func shared(a, b []string) bool {
	return slices.ContainsFunc(a, func(key string) bool { return slices.Contains(b, key) })
}

// bound finds, for each rename, the statements it has to stand between.
func (p *plan) bound() error {
	moving := make(map[int]bool, len(p.renames))
	for _, rename := range p.renames {
		moving[rename.at] = true
	}
	for at, node := range p.nodes {
		if moving[at] {
			continue
		}
		written := p.names(node)
		for _, rename := range p.renames {
			if rename.after < 0 && shared(written.frees, rename.to) {
				rename.after = at
			}
			if rename.before == len(p.nodes) && shared(written.takes, rename.from) {
				rename.before = at
			}
		}
	}
	p.boundChains()
	for _, rename := range p.renames {
		if rename.after >= rename.before {
			return p.refusal(rename)
		}
	}
	p.waitForUnreadTables()
	return nil
}

// waitForUnreadTables puts each rename after the last dropped table in front of its
// other bound whose names the plan does not know, because that table can hold the
// name the key takes.
func (p *plan) waitForUnreadTables() {
	for at, node := range p.nodes {
		drop, ok := node.(*ast.DropTableNode)
		if !ok || !slices.ContainsFunc(drop.TableNames(), func(table string) bool {
			return p.unread[p.semantics.QualifiedTableIdentityKey(table)]
		}) {
			continue
		}
		for _, rename := range p.renames {
			if at < rename.before {
				rename.after = max(rename.after, at)
			}
		}
	}
}

// boundChains holds each rename to the bounds of the others of its chain. A rename
// that takes the name another one gives up goes after it, which the order of the
// plan says already, so each of the two has to fit beside the other's bounds as well.
func (p *plan) boundChains() {
	for i, later := range p.renames {
		for _, earlier := range p.renames[:i] {
			if shared(earlier.from, later.to) && earlier.after > later.after {
				later.after, later.freed = earlier.after, earlier.freed
			}
		}
	}
	for i, earlier := range slices.Backward(p.renames) {
		for _, later := range p.renames[i+1:] {
			if shared(earlier.from, later.to) && later.before < earlier.before {
				earlier.before, earlier.taken = later.before, later.taken
			}
		}
	}
}

// placed is the nodes with every rename where its bounds let it stand.
func (p *plan) placed() []ast.Node {
	moving := make(map[int]bool, len(p.renames))
	ahead := make(map[int][]ast.Node)
	for _, rename := range p.renames {
		moving[rename.at] = true
		slot := min(max(rename.at, rename.after+1), rename.before)
		ahead[slot] = append(ahead[slot], p.nodes[rename.at])
	}
	p.renameIndexes()
	result := make([]ast.Node, 0, len(p.nodes))
	for at := range len(p.nodes) + 1 {
		result = append(result, ahead[at]...)
		if at < len(p.nodes) && !moving[at] {
			result = append(result, p.nodes[at])
		}
	}
	return result
}

// renameIndexes asks for the index of a key to be renamed along where a later
// statement needs the name the index would keep: one that builds an index under it,
// or the rename of another index to it.
func (p *plan) renameIndexes() {
	if p.namespace != ConstraintsAndTheirIndexes {
		return
	}
	needed := make([]bool, len(p.renames))
	for i, rename := range p.renames {
		needed[i] = slices.ContainsFunc(p.nodes, func(node ast.Node) bool { return p.takesIndex(node, rename.from) })
	}
	for i, rename := range slices.Backward(p.renames) {
		for later := i + 1; later < len(p.renames) && !needed[i]; later++ {
			needed[i] = needed[later] && shared(rename.from, p.renames[later].to)
		}
		rename.operation.Index = needed[i]
	}
}

// refusal names the two statements that leave the rename no place.
func (p *plan) refusal(rename *rename) error {
	frees := described(p.nodes[rename.after], fmt.Sprintf("drops constraint %q of table", rename.freed))
	takes := described(p.nodes[rename.before], fmt.Sprintf("adds constraint %q to table", rename.taken))
	return fmt.Errorf(
		"%w: the plan renames primary key %q of table %q to %q, which has to wait until the plan %s and the name %q is free, "+
			"and the plan %s before that, which needs the name %q; make the change in two migrations, the first of which %s",
		ptaherr.ErrInvalidSchemaDiff, rename.operation.From, rename.table, rename.operation.To, frees, rename.freed, takes, rename.taken, frees,
	)
}

// described says what a statement that frees or takes a name does, in the words
// altering where it changes a table.
func described(node ast.Node, altering string) string {
	switch node := node.(type) {
	case *ast.CreateTableNode:
		return fmt.Sprintf("creates table %q", node.Name)
	case *ast.DropTableNode:
		return fmt.Sprintf("drops table %q", strings.Join(node.TableNames(), ", "))
	case *ast.IndexNode:
		return fmt.Sprintf("creates index %q", node.Name)
	case *ast.DropIndexNode:
		return fmt.Sprintf("drops index %q", node.Name)
	case *ast.AlterTableNode:
		return fmt.Sprintf("%s %q", altering, node.Name)
	case *ast.CreateViewNode:
		return fmt.Sprintf("creates view %q", node.Name)
	case *ast.DropViewNode:
		return fmt.Sprintf("drops view %q", node.Name)
	case *ast.CreateMaterializedViewNode:
		return fmt.Sprintf("creates materialized view %q", node.Name)
	case *ast.DropMaterializedViewNode:
		return fmt.Sprintf("drops materialized view %q", node.Name)
	case *ast.CreateSequenceNode:
		return fmt.Sprintf("creates sequence %q", node.Name)
	case *ast.DropSequenceNode:
		return fmt.Sprintf("drops sequence %q", node.Name)
	default:
		return "changes an object"
	}
}

// names is what a statement does to the names of the schema's namespace.
func (p *plan) names(node ast.Node) names {
	switch node := node.(type) {
	case *ast.CreateTableNode:
		return names{takes: p.createdTableNames(node)}
	case *ast.DropTableNode:
		var written names
		for _, table := range node.TableNames() {
			written.frees = append(written.frees, p.dropped[p.semantics.QualifiedTableIdentityKey(table)]...)
			written.frees = append(written.frees, p.relation(table)...)
		}
		return written
	case *ast.AlterTableNode:
		return p.alteredNames(node)
	case *ast.IndexNode:
		return names{takes: p.index(node.Table, node.Name)}
	case *ast.DropIndexNode:
		return names{frees: p.index(node.Table, node.Name)}
	case *ast.CreateViewNode:
		return names{takes: p.relation(node.Name)}
	case *ast.DropViewNode:
		return names{frees: p.relation(node.Name)}
	case *ast.CreateMaterializedViewNode:
		return names{takes: p.relation(node.Name)}
	case *ast.DropMaterializedViewNode:
		return names{frees: p.relation(node.Name)}
	case *ast.CreateSequenceNode:
		return names{takes: p.relation(tableref.Canonical(node.Schema, node.Name))}
	case *ast.DropSequenceNode:
		return names{frees: p.relation(tableref.Canonical(node.Schema, node.Name))}
	default:
		return names{}
	}
}

// createdTableNames is the names a CREATE TABLE takes: the table's own, those of
// its constraints, and the name PostgreSQL gives a key written without one.
func (p *plan) createdTableNames(node *ast.CreateTableNode) []string {
	taken := p.relation(node.Name)
	for _, constraint := range node.Constraints {
		if constraint != nil {
			taken = append(taken, p.constraintNames(node.Name, constraint)...)
		}
	}
	if slices.ContainsFunc(node.Columns, func(column *ast.ColumnNode) bool { return column != nil && column.Primary }) {
		taken = append(taken, p.constraintNames(node.Name, ast.NewPrimaryKeyConstraint())...)
	}
	return taken
}

// constraintNames is the keys a constraint a statement adds to table takes.
func (p *plan) constraintNames(table string, constraint *ast.ConstraintNode) []string {
	name := constraint.Name
	if name == "" && p.namespace == Relations && constraint.Type == ast.PrimaryKeyConstraint {
		name = unnamedKeyName(table)
	}
	return p.constraint(table, name, constraint.Type.String())
}

// unnamedKeyName is the name PostgreSQL gives the primary key of table when the
// statement names none.
func unnamedKeyName(table string) string {
	if ref, ok := tableref.Parse(table); ok {
		table = ref.Name
	}
	return pgname.Object(table, "", "pkey")
}

// alteredNames is the names an ALTER TABLE takes and frees. A dropped column
// takes the constraints over it along.
func (p *plan) alteredNames(node *ast.AlterTableNode) names {
	var written names
	for _, operation := range node.Operations {
		switch operation := operation.(type) {
		case *ast.AddConstraintOperation:
			if operation.Constraint != nil {
				written.takes = append(written.takes, p.constraintNames(node.Name, operation.Constraint)...)
			}
		case *ast.DropConstraintOperation:
			written.frees = append(written.frees, p.constraint(node.Name, operation.ConstraintName, p.removedType(node.Name, operation.ConstraintName))...)
		case *ast.RenameConstraintOperation:
			held := p.removedType(node.Name, operation.From)
			written.takes = append(written.takes, p.constraint(node.Name, operation.To, held)...)
			written.frees = append(written.frees, p.constraint(node.Name, operation.From, held)...)
		case *ast.DropColumnOperation:
			written.frees = append(written.frees, p.namesOverColumn(node.Name, operation.ColumnName)...)
		}
	}
	return written
}

// removedType is the type of the constraint the diff removes from table under
// name, and empty where it lists none.
func (p *plan) removedType(table, name string) string {
	identity := constraintscope.Identity(p.semantics, table, name)
	for _, removal := range p.diff.ConstraintsRemoved {
		if removal.Identity == identity {
			return removal.Type
		}
	}
	return ""
}

// namesOverColumn is the names of the constraints the diff removes that list a
// column of table.
func (p *plan) namesOverColumn(table, column string) []string {
	var held []string
	tableKey, columnKey := p.semantics.QualifiedTableIdentityKey(table), p.semantics.ColumnIdentityKey(column)
	for _, removal := range p.diff.ConstraintsRemoved {
		if p.semantics.QualifiedTableIdentityKey(removal.TableName) == tableKey &&
			slices.ContainsFunc(removal.Columns, func(listed string) bool { return p.semantics.ColumnIdentityKey(listed) == columnKey }) {
			held = append(held, p.constraint(table, removal.Name, removal.Type)...)
		}
	}
	return held
}

// takesIndex reports whether a statement builds an index under the name keys are of,
// by itself or behind a key.
func (p *plan) takesIndex(node ast.Node, keys []string) bool {
	indexed := func(table string, constraint *ast.ConstraintNode) bool {
		return constraint != nil && (constraint.Type == ast.PrimaryKeyConstraint || constraint.Type == ast.UniqueConstraint) &&
			shared(p.constraintNames(table, constraint), keys)
	}
	switch node := node.(type) {
	case *ast.IndexNode:
		return shared(p.index(node.Table, node.Name), keys)
	case *ast.CreateTableNode:
		return slices.ContainsFunc(node.Constraints, func(constraint *ast.ConstraintNode) bool { return indexed(node.Name, constraint) })
	case *ast.AlterTableNode:
		return slices.ContainsFunc(node.Operations, func(operation ast.AlterOperation) bool {
			add, ok := operation.(*ast.AddConstraintOperation)
			return ok && indexed(node.Name, add.Constraint)
		})
	default:
		return false
	}
}
