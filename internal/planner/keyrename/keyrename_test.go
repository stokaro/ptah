package keyrename_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/planner/keyrename"
)

func rename(table, from, to string) ast.Node {
	return &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{From: from, To: to}}}
}

func addKey(table, name string) ast.Node {
	key := ast.NewPrimaryKeyConstraint("id")
	key.Name = name
	return &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: key}}}
}

func dropConstraint(table, name string) ast.Node {
	return &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.DropConstraintOperation{ConstraintName: name}}}
}

func dropColumn(table, column string) ast.Node {
	return &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.DropColumnOperation{ColumnName: column}}}
}

func createTable(name, key string) ast.Node {
	constraint := ast.NewPrimaryKeyConstraint("id")
	constraint.Name = key
	return ast.NewCreateTable(name).AddConstraint(constraint)
}

// steps names each node by what it does, in order.
func steps(nodes []ast.Node) []string {
	var named []string
	for _, node := range nodes {
		switch node := node.(type) {
		case *ast.CreateTableNode:
			named = append(named, "create "+node.Name)
		case *ast.DropTableNode:
			named = append(named, "drop "+strings.Join(node.TableNames(), ","))
		case *ast.IndexNode:
			named = append(named, "index "+node.Name)
		case *ast.DropIndexNode:
			named = append(named, "drop index "+node.Name)
		case *ast.AlterTableNode:
			named = append(named, step(node))
		}
	}
	return named
}

func step(node *ast.AlterTableNode) string {
	switch operation := node.Operations[0].(type) {
	case *ast.RenameConstraintOperation:
		return map[bool]string{false: "", true: "+index "}[operation.Index] + operation.From + "->" + operation.To
	case *ast.DropConstraintOperation:
		return "drop constraint " + operation.ConstraintName
	case *ast.DropColumnOperation:
		return "drop column " + operation.ColumnName
	default:
		return fmt.Sprintf("alter %s", node.Name)
	}
}

// unread stands for the key of a dropped table that the diff does not describe.
const unread = "?"

// diffOf is the diff behind the renames: each one's addition and removal, the
// removals, and the dropped tables, each with one key.
func diffOf(semantics identifier.Semantics, nodes []ast.Node, removed []difftypes.ConstraintRemovalInfo, tables map[string]string) *difftypes.SchemaDiff {
	diff := &difftypes.SchemaDiff{}
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		operation, ok := alter.Operations[0].(*ast.RenameConstraintOperation)
		if !ok {
			continue
		}
		diff.ConstraintsAdded = append(diff.ConstraintsAdded, difftypes.ConstraintAdditionInfo{
			TableName: alter.Name, Name: operation.To, RenamedFrom: operation.From, Type: "PRIMARY KEY", Columns: []string{"id"},
		})
		diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{TableName: alter.Name, Name: operation.From, Type: "PRIMARY KEY"})
	}
	diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, removed...)
	for name, key := range tables {
		if key == unread {
			diff.TablesRemoved = append(diff.TablesRemoved, difftypes.TableRemoval{Name: name})
			continue
		}
		diff.TablesRemoved = append(diff.TablesRemoved, difftypes.TableRemoval{Name: name, Current: schemacapture.TableObservation{
			Table: catalog.Table{Name: name}, Constraints: []catalog.Constraint{{Name: key, TableName: name, Type: "PRIMARY KEY"}},
		}})
	}
	constraintscope.Normalize(diff, semantics)
	return diff
}

func TestPlace_PutsARenameWhereItsNameIsFree(t *testing.T) {
	unique := []difftypes.ConstraintRemovalInfo{{TableName: "b", Name: "k2", Type: "UNIQUE", Columns: []string{"u"}}}
	check := []difftypes.ConstraintRemovalInfo{{TableName: "b", Name: "k2", Type: "CHECK", Columns: []string{"u"}}}
	tests := []struct {
		name, dialect string
		namespace     keyrename.Namespace
		nodes         []ast.Node
		removed       []difftypes.ConstraintRemovalInfo
		dropped       map[string]string
		want          []string
	}{
		{
			name: "nothing holds the names", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{createTable("c", "c_pkey"), rename("a", "k1", "k2"), ast.NewDropTable("b")}, dropped: map[string]string{"b": "other"},
			want: []string{"create c", "k1->k2", "drop b"},
		},
		{
			name: "after the table that holds the name", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{rename("a", "k1", "k2"), ast.NewDropTable("c"), ast.NewDropTable("b")}, dropped: map[string]string{"b": "K2", "c": "k9"},
			want: []string{"drop c", "drop b", "k1->k2"},
		},
		{
			name: "before the table that takes the name, whose index takes the one of the key", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{createTable("b", "k1"), rename("a", "k1", "k2")},
			want:  []string{"+index k1->k2", "create b"},
		},
		{
			name: "before the table that takes the name on PostgreSQL, where the rename takes the index along", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{createTable("b", "k1"), rename("a", "k1", "k2")},
			want:  []string{"k1->k2", "create b"},
		},
		{
			name: "before the table whose unnamed key takes the name", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{createTable("b", ""), rename("a", "b_pkey", "k2")},
			want:  []string{"b_pkey->k2", "create b"},
		},
		{
			name: "after the dropped table of that name", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{rename("a", "k1", "b"), ast.NewDropTable("b")}, dropped: map[string]string{"b": "b_pkey"},
			want: []string{"drop b", "k1->b"},
		},
		{
			name: "a table name is no constraint name on Oracle", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{rename("a", "k1", "b"), ast.NewDropTable("b")}, dropped: map[string]string{"b": "b_pkey"},
			want: []string{"k1->b", "drop b"},
		},
		{
			name: "before the index that takes the name", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{ast.NewIndex("k1", "b", "u"), rename("a", "k1", "k2")},
			want:  []string{"k1->k2", "index k1"},
		},
		{
			name: "an index name is no constraint name on SQL Server", dialect: "sqlserver", namespace: keyrename.Constraints,
			nodes: []ast.Node{ast.NewIndex("k1", "b", "u"), rename("a", "k1", "k2")},
			want:  []string{"index k1", "k1->k2"},
		},
		{
			name: "before the index of the table that takes the name on CockroachDB", dialect: "cockroachdb", namespace: keyrename.TableIndexes,
			nodes: []ast.Node{ast.NewIndex("k1", "a", "u"), rename("a", "k1", "k2")},
			want:  []string{"k1->k2", "index k1"},
		},
		{
			name: "an index of another table takes no name on CockroachDB", dialect: "cockroachdb", namespace: keyrename.TableIndexes,
			nodes: []ast.Node{ast.NewIndex("k1", "b", "u"), createTable("c", "k1"), rename("a", "k1", "k2")},
			want:  []string{"index k1", "create c", "k1->k2"},
		},
		{
			name: "before the index of the table that takes the name on SQL Server", dialect: "sqlserver", namespace: keyrename.Constraints,
			nodes: []ast.Node{ast.NewIndex("k1", "a", "u"), rename("a", "k1", "k2")},
			want:  []string{"k1->k2", "index k1"},
		},
		{
			name: "after the index of the table that has the name on SQL Server", dialect: "sqlserver", namespace: keyrename.Constraints,
			nodes: []ast.Node{rename("a", "k1", "k2"), ast.NewDropIndex("k2").SetTable("a")},
			want:  []string{"drop index k2", "k1->k2"},
		},
		{
			name: "after the constraint that holds the name", dialect: "postgres", namespace: keyrename.Relations, removed: unique,
			nodes: []ast.Node{rename("a", "k1", "k2"), dropConstraint("b", "k2")},
			want:  []string{"drop constraint k2", "k1->k2"},
		},
		{
			name: "a CHECK of another table holds no name on PostgreSQL", dialect: "postgres", namespace: keyrename.Relations, removed: check,
			nodes: []ast.Node{rename("a", "k1", "k2"), dropConstraint("b", "k2")},
			want:  []string{"k1->k2", "drop constraint k2"},
		},
		{
			name: "after the CHECK of its own table on PostgreSQL", dialect: "postgres", namespace: keyrename.Relations,
			removed: []difftypes.ConstraintRemovalInfo{{TableName: "a", Name: "k2", Type: "CHECK"}},
			nodes:   []ast.Node{rename("a", "k1", "k2"), dropConstraint("a", "k2")},
			want:    []string{"drop constraint k2", "k1->k2"},
		},
		{
			name: "after the foreign key of its own table on CockroachDB", dialect: "cockroachdb", namespace: keyrename.TableIndexes,
			removed: []difftypes.ConstraintRemovalInfo{{TableName: "a", Name: "k2", Type: "FOREIGN KEY"}},
			nodes:   []ast.Node{rename("a", "k1", "k2"), dropConstraint("a", "k2")},
			want:    []string{"drop constraint k2", "k1->k2"},
		},
		{
			name: "after a dropped table the diff does not describe", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{rename("a", "k1", "k2"), ast.NewDropTable("b"), ast.NewDropTable("c")}, dropped: map[string]string{"b": unread, "c": "k9"},
			want: []string{"drop b", "k1->k2", "drop c"},
		},
		{
			name: "before the table that takes the name, whatever an undescribed one holds", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{createTable("c", "k1"), rename("a", "k1", "k2"), ast.NewDropTable("b")}, dropped: map[string]string{"b": unread},
			want: []string{"k1->k2", "create c", "drop b"},
		},
		{
			name: "after the column that takes the constraint along", dialect: "postgres", namespace: keyrename.Relations, removed: unique,
			nodes: []ast.Node{rename("a", "k1", "k2"), dropColumn("b", "v"), dropColumn("b", "u")},
			want:  []string{"drop column v", "drop column u", "k1->k2"},
		},
		{
			name: "a chain stays in order after the table it waits for", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{rename("b", "k2", "k3"), rename("a", "k1", "k2"), ast.NewDropTable("c")}, dropped: map[string]string{"c": "k3"},
			want: []string{"drop c", "k2->k3", "k1->k2"},
		},
		{
			name: "a chain stays in order before the table that waits for it", dialect: "oracle", namespace: keyrename.Constraints,
			nodes: []ast.Node{createTable("c", "k1"), rename("b", "k2", "k3"), rename("a", "k1", "k2")},
			want:  []string{"k2->k3", "k1->k2", "create c"},
		},
		{
			name: "a chain frees the index names in the same order", dialect: "oracle", namespace: keyrename.ConstraintsAndTheirIndexes,
			nodes: []ast.Node{createTable("c", "k3"), rename("a", "k2", "k1"), rename("b", "k3", "k2"), rename("d", "k5", "k4")},
			want:  []string{"+index k2->k1", "+index k3->k2", "create c", "k5->k4"},
		},
		{
			name: "a name of another schema", dialect: "postgres", namespace: keyrename.Relations,
			nodes: []ast.Node{createTable("app.b", "k1"), rename("a", "k1", "k2")},
			want:  []string{"create app.b", "k1->k2"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect(test.dialect)

			placed, err := keyrename.Place(test.nodes, diffOf(semantics, test.nodes, test.removed, test.dropped), semantics, test.namespace)

			c.Assert(err, qt.IsNil)
			c.Assert(steps(placed), qt.DeepEquals, test.want)
		})
	}
}

// A plan that frees the name a key takes after another statement takes the name the
// key gives up has no place for the rename.
func TestPlace_RefusesARenameWithNoPlace(t *testing.T) {
	tests := []struct {
		name    string
		nodes   []ast.Node
		removed []difftypes.ConstraintRemovalInfo
		dropped map[string]string
		want    string
	}{
		{
			name:  "a created and a dropped table",
			nodes: []ast.Node{createTable("b", "k1"), rename("a", "k1", "k2"), ast.NewDropTable("c")}, dropped: map[string]string{"c": "k2"},
			want: `.*the plan renames primary key "k1" of table "a" to "k2", which has to wait until the plan drops table "c" and the name "k2" is free, ` +
				`and the plan creates table "b" before that, which needs the name "k1"; make the change in two migrations, the first of which drops table "c"`,
		},
		{
			name:    "a key and a UNIQUE that trade names across tables",
			nodes:   []ast.Node{rename("a", "k1", "k2"), addKey("b", "k1"), dropConstraint("b", "k2")},
			removed: []difftypes.ConstraintRemovalInfo{{TableName: "b", Name: "k2", Type: "UNIQUE"}},
			want:    `.*drops constraint "k2" of table "b" and the name "k2" is free, and the plan adds constraint "k1" to table "b" before that, which needs the name "k1".*`,
		},
		{
			name:    "a CHECK of the table that leaves after an index takes the key's name",
			nodes:   []ast.Node{ast.NewIndex("k1", "a", "v"), rename("a", "k1", "k2"), dropConstraint("a", "k2")},
			removed: []difftypes.ConstraintRemovalInfo{{TableName: "a", Name: "k2", Type: "CHECK"}},
			want:    `.*drops constraint "k2" of table "a" and the name "k2" is free, and the plan creates index "k1" before that, which needs the name "k1".*`,
		},
		{
			name:  "a chain whose ends meet",
			nodes: []ast.Node{createTable("d", "k1"), rename("b", "k2", "k3"), rename("a", "k1", "k2"), ast.NewDropTable("c")}, dropped: map[string]string{"c": "k3"},
			want: `.*primary key "k2" of table "b" to "k3", .* drops table "c" and the name "k3" is free, and the plan creates table "d" before that, which needs the name "k1"; .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect("postgres")

			placed, err := keyrename.Place(test.nodes, diffOf(semantics, test.nodes, test.removed, test.dropped), semantics, keyrename.Relations)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(placed, qt.IsNil)
		})
	}
}
