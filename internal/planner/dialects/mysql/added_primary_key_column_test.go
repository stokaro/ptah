package mysql_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/planner/dialects/mssql"
	"ptah.run/internal/planner/dialects/mysql"
	"ptah.run/internal/planner/dialects/oracle"
)

// TestAnAddedColumnThatIsThePrimaryKey_HappyPath is a plan adding a column and the table's
// primary key over it. The key is written once, with what its declaration carries: MySQL and
// MariaDB answer 1068 to a second one, and a column's own PRIMARY KEY has no name, method or
// comment. The whole plan is pinned.
func TestAnAddedColumnThatIsThePrimaryKey_HappyPath(t *testing.T) {
	column := schemamodel.Field{Name: "b", Type: "int", Primary: true, Nullable: true}
	counter := schemamodel.Field{Name: "b", Type: "int", Primary: true, AutoInc: true}
	key := difftypes.ConstraintAdditionInfo{
		Name: "pk_t", TableName: "t", Type: "PRIMARY KEY", Columns: []string{"b"}, UsingMethod: "HASH", Comment: "lookup",
		Identity: constraintscope.Identity(identifier.Semantics{}, "t", "pk_t"),
	}
	tests := []struct {
		name    string
		planner *mysql.Planner
		dialect string
		column  schemamodel.Field
		want    []string
	}{
		{
			name: "mysql", planner: mysql.New(), dialect: "mysql", column: column,
			want: []string{"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`) USING HASH COMMENT 'lookup';"},
		},
		{
			name: "mysql, a counter", planner: mysql.New(), dialect: "mysql", column: counter,
			want: []string{"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL AUTO_INCREMENT, ADD PRIMARY KEY (`b`) USING HASH COMMENT 'lookup';"},
		},
		{
			name: "mariadb", planner: mysql.NewForDialect("mariadb", capability.MariaDB1011()), dialect: "mariadb", column: column,
			want: []string{"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`) USING HASH COMMENT 'lookup';"},
		},
		{
			name: "oracle keeps the name", planner: oracle.New(), dialect: "oracle", column: column,
			want: []string{"ALTER TABLE t ADD (b NUMBER(10) NOT NULL);", "ALTER TABLE t ADD CONSTRAINT pk_t PRIMARY KEY (b);"},
		},
		{
			name: "sqlserver keeps the name", planner: mssql.New(), dialect: "sqlserver", column: column,
			want: []string{"ALTER TABLE [t] ADD [b] int NOT NULL;", "ALTER TABLE [t] ADD CONSTRAINT [pk_t] PRIMARY KEY ([b]);"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				DeclaredTables:   []schemamodel.Table{{Name: "t"}},
				TablesModified:   []difftypes.TableDiff{{TableName: "t", ColumnsAdded: difftypes.ColumnChanges{test.column}}},
				ConstraintsAdded: difftypes.ConstraintAdditions{key},
			}

			nodes, err := test.planner.GenerateMigrationAST(c.Context(), must.Must(builtin.New()), diff)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL(test.dialect, nodes...)

			c.Assert(err, qt.IsNil)
			c.Assert(slices.DeleteFunc(strings.Split(sql, "\n"), func(line string) bool {
				return line == "" || strings.HasPrefix(line, "--")
			}), qt.DeepEquals, test.want)
			c.Assert(diff.TablesModified[0].ColumnsAdded[0].Primary, qt.IsTrue)
		})
	}
}

// TestAnAddedPrimaryKeyColumnBesideACounter_HappyPath adds the key's column together with an
// AUTO_INCREMENT column and the UNIQUE key that is the counter's, which share one statement.
func TestAnAddedPrimaryKeyColumnBesideACounter_HappyPath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		DeclaredTables: []schemamodel.Table{{Name: "t"}},
		TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsAdded: difftypes.ColumnChanges{
			{Name: "b", Type: "int", Primary: true},
			{Name: "seq", Type: "int", AutoInc: true},
		}}},
		ConstraintsAdded: difftypes.ConstraintAdditions{
			{Name: "PRIMARY", TableName: "t", Type: "PRIMARY KEY", Columns: []string{"b"}, Identity: constraintscope.Identity(identifier.Semantics{}, "t", "PRIMARY")},
			{Name: "sq", TableName: "t", Type: "UNIQUE", Columns: []string{"seq"}, Identity: constraintscope.Identity(identifier.Semantics{}, "t", "sq")},
		},
	}

	c.Assert(planStatements(c, diff), qt.DeepEquals, []string{
		"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`), ADD COLUMN `seq` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`seq`);",
	})
}

// TestAPrimaryKeyOverAnAddedColumn_InItsOwnStatement adds a column and a primary key the ADD
// COLUMN cannot hold: one over a second added column, which is not there yet, and one whose
// column is not declared as the key, where the old key goes in the statement of the new one.
func TestAPrimaryKeyOverAnAddedColumn_InItsOwnStatement(t *testing.T) {
	tests := []struct {
		name    string
		columns difftypes.ColumnChanges
		key     []string
		want    []string
	}{
		{
			name:    "over two added columns",
			columns: difftypes.ColumnChanges{{Name: "b", Type: "int", Primary: true}, {Name: "c", Type: "int", Primary: true}},
			key:     []string{"b", "c"},
			want: []string{
				"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL;",
				"ALTER TABLE `t` ADD COLUMN `c` int NOT NULL;",
				"ALTER TABLE `t` ADD PRIMARY KEY (`b`, `c`);",
			},
		},
		{
			name:    "over a column that is not declared as the key",
			columns: difftypes.ColumnChanges{{Name: "b", Type: "int"}},
			key:     []string{"b"},
			want:    []string{"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL;", "ALTER TABLE `t` ADD PRIMARY KEY (`b`);"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				DeclaredTables:   []schemamodel.Table{{Name: "t"}},
				TablesModified:   []difftypes.TableDiff{{TableName: "t", ColumnsAdded: test.columns}},
				ConstraintsAdded: difftypes.ConstraintAdditions{primaryKeyAddition("t", "", test.key...)},
			}

			c.Assert(planStatements(c, diff), qt.DeepEquals, test.want)
		})
	}
}

// TestAnAddedPrimaryKeyColumnInTwoTables_HappyPath gives each table its own key.
func TestAnAddedPrimaryKeyColumnInTwoTables_HappyPath(t *testing.T) {
	c := qt.New(t)
	added := difftypes.ColumnChanges{{Name: "b", Type: "int", Primary: true}}
	diff := &difftypes.SchemaDiff{
		DeclaredTables:   []schemamodel.Table{{Name: "t"}, {Name: "u"}},
		TablesModified:   []difftypes.TableDiff{{TableName: "t", ColumnsAdded: added}, {TableName: "u", ColumnsAdded: added}},
		ConstraintsAdded: difftypes.ConstraintAdditions{primaryKeyAddition("t", "of t", "b"), primaryKeyAddition("u", "of u", "b")},
	}

	c.Assert(planStatements(c, diff), qt.DeepEquals, []string{
		"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`) COMMENT 'of t';",
		"ALTER TABLE `u` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`) COMMENT 'of u';",
	})
}

// TestAPrimaryKeyBesideAnotherTablesAddedKeyColumn_HappyPath gives one table a key with its new
// column and another a key over a column it has, which needs a statement of its own.
func TestAPrimaryKeyBesideAnotherTablesAddedKeyColumn_HappyPath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		DeclaredTables: []schemamodel.Table{{Name: "t"}, {Name: "u"}},
		TablesModified: []difftypes.TableDiff{
			{TableName: "t", ColumnsAdded: difftypes.ColumnChanges{{Name: "b", Type: "int", Primary: true}}},
			{TableName: "u"},
		},
		ConstraintsAdded: difftypes.ConstraintAdditions{primaryKeyAddition("t", "", "b"), primaryKeyAddition("u", "", "a")},
	}

	c.Assert(planStatements(c, diff), qt.DeepEquals, []string{
		"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`);",
		"ALTER TABLE `u` ADD PRIMARY KEY (`a`);",
	})
}

// TestAnAddedPrimaryKeyColumnBesideAUniqueKey_HappyPath adds a UNIQUE constraint of the same
// table, listed first, which stays in its own statement.
func TestAnAddedPrimaryKeyColumnBesideAUniqueKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		DeclaredTables: []schemamodel.Table{{Name: "t"}},
		TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsAdded: difftypes.ColumnChanges{{Name: "b", Type: "int", Primary: true}}}},
		ConstraintsAdded: difftypes.ConstraintAdditions{
			{Name: "ka", TableName: "t", Type: "UNIQUE", Columns: []string{"a"}, Identity: constraintscope.Identity(identifier.Semantics{}, "t", "ka")},
			primaryKeyAddition("t", "", "b"),
		},
	}

	c.Assert(planStatements(c, diff), qt.DeepEquals, []string{
		"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`);",
		"ALTER TABLE `t` ADD CONSTRAINT `ka` UNIQUE (`a`);",
	})
}

// TestAnAddedPrimaryKeyColumnInPlaceOfTheOldOne_HappyPath moves a key to a new column under the
// same name. The old key goes once, ahead of the new column, and its own column drops alone.
func TestAnAddedPrimaryKeyColumnInPlaceOfTheOldOne_HappyPath(t *testing.T) {
	old := schemamodel.Field{Name: "a", Type: "int", Primary: true}
	tests := []struct {
		dialect string
		key     string
		planner *mysql.Planner
		removed difftypes.ColumnChanges
		want    []string
	}{
		{
			dialect: "mysql", key: "PRIMARY", planner: mysql.New(), removed: difftypes.ColumnChanges{old},
			want: []string{
				"ALTER TABLE `t` DROP PRIMARY KEY;",
				"ALTER TABLE `t` ADD COLUMN `b` int NOT NULL, ADD PRIMARY KEY (`b`);",
				"ALTER TABLE `t` DROP COLUMN `a`;",
			},
		},
		{
			dialect: "oracle", key: "t_pk", planner: oracle.New(), removed: difftypes.ColumnChanges{old},
			want: []string{
				"ALTER TABLE t DROP CONSTRAINT t_pk;",
				"ALTER TABLE t ADD (b NUMBER(10) NOT NULL);",
				"ALTER TABLE t DROP COLUMN a;",
				"ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (b);",
			},
		},
		{
			dialect: "sqlserver", key: "t_pk", planner: mssql.New(),
			want: []string{
				"ALTER TABLE [t] DROP CONSTRAINT IF EXISTS [t_pk];",
				"ALTER TABLE [t] ADD [b] int NOT NULL;",
				"ALTER TABLE [t] ADD CONSTRAINT [t_pk] PRIMARY KEY ([b]);",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			key := constraintscope.Identity(identifier.ForDialect(test.dialect), "t", test.key)
			diff := &difftypes.SchemaDiff{
				DeclaredTables: []schemamodel.Table{{Name: "t"}},
				TablesModified: []difftypes.TableDiff{{
					TableName: "t", ColumnsAdded: difftypes.ColumnChanges{{Name: "b", Type: "int", Primary: true}}, ColumnsRemoved: test.removed,
				}},
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: test.key, TableName: "t", Type: "PRIMARY KEY", Columns: []string{"b"}, Identity: key}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: test.key, TableName: "t", Type: "PRIMARY KEY", Columns: []string{"a"}, Identity: key}},
			}

			nodes, err := test.planner.GenerateMigrationAST(c.Context(), must.Must(builtin.New()), diff)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL(test.dialect, nodes...)

			c.Assert(err, qt.IsNil)
			c.Assert(slices.DeleteFunc(strings.Split(sql, "\n"), func(line string) bool {
				return line == "" || strings.HasPrefix(line, "--")
			}), qt.DeepEquals, test.want)
		})
	}
}

func primaryKeyAddition(table, comment string, columns ...string) difftypes.ConstraintAdditionInfo {
	return difftypes.ConstraintAdditionInfo{
		Name: "PRIMARY", TableName: table, Type: "PRIMARY KEY", Columns: columns, Comment: comment,
		Identity: constraintscope.Identity(identifier.Semantics{}, table, "PRIMARY"),
	}
}
