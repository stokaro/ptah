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
	column := schemamodel.Field{Name: "b", Type: "int", Primary: true}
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
