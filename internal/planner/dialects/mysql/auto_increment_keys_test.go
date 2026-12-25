package mysql_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/planner/dialects/mysql"
)

// autoIncrementColumn is a column as a comparison reads one that holds a counter.
func autoIncrementColumn() schemamodel.Field {
	return schemamodel.Field{Name: "id", Type: "int", AutoInc: true}
}

// holdingItsKey is a table holding the column's plain key.
func holdingItsKey(columns ...string) schemacapture.TableObservation {
	return schemacapture.TableObservation{
		Table:   catalog.Table{Name: "t"},
		Indexes: []catalog.Index{{Name: "t_id", TableName: "t", Columns: columns}},
	}
}

// TestAPlainKeyOfAnAutoIncrementColumn_HappyPath is a plan changing a column's counter and the
// plain index that is its key. MySQL and MariaDB answer 1075 to any statement leaving such a
// column without a key, so the two share a statement, and the steps that write an index on its
// own write nothing for this one.
func TestAPlainKeyOfAnAutoIncrementColumn_HappyPath(t *testing.T) {
	key := difftypes.IndexChange{Index: schemamodel.Index{Name: "t_id", Fields: []string{"id"}}, TableName: "t"}
	removal := difftypes.IndexRef{Name: "t_id", TableName: "t"}
	declared := []schemamodel.Table{{Name: "t"}}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{
			name: "the column goes",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsRemoved: difftypes.ColumnChanges{autoIncrementColumn()}, Current: holdingItsKey("id")}},
				IndexesRemoved: []difftypes.IndexRef{removal},
			},
			want: "ALTER TABLE `t` DROP INDEX `t_id`, DROP COLUMN `id`;",
		},
		{
			name: "the column comes",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsAdded: difftypes.ColumnChanges{autoIncrementColumn()}}},
				IndexesAdded:   difftypes.IndexChanges{key},
				DeclaredTables: declared,
			},
			want: "ALTER TABLE `t` ADD COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD INDEX `t_id` (`id`);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := mysql.New().GenerateMigrationAST(context.Background(), must.Must(builtin.New()), test.diff)

			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("mysql", nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
			c.Assert(sql, qt.Not(qt.Contains), "DROP INDEX `t_id` ON")
			c.Assert(sql, qt.Not(qt.Contains), "CREATE INDEX")
		})
	}
}

// TestAPlainKeyOfAnotherColumnKeepsItsOwnStatement_FailurePath is a plan whose index is not the
// key of the column that changes, so nothing ties the two.
func TestAPlainKeyOfAnotherColumnKeepsItsOwnStatement_FailurePath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsRemoved: difftypes.ColumnChanges{autoIncrementColumn()}, Current: holdingItsKey("v", "id")}},
		IndexesRemoved: []difftypes.IndexRef{{Name: "t_id", TableName: "t"}},
	}

	nodes, err := mysql.New().GenerateMigrationAST(context.Background(), must.Must(builtin.New()), diff)

	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("mysql", nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "DROP INDEX `t_id` ON `t`;")
	c.Assert(sql, qt.Contains, "ALTER TABLE `t` DROP COLUMN `id`;")
}

// uniqueOver is the addition of the UNIQUE constraint sq to t over columns.
func uniqueOver(columns ...string) difftypes.ConstraintAdditionInfo {
	return difftypes.ConstraintAdditionInfo{
		Name: "sq", TableName: "t", Type: "UNIQUE", Columns: columns,
		Identity: constraintscope.Identity(identifier.ForDialect("mysql"), "t", "sq"),
	}
}

// named is add under another name, on the table given.
func named(add difftypes.ConstraintAdditionInfo, table, name string) difftypes.ConstraintAdditionInfo {
	add.TableName, add.Name = table, name
	add.Identity = constraintscope.Identity(identifier.ForDialect("mysql"), table, name)
	return add
}

// removedKey is the removal of a constraint of t of the kind given over columns.
func removedKey(kind, name string, columns ...string) difftypes.ConstraintRemovalInfo {
	return difftypes.ConstraintRemovalInfo{
		Name: name, TableName: "t", Type: kind, Columns: columns,
		Identity: constraintscope.Identity(identifier.ForDialect("mysql"), "t", name),
	}
}

// primaryKeyOver is the addition of the primary key of t over columns.
func primaryKeyOver(columns ...string) difftypes.ConstraintAdditionInfo {
	return difftypes.ConstraintAdditionInfo{
		Name: "PRIMARY", TableName: "t", Type: "PRIMARY KEY", Columns: columns,
		Identity: constraintscope.Identity(identifier.ForDialect("mysql"), "t", "PRIMARY"),
	}
}

// counterChange is the change of t.id to AUTO_INCREMENT, or away from it, with the column
// reading as desired afterward.
func counterChange(change string, desired schemamodel.Field, more ...string) difftypes.ColumnDiff {
	changes := map[string]string{"auto_increment": change}
	for _, name := range more {
		changes[name] = change
	}
	return difftypes.ColumnDiff{ColumnName: "id", Changes: changes, Desired: desired}
}

// planStatements is the plan of diff on MySQL as statements, without its comments.
func planStatements(c *qt.C, diff *difftypes.SchemaDiff) []string {
	c.Helper()
	nodes, err := mysql.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("mysql", nodes...)
	c.Assert(err, qt.IsNil)
	return slices.DeleteFunc(strings.Split(strings.TrimSpace(sql), "\n"), func(line string) bool {
		return line == "" || strings.HasPrefix(line, "--")
	})
}

// TestAUniqueKeyOfAnAutoIncrementColumn_HappyPath is a plan changing a column's counter and the
// UNIQUE constraint that is its key. The whole plan is pinned, so a key written or dropped a
// second time shows.
func TestAUniqueKeyOfAnAutoIncrementColumn_HappyPath(t *testing.T) {
	counter := autoIncrementColumn()
	plain := schemamodel.Field{Name: "id", Type: "int"}
	other := schemamodel.Field{Name: "w", Type: "int", Nullable: true}
	ownKey := autoIncrementColumn()
	ownKey.Unique = true
	counterKey := autoIncrementColumn()
	counterKey.Primary = true
	declared := []schemamodel.Table{{Name: "t"}}
	table := func(change difftypes.TableDiff) []difftypes.TableDiff {
		change.TableName = "t"
		return []difftypes.TableDiff{change}
	}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want []string
	}{
		{
			name: "the column comes with a key over it",
			diff: &difftypes.SchemaDiff{
				DeclaredTables:   declared,
				TablesModified:   table(difftypes.TableDiff{ColumnsAdded: difftypes.ColumnChanges{counter}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id")},
			},
			want: []string{"ALTER TABLE `t` ADD COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`id`);"},
		},
		{
			name: "the column comes with a key over several columns",
			diff: &difftypes.SchemaDiff{
				DeclaredTables:   declared,
				TablesModified:   table(difftypes.TableDiff{ColumnsAdded: difftypes.ColumnChanges{counter}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id", "v")},
			},
			want: []string{"ALTER TABLE `t` ADD COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`id`, `v`);"},
		},
		{
			name: "the column comes with two keys: the statement holds one, and the other follows",
			diff: &difftypes.SchemaDiff{
				DeclaredTables: declared,
				TablesModified: table(difftypes.TableDiff{ColumnsAdded: difftypes.ColumnChanges{counter}}),
				IndexesAdded:   difftypes.IndexChanges{{Index: schemamodel.Index{Name: "t_id", Fields: []string{"id"}}, TableName: "t"}},
				ConstraintsAdded: difftypes.ConstraintAdditions{
					uniqueOver("id"),
				},
			},
			want: []string{
				"ALTER TABLE `t` ADD COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD INDEX `t_id` (`id`);",
				"ALTER TABLE `t` ADD CONSTRAINT `sq` UNIQUE (`id`);",
			},
		},
		{
			name: "the column comes with two keys that start with it, beside one that does not and one of another table",
			diff: &difftypes.SchemaDiff{
				DeclaredTables: declared,
				TablesModified: table(difftypes.TableDiff{ColumnsAdded: difftypes.ColumnChanges{counter}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{
					named(uniqueOver("id"), "u", "sq"), named(uniqueOver("v", "id"), "t", "behind"),
					uniqueOver("id"), named(uniqueOver("id", "v"), "t", "wide"),
				},
			},
			want: []string{
				"ALTER TABLE `t` ADD COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`id`);",
				"ALTER TABLE `u` ADD CONSTRAINT `sq` UNIQUE (`id`);",
				"ALTER TABLE `t` ADD CONSTRAINT `behind` UNIQUE (`v`, `id`);",
				"ALTER TABLE `t` ADD CONSTRAINT `wide` UNIQUE (`id`, `v`);",
			},
		},
		{
			name: "the column comes with a UNIQUE of its own: another key over it follows",
			diff: &difftypes.SchemaDiff{
				DeclaredTables:   declared,
				TablesModified:   table(difftypes.TableDiff{ColumnsAdded: difftypes.ColumnChanges{ownKey}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id", "v")},
			},
			want: []string{
				"ALTER TABLE `t` ADD COLUMN `id` int NOT NULL UNIQUE AUTO_INCREMENT;",
				"ALTER TABLE `t` ADD CONSTRAINT `sq` UNIQUE (`id`, `v`);",
			},
		},
		{
			name: "the column becomes a counter and the primary key: another key over it follows",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counterKey, "primary_key")},
				}),
				ConstraintsAdded: difftypes.ConstraintAdditions{primaryKeyOver("id"), uniqueOver("id", "v")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int PRIMARY KEY AUTO_INCREMENT;",
				"ALTER TABLE `t` ADD CONSTRAINT `sq` UNIQUE (`id`, `v`);",
			},
		},
		{
			name: "the column becomes a counter",
			diff: &difftypes.SchemaDiff{
				TablesModified:   table(difftypes.TableDiff{ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id")},
			},
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`id`);"},
		},
		{
			name: "the column becomes a counter and one of several columns of the primary key",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter, "primary_key")},
				}),
				ConstraintsAdded:   difftypes.ConstraintAdditions{primaryKeyOver("v", "id"), uniqueOver("id")},
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "v")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `sq` UNIQUE (`id`);",
				"ALTER TABLE `t` DROP PRIMARY KEY, ADD PRIMARY KEY (`v`, `id`);",
			},
		},
		{
			name: "the column becomes a counter and its key is built again under the same name",
			diff: &difftypes.SchemaDiff{
				TablesModified:     table(difftypes.TableDiff{ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)}}),
				ConstraintsAdded:   difftypes.ConstraintAdditions{uniqueOver("id")},
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "sq", "v", "id")},
			},
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, DROP INDEX `sq`, ADD CONSTRAINT `sq` UNIQUE (`id`);"},
		},
		{
			name: "the column becomes a counter and a plain index becomes its key under the same name",
			diff: &difftypes.SchemaDiff{
				TablesModified:   table(difftypes.TableDiff{ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)}}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id")},
				IndexesRemoved:   []difftypes.IndexRef{{Name: "sq", TableName: "t"}},
			},
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, DROP INDEX `sq`, ADD CONSTRAINT `sq` UNIQUE (`id`);"},
		},
		{
			name: "the column becomes a counter and its key loses a column that goes",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)},
					ColumnsRemoved:  difftypes.ColumnChanges{other},
				}),
				ConstraintsAdded:   difftypes.ConstraintAdditions{uniqueOver("id")},
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "sq", "id", "w")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, DROP INDEX `sq`, ADD CONSTRAINT `sq` UNIQUE (`id`);",
				"ALTER TABLE `t` DROP COLUMN `w`;",
			},
		},
		{
			name: "the column becomes a counter and a plain index with a column that goes becomes its key",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)},
					ColumnsRemoved:  difftypes.ColumnChanges{other},
					Current: schemacapture.TableObservation{
						Table:   catalog.Table{Name: "t"},
						Indexes: []catalog.Index{{Name: "sq", TableName: "t", Columns: []string{"id", "w"}}},
					},
				}),
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver("id")},
				IndexesRemoved:   []difftypes.IndexRef{{Name: "sq", TableName: "t"}},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, DROP INDEX `sq`, ADD CONSTRAINT `sq` UNIQUE (`id`);",
				"ALTER TABLE `t` DROP COLUMN `w`;",
			},
		},
		{
			name: "the column becomes a counter and its index takes over from the one a foreign key stands on",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{ColumnsModified: []difftypes.ColumnDiff{counterChange("false -> true", counter)}}),
				IndexesAdded: difftypes.IndexChanges{{
					Index: schemamodel.Index{Name: "t_id", Fields: []string{"id"}}, TableName: "t",
					Replaces: []difftypes.IndexRef{{Name: "old", TableName: "t"}},
				}},
				IndexesRemoved: []difftypes.IndexRef{{Name: "old", TableName: "t"}},
			},
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT, DROP INDEX `old`, ADD INDEX `t_id` (`id`);"},
		},
		{
			name: "the column goes with a key the server drops with it",
			diff: &difftypes.SchemaDiff{
				TablesModified:     table(difftypes.TableDiff{ColumnsRemoved: difftypes.ColumnChanges{ownKey}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "id", "id")},
			},
			want: []string{"ALTER TABLE `t` DROP COLUMN `id`;"},
		},
		{
			name: "the column goes out of the primary key it starts, while another table loses its key",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{ColumnsRemoved: difftypes.ColumnChanges{counter}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{
					{Name: "uq", TableName: "u", Type: "UNIQUE", Columns: []string{"id"}, Identity: constraintscope.Identity(identifier.ForDialect("mysql"), "u", "uq")},
					removedKey("PRIMARY KEY", "PRIMARY", "id", "v"), removedKey("UNIQUE", "sq", "id"),
				},
				ConstraintsAdded: difftypes.ConstraintAdditions{primaryKeyOver("v")},
			},
			want: []string{
				"ALTER TABLE `t` DROP PRIMARY KEY, DROP INDEX `sq`, DROP COLUMN `id`, ADD PRIMARY KEY (`v`);",
				"ALTER TABLE `u` DROP INDEX `uq`;",
			},
		},
		{
			name: "the column goes with two keys over it",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{ColumnsRemoved: difftypes.ColumnChanges{counter}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{
					removedKey("UNIQUE", "sq", "id"), removedKey("UNIQUE", "sq2", "id", "v"),
				},
			},
			want: []string{"ALTER TABLE `t` DROP INDEX `sq`, DROP INDEX `sq2`, DROP COLUMN `id`;"},
		},
		{
			name: "the column goes and its key stays over the other column",
			diff: &difftypes.SchemaDiff{
				TablesModified:     table(difftypes.TableDiff{ColumnsRemoved: difftypes.ColumnChanges{counter}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "sq", "id", "v")},
				ConstraintsAdded:   difftypes.ConstraintAdditions{uniqueOver("v")},
			},
			want: []string{
				"ALTER TABLE `t` DROP INDEX `sq`, DROP COLUMN `id`;",
				"ALTER TABLE `t` ADD CONSTRAINT `sq` UNIQUE (`v`);",
			},
		},
		{
			name: "the column goes with a key the primary key change replaces",
			diff: &difftypes.SchemaDiff{
				TablesModified:     table(difftypes.TableDiff{ColumnsRemoved: difftypes.ColumnChanges{counter}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "v", "id"), removedKey("UNIQUE", "sq", "id")},
				ConstraintsAdded:   difftypes.ConstraintAdditions{primaryKeyOver("v")},
			},
			want: []string{"ALTER TABLE `t` DROP PRIMARY KEY, DROP INDEX `sq`, DROP COLUMN `id`, ADD PRIMARY KEY (`v`);"},
		},
		{
			name: "the column stops being a counter: its key goes after it",
			diff: &difftypes.SchemaDiff{
				TablesModified:     table(difftypes.TableDiff{ColumnsModified: []difftypes.ColumnDiff{counterChange("true -> false", plain)}}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "sq", "id")},
			},
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;", "ALTER TABLE `t` DROP INDEX `sq`;"},
		},
		{
			name: "the column stops being a counter in a table that loses another column",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("true -> false", plain)},
					ColumnsRemoved:  difftypes.ColumnChanges{other},
				}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("UNIQUE", "sq", "id", "w")},
			},
			want: []string{"ALTER TABLE `t` DROP INDEX `sq`, MODIFY COLUMN `id` int NOT NULL;", "ALTER TABLE `t` DROP COLUMN `w`;"},
		},
		{
			name: "the column stops being a counter and a column of the primary key",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("true -> false", plain, "primary_key")},
				}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "v", "id"), removedKey("UNIQUE", "sq", "id")},
				ConstraintsAdded:   difftypes.ConstraintAdditions{primaryKeyOver("v")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` DROP PRIMARY KEY;",
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` ADD PRIMARY KEY (`v`);",
				"ALTER TABLE `t` DROP INDEX `sq`;",
			},
		},
		{
			name: "the column stops being a counter and a column of the primary key, and another column of its key goes",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("true -> false", plain, "primary_key")},
					ColumnsRemoved:  difftypes.ColumnChanges{other},
				}),
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "v", "id"), removedKey("UNIQUE", "sq", "id", "w")},
				ConstraintsAdded:   difftypes.ConstraintAdditions{primaryKeyOver("v")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` DROP PRIMARY KEY;",
				"ALTER TABLE `t` DROP INDEX `sq`, MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` DROP COLUMN `w`;",
				"ALTER TABLE `t` ADD PRIMARY KEY (`v`);",
			},
		},
		{
			name: "the column stops being a counter and a column of the primary key, and its plain index goes",
			diff: &difftypes.SchemaDiff{
				TablesModified: table(difftypes.TableDiff{
					ColumnsModified: []difftypes.ColumnDiff{counterChange("true -> false", plain, "primary_key")},
					Current:         holdingItsKey("id"),
				}),
				IndexesRemoved:     []difftypes.IndexRef{{Name: "t_id", TableName: "t"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "v", "id")},
				ConstraintsAdded:   difftypes.ConstraintAdditions{primaryKeyOver("v")},
			},
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` DROP PRIMARY KEY;",
				"ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
				"ALTER TABLE `t` ADD PRIMARY KEY (`v`);",
				"DROP INDEX `t_id` ON `t`;",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(planStatements(c, test.diff), qt.DeepEquals, test.want)
		})
	}
}

// TestAUniqueKeyOfAnAutoIncrementColumn_NewTable is a new table with an AUTO_INCREMENT column.
// Its CREATE TABLE holds the UNIQUE constraint that is the column's key, and where the primary
// key is one already, the constraint keeps its own statement.
func TestAUniqueKeyOfAnAutoIncrementColumn_NewTable(t *testing.T) {
	other := schemamodel.Field{StructName: "T", Name: "v", Type: "int"}
	counter := autoIncrementColumn()
	counter.StructName = "T"
	tests := []struct {
		name       string
		primaryKey []string
		unique     []string
		want       []string
	}{
		{
			name: "a primary key over the other column", primaryKey: []string{"v"}, unique: []string{"id"},
			want: []string{"PRIMARY KEY (`v`)", "CONSTRAINT `sq` UNIQUE (`id`)"},
		},
		{
			name: "a primary key that lists the column second", primaryKey: []string{"v", "id"}, unique: []string{"id", "v"},
			want: []string{"PRIMARY KEY (`v`, `id`)", "CONSTRAINT `sq` UNIQUE (`id`, `v`)"},
		},
		{
			name: "a primary key that starts with the column", primaryKey: []string{"id", "v"}, unique: []string{"id"},
			want: []string{"PRIMARY KEY (`id`, `v`)", "ALTER TABLE `t` ADD CONSTRAINT `sq` UNIQUE (`id`);"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				TablesAdded: difftypes.TableChanges{{
					Name: "t", Table: schemamodel.Table{StructName: "T", Name: "t"}, Fields: []schemamodel.Field{counter, other},
					Constraints: []schemamodel.Constraint{
						{StructName: "T", Name: "PRIMARY", Type: "PRIMARY KEY", Table: "t", Columns: test.primaryKey},
						{StructName: "T", Name: "sq", Type: "UNIQUE", Table: "t", Columns: test.unique},
					},
				}},
				ConstraintsAdded: difftypes.ConstraintAdditions{uniqueOver(test.unique...)},
			}

			statements := planStatements(c, diff)

			keys := slices.DeleteFunc(statements, func(line string) bool { return !strings.Contains(line, " KEY ") && !strings.Contains(line, " UNIQUE ") })
			for i := range keys {
				keys[i] = strings.TrimSuffix(strings.TrimSpace(keys[i]), ",")
			}
			c.Assert(keys, qt.DeepEquals, test.want)
		})
	}
}
