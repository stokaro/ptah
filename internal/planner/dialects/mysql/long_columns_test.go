package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
)

// longChange is the change of t.w, a varchar(10), to the type given, beside a change of t.k that
// waits for nothing. The table holds the index x1 over both.
func longChange(to string, with func(*difftypes.SchemaDiff)) *difftypes.SchemaDiff {
	other := difftypes.ColumnDiff{
		ColumnName: "k", Changes: map[string]string{"type": "int -> bigint"}, Desired: schemamodel.Field{Name: "k", Type: "bigint", Nullable: true},
	}
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "t", ColumnsModified: []difftypes.ColumnDiff{widthChange(to), other}, Current: heldKey("x1", false, "k", "w"),
	}}}
	with(diff)
	return diff
}

func removesX1(diff *difftypes.SchemaDiff) {
	diff.IndexesRemoved = []difftypes.IndexRef{{Name: "x1", TableName: "t"}}
}

// TestAColumnBecomesLongBehindItsKeys_HappyPath is a column that becomes TEXT, BLOB or JSON while
// a key over it goes. Both servers answer 1170 to the change ahead of the drop, or 3152.
func TestAColumnBecomesLongBehindItsKeys_HappyPath(t *testing.T) {
	const other = "ALTER TABLE `t` MODIFY COLUMN `k` bigint;"
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want []string
	}{
		{
			name: "an index",
			diff: longChange("text", removesX1),
			want: []string{other, "DROP INDEX `x1` ON `t`;", "ALTER TABLE `t` MODIFY COLUMN `w` text;"},
		},
		{
			name: "an index, beside a new one over the column of the same name in another table",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.IndexesAdded = difftypes.IndexChanges{{Index: schemamodel.Index{Name: "x2", Fields: []string{"w"}}, TableName: "other"}}
			}),
			want: []string{
				other, "CREATE INDEX `x2` ON `other` (`w`);", "DROP INDEX `x1` ON `t`;", "ALTER TABLE `t` MODIFY COLUMN `w` text;",
			},
		},
		{
			name: "a UNIQUE constraint",
			diff: longChange("json", func(diff *difftypes.SchemaDiff) {
				diff.ConstraintsRemoved = difftypes.ConstraintRemovals{removedKey("UNIQUE", "x1", "k", "w")}
			}),
			want: []string{other, "ALTER TABLE `t` DROP INDEX `x1`;", "ALTER TABLE `t` MODIFY COLUMN `w` json;"},
		},
		{
			name: "an index of a table the rollback has no read of",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.TablesModified[0].Current = schemacapture.TableObservation{}
			}),
			want: []string{other, "DROP INDEX `x1` ON `t`;", "ALTER TABLE `t` MODIFY COLUMN `w` text;"},
		},
		{
			name: "a primary key that another replaces",
			diff: longChange("blob", func(diff *difftypes.SchemaDiff) {
				diff.TablesModified[0].Current = heldKey("PRIMARY", true, "w")
				diff.ConstraintsRemoved = difftypes.ConstraintRemovals{removedKey("PRIMARY KEY", "PRIMARY", "w")}
				diff.ConstraintsAdded = difftypes.ConstraintAdditions{primaryKeyOver("v")}
			}),
			want: []string{
				other, "ALTER TABLE `t` DROP PRIMARY KEY, ADD PRIMARY KEY (`v`);", "ALTER TABLE `t` MODIFY COLUMN `w` blob;",
			},
		},
		{
			name: "an index rebuilt over another column",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.IndexesAdded = difftypes.IndexChanges{{Index: schemamodel.Index{Name: "x1", Fields: []string{"k"}}, TableName: "t"}}
			}),
			want: []string{
				other, "ALTER TABLE `t` DROP INDEX `x1`, ADD INDEX `x1` (`k`);", "ALTER TABLE `t` MODIFY COLUMN `w` text;",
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

// TestAColumnBecomesLongWithTheOthers_HappyPath is a column that changes among the others of its
// table: the server takes the change there, or a key the plan adds can need it.
func TestAColumnBecomesLongWithTheOthers_HappyPath(t *testing.T) {
	const other = "ALTER TABLE `t` MODIFY COLUMN `k` bigint;"
	partOfW := schemamodel.Index{Name: "x2", Parts: []schemamodel.IndexPart{{Name: "w", Prefix: "20"}}}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want []string
	}{
		{
			name: "a type an index holds",
			diff: longChange("varchar(20)", removesX1),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` varchar(20);", other, "DROP INDEX `x1` ON `t`;"},
		},
		{
			name: "a column that was long before, under an index over a part of it",
			diff: longChange("longtext", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.TablesModified[0].ColumnsModified[0].Changes["type"] = "text -> longtext"
			}),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` longtext;", other, "DROP INDEX `x1` ON `t`;"},
		},
		{
			name: "an index over another column",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.TablesModified[0].Current = heldKey("x1", false, "k")
			}),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` text;", other, "DROP INDEX `x1` ON `t`;"},
		},
		{
			name: "an index that stays",
			diff: longChange("text", func(*difftypes.SchemaDiff) {}),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` text;", other},
		},
		{
			name: "an index of another table, and no read of this one",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				diff.IndexesRemoved = []difftypes.IndexRef{{Name: "x1", TableName: "other"}}
				diff.TablesModified[0].Current = schemacapture.TableObservation{}
			}),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` text;", other, "DROP INDEX `x1` ON `other`;"},
		},
		{
			name: "an index dropped ahead, as its table loses a column",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.TablesModified[0].ColumnsRemoved = difftypes.ColumnChanges{{Name: "v", Type: "int"}}
			}),
			want: []string{
				"DROP INDEX `x1` ON `t`;", "ALTER TABLE `t` MODIFY COLUMN `w` text;", other, "ALTER TABLE `t` DROP COLUMN `v`;",
			},
		},
		{
			name: "a new index over more of the column than the old type holds",
			diff: longChange("text", func(diff *difftypes.SchemaDiff) {
				removesX1(diff)
				diff.IndexesAdded = difftypes.IndexChanges{{Index: partOfW, TableName: "t"}}
			}),
			want: []string{"ALTER TABLE `t` MODIFY COLUMN `w` text;", other, "CREATE INDEX `x2` ON `t` (`w` (20));", "DROP INDEX `x1` ON `t`;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(planStatements(c, test.diff), qt.DeepEquals, test.want)
		})
	}
}
