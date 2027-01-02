package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
)

// MySQL keeps the names of foreign keys, of CHECKs and of keys apart, so each
// constraint of one name leaves with a statement of its own, and a CHECK beside
// another constraint of its name leaves with DROP CHECK, which names no other.
// MySQL answers `DROP CONSTRAINT c1` there with Error 3939. MariaDB has no
// DROP CHECK, and refuses a CHECK under the name of another constraint.
func TestPlan_ConstraintsOfOneName(t *testing.T) {
	check := difftypes.ConstraintRemovalInfo{Name: "c1", TableName: "t", Type: "CHECK", CheckExpression: "x > 0"}
	foreignKey := difftypes.ConstraintRemovalInfo{Name: "c1", TableName: "t", Type: "FOREIGN KEY", Columns: []string{"x"}, ForeignTable: "p"}
	unique := difftypes.ConstraintRemovalInfo{Name: "c1", TableName: "t", Type: "UNIQUE", Columns: []string{"x"}}
	tests := []struct {
		name, dialect string
		removed       difftypes.ConstraintRemovals
		added         difftypes.ConstraintAdditions
		want          []string
	}{
		{
			name: "a check, a foreign key and a unique", dialect: platform.MySQL,
			removed: difftypes.ConstraintRemovals{check, foreignKey, unique},
			want:    []string{"ALTER TABLE `t` DROP FOREIGN KEY `c1`", "ALTER TABLE `t` DROP CHECK `c1`", "ALTER TABLE `t` DROP INDEX `c1`"},
		},
		{
			name: "a check alone", dialect: platform.MySQL, removed: difftypes.ConstraintRemovals{check},
			want: []string{"ALTER TABLE `t` DROP CONSTRAINT `c1`"},
		},
		{
			name: "a check and a foreign key on MariaDB", dialect: platform.MariaDB,
			removed: difftypes.ConstraintRemovals{check, foreignKey},
			want:    []string{"ALTER TABLE `t` DROP FOREIGN KEY IF EXISTS `c1`", "ALTER TABLE `t` DROP CONSTRAINT IF EXISTS `c1`"},
		},
		{
			name: "a check changes beside a foreign key that leaves", dialect: platform.MySQL,
			removed: difftypes.ConstraintRemovals{check, foreignKey},
			added:   difftypes.ConstraintAdditions{{Name: "c1", TableName: "t", Type: "CHECK", CheckExpression: "x > 1"}},
			want: []string{
				"ALTER TABLE `t` DROP CHECK `c1`", "ALTER TABLE `t` DROP FOREIGN KEY `c1`",
				"ALTER TABLE `t` ADD CONSTRAINT `c1` CHECK (x > 1)",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				DeclaredTables:     []schemamodel.Table{{Name: "t"}},
				ConstraintsRemoved: test.removed, ConstraintsAdded: test.added,
			}

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

// The CHECK leaves and the foreign key of its name stays, so the removals alone
// do not show that the name is taken twice. The diff carries the table as the
// database holds it.
func TestPlan_CheckBesideAForeignKeyThatStays(t *testing.T) {
	check := catalog.Constraint{Name: "c1", TableName: "t", Type: "CHECK"}
	held := func(others ...catalog.Constraint) schemacapture.TableObservation {
		return schemacapture.TableObservation{Table: catalog.Table{Name: "t"}, Constraints: append([]catalog.Constraint{check}, others...)}
	}
	foreignKey := catalog.Constraint{Name: "C1", TableName: "t", Type: "FOREIGN KEY"}
	other := catalog.Constraint{Name: "c2", TableName: "t", Type: "FOREIGN KEY"}
	tests := []struct {
		name string
		diff difftypes.SchemaDiff
		want string
	}{
		{name: "a table whose constraints alone change", want: "ALTER TABLE `t` DROP CHECK `c1`",
			diff: difftypes.SchemaDiff{ObservedConstraintHosts: []schemacapture.TableObservation{held(foreignKey)}}},
		{name: "a table that changes", want: "-- Modify table: t\nALTER TABLE `t` DROP CHECK `c1`",
			diff: difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{TableName: "t", Current: held(foreignKey)}}}},
		{name: "a foreign key of another name", want: "ALTER TABLE `t` DROP CONSTRAINT `c1`",
			diff: difftypes.SchemaDiff{ObservedConstraintHosts: []schemacapture.TableObservation{held(other)}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.diff.ConstraintsRemoved = difftypes.ConstraintRemovals{{Name: "c1", TableName: "t", Type: "CHECK"}}

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), &test.diff, platform.MySQL)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{test.want})
		})
	}
}
