package diffpolicy_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemacapture"
	"ptah.run/migration/diffpolicy"
)

// keyRenamesOntoADroppedTable renames the keys of a, b and c in a chain that ends in
// the name of the key of gone, which the diff drops, and the key of d to a name
// nobody holds.
func keyRenamesOntoADroppedTable() *difftypes.SchemaDiff {
	diff := &difftypes.SchemaDiff{TablesRemoved: difftypes.TableRemovals{{Name: "gone", Current: schemacapture.TableObservation{
		Table: catalog.Table{Name: "gone"}, Constraints: []catalog.Constraint{{Name: "k4", TableName: "gone", Type: "PRIMARY KEY"}},
	}}}}
	for _, key := range []struct{ table, from, to string }{{"a", "k1", "k2"}, {"b", "k2", "k3"}, {"c", "k3", "k4"}, {"d", "k8", "k9"}} {
		diff.ConstraintsAdded = append(diff.ConstraintsAdded, difftypes.ConstraintAdditionInfo{
			TableName: key.table, Name: key.to, RenamedFrom: key.from, Type: "PRIMARY KEY", Columns: []string{"id"},
		})
		diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{TableName: key.table, Name: key.from, Type: "PRIMARY KEY"})
	}
	diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{TableName: "gone", Name: "k4", Type: "PRIMARY KEY"})
	return diff
}

// A kept table keeps the names of its constraints, so a key cannot take one, and the
// keys behind it in a chain stay as well. The server refuses the rename otherwise:
// ORA-02264 on Oracle, `relation "k4" already exists` on YugabyteDB.
func TestApplyForDialect_AKeyKeepsItsNameBesideAKeptTable(t *testing.T) {
	for _, dialect := range []string{platform.Oracle, platform.YugabyteDB, platform.Postgres, platform.SQLServer} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			diff := keyRenamesOntoADroppedTable()

			got, skipped := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(planext.DropTable), dialect)

			c.Assert(got.ConstraintsAdded.Names(), qt.DeepEquals, []string{"k9"})
			c.Assert(got.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"k8"})
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 4)
			c.Assert(comments(skipped), qt.DeepEquals, []string{
				"SKIP: DROP TABLE of gone omitted by diff policy (skip: drop_table)",
				"SKIP: RENAME CONSTRAINT of k3 TO k4 on c omitted by diff policy (skip: drop_table)",
				"SKIP: RENAME CONSTRAINT of k2 TO k3 on b omitted by diff policy (skip: drop_table)",
				"SKIP: RENAME CONSTRAINT of k1 TO k2 on a omitted by diff policy (skip: drop_table)",
			})
		})
	}
}

// CockroachDB keeps the names of a table's constraints to the table.
func TestApplyForDialect_AKeyTakesItsNameWhereATableKeepsItsNames(t *testing.T) {
	c := qt.New(t)

	got, skipped := diffpolicy.ApplyForDialect(keyRenamesOntoADroppedTable(), diffpolicy.NewSkipSet(planext.DropTable), platform.CockroachDB)

	c.Assert(got.ConstraintsAdded.Names(), qt.DeepEquals, []string{"k2", "k3", "k4", "k9"})
	c.Assert(comments(skipped), qt.DeepEquals, []string{"SKIP: DROP TABLE of gone omitted by diff policy (skip: drop_table)"})
}

func comments(skipped []diffpolicy.SkippedChange) []string {
	result := make([]string, len(skipped))
	for i, change := range skipped {
		result[i] = change.Comment()
	}
	return result
}
