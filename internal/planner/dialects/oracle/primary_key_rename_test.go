package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/constraintscope"
)

// keyRename adds to diff the rename of the key of table from old to name, as
// the comparison writes one: an addition that names the key it is, and the
// removal a rollback reads.
func keyRename(diff *difftypes.SchemaDiff, table, old, name string) {
	semantics := identifier.ForDialect("oracle")
	diff.ConstraintsAdded = append(diff.ConstraintsAdded, difftypes.ConstraintAdditionInfo{
		Name: name, TableName: table, Type: "PRIMARY KEY", Columns: []string{"ID"}, RenamedFrom: old,
		Identity: constraintscope.Identity(semantics, table, name),
	})
	diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{
		Name: old, TableName: table, Type: "PRIMARY KEY", Columns: []string{"ID"},
		Identity: constraintscope.Identity(semantics, table, old),
	})
}

// Oracle holds one key per column list, so a key the plan adds over a held
// list waits for the old key's drop. A renamed key is the key that holds the
// list: dropped first, the table lost its key and the rename found none.
func TestPlanner_OracleRenamesAPrimaryKeyInPlace(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	keyRename(diff, "T", "PK1", "pk2")

	c.Assert(alterStatements(c, "oracle", diff), qt.DeepEquals, []string{"ALTER TABLE T RENAME CONSTRAINT PK1 TO pk2;"})
}

// A constraint's name is unique in the account, so the statement that gives a
// name up goes before the rename that takes it. Oracle answers ORA-02264
// otherwise.
func TestPlanner_OracleFreesANameBeforeAKeyTakesIt(t *testing.T) {
	t.Run("from another key", func(t *testing.T) {
		c := qt.New(t)
		diff := &difftypes.SchemaDiff{}
		keyRename(diff, "A", "K1", "K2")
		keyRename(diff, "B", "K2", "K3")

		c.Assert(alterStatements(c, "oracle", diff), qt.DeepEquals, []string{
			"ALTER TABLE B RENAME CONSTRAINT K2 TO K3;",
			"ALTER TABLE A RENAME CONSTRAINT K1 TO K2;",
		})
	})
	t.Run("from a dropped CHECK", func(t *testing.T) {
		c := qt.New(t)
		diff := &difftypes.SchemaDiff{}
		keyRename(diff, "T", "PK1", "X")
		diff.ConstraintsRemoved = append(diff.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{
			Name: "X", TableName: "A", Type: "CHECK", CheckExpression: "ID > 0",
			Identity: constraintscope.Identity(identifier.ForDialect("oracle"), "A", "X"),
		})

		c.Assert(alterStatements(c, "oracle", diff), qt.DeepEquals, []string{
			"ALTER TABLE A DROP CONSTRAINT X;",
			"ALTER TABLE T RENAME CONSTRAINT PK1 TO X;",
		})
	})
}

func TestPlanner_OracleRefusesKeysThatTradeNames(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	keyRename(diff, "A", "K1", "K2")
	keyRename(diff, "B", "K2", "K1")

	_, err := planFor(c, "oracle", diff)

	c.Assert(err, qt.ErrorMatches, `.*primary key rename "K1" to "K2" on table "A" is part of a name cycle.*`)
}
