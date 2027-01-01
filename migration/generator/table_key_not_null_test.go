package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// tableKeyPlan plans declared, a SQL file that adds a table-level key to table
// t, against a database that holds t with the nullable columns a and b, and
// the rollback of that plan. stored is how the database reports the table's
// and the columns' names, and typ the columns' type.
func tableKeyPlan(c *qt.C, dialect string, caps capability.Capabilities, stored [3]string, typ, declared string) (forward, reverse string) {
	c.Helper()
	runtime := builtintest.Runtime()
	current := &catalog.Database{
		StoredNames: true,
		Tables: []catalog.Table{{Name: stored[0], Columns: []catalog.Column{
			{Name: stored[1], DataType: typ, IsNullable: "YES", OrdinalPosition: 1},
			{Name: stored[2], DataType: typ, IsNullable: "YES", OrdinalPosition: 2},
		}}},
	}
	desired, _, err := sqlschema.Read([]byte(declared), dialect)
	c.Assert(err, qt.IsNil)
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, current,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps}, nil, runtime))
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: dialect, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	forward, err = builtin.RenderSQL(dialect, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	reverse, err = builtin.RenderSQL(dialect, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return forward, reverse
}

// On Oracle a table-level key the plan adds makes the columns the declaration
// leaves nullable NOT NULL by itself, as it does in a CREATE TABLE, so the plan
// states no NOT NULL for them: a MODIFY (a NOT NULL) ahead of the key leaves a
// server-named check beside it (stokaro/ptah#7087). The rollback drops the key,
// which makes those columns nullable again, and a MODIFY (a NULL) answers
// ORA-01451 before the drop and after it. A column the declaration writes NOT
// NULL keeps a NOT NULL of its own, and the rollback takes it away.
func TestPlanBidirectionalSchemaDiff_OracleLeavesATableKeysNotNullToTheKey(t *testing.T) {
	tests := []struct {
		name        string
		declared    string
		wantForward []string
		notForward  []string
		wantReverse []string
		notReverse  []string
	}{
		{
			name:        "both columns nullable",
			declared:    "CREATE TABLE t (a NUMBER(10), b NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
			wantForward: []string{"ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (a, b);"},
			notForward:  []string{"MODIFY"},
			wantReverse: []string{"ALTER TABLE t DROP CONSTRAINT t_pk;"},
			notReverse:  []string{"MODIFY"},
		},
		{
			name:        "one column declared NOT NULL",
			declared:    "CREATE TABLE t (a NUMBER(10) NOT NULL, b NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
			wantForward: []string{"ALTER TABLE t MODIFY (a NUMBER(10) NOT NULL);", "ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (a, b);"},
			notForward:  []string{"MODIFY (b"},
			wantReverse: []string{"ALTER TABLE t MODIFY (A NUMBER(10) NULL);", "ALTER TABLE t DROP CONSTRAINT t_pk;"},
			notReverse:  []string{"MODIFY (B"},
		},
		{
			name:        "a key declared by ALTER TABLE",
			declared:    "CREATE TABLE t (a NUMBER(10), b NUMBER(10));\nALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (a, b);\n",
			wantForward: []string{"ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (a, b);"},
			notForward:  []string{"MODIFY"},
			wantReverse: []string{"ALTER TABLE t DROP CONSTRAINT t_pk;"},
			notReverse:  []string{"MODIFY"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			forward, reverse := tableKeyPlan(c, platform.Oracle, capability.Oracle23(), [3]string{"T", "A", "B"}, "NUMBER(10)", test.declared)

			for _, want := range test.wantForward {
				c.Assert(forward, qt.Contains, want)
			}
			for _, absent := range test.notForward {
				c.Assert(forward, qt.Not(qt.Contains), absent)
			}
			for _, want := range test.wantReverse {
				c.Assert(reverse, qt.Contains, want)
			}
			for _, absent := range test.notReverse {
				c.Assert(reverse, qt.Not(qt.Contains), absent)
			}
		})
	}
}

// The control: a target whose key keeps no NOT NULL apart from the column's
// states the NOT NULL ahead of the key, and the rollback makes the columns
// nullable with statements of their own. Measured on PostgreSQL 19, ADD
// PRIMARY KEY records t_a_not_null beside the key and DROP CONSTRAINT keeps
// it; on MySQL 26.10, DROP PRIMARY KEY leaves the columns NOT NULL. Those
// statements follow the key's drop: PostgreSQL refuses DROP NOT NULL on a key
// column with 42P16, and MySQL runs a MODIFY COLUMN there and keeps the column
// NOT NULL (stokaro/ptah#7136).
func TestPlanBidirectionalSchemaDiff_TableKeyStatesNotNullWhereTheKeyDoesNotOwnIt(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		caps        capability.Capabilities
		declared    string
		wantForward []string
		wantReverse []string
	}{
		{
			name:     "postgres",
			dialect:  platform.Postgres,
			caps:     capability.Postgres18(),
			declared: "CREATE TABLE t (a INTEGER, b INTEGER, CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
			wantForward: []string{
				`ALTER TABLE "t" ALTER COLUMN "a" SET NOT NULL;`,
				`ALTER TABLE "t" ALTER COLUMN "b" SET NOT NULL;`,
			},
			wantReverse: []string{
				`ALTER TABLE "t" DROP CONSTRAINT IF EXISTS "t_pk"`,
				`ALTER TABLE "t" ALTER COLUMN "a" DROP NOT NULL`,
				`ALTER TABLE "t" ALTER COLUMN "b" DROP NOT NULL`,
			},
		},
		{
			name:        "mysql",
			dialect:     platform.MySQL,
			caps:        capability.MySQL84(),
			declared:    "CREATE TABLE t (a INT, b INT, PRIMARY KEY (a, b));\n",
			wantForward: []string{"ALTER TABLE `t` MODIFY COLUMN `a` INT NOT NULL;", "ALTER TABLE `t` MODIFY COLUMN `b` INT NOT NULL;"},
			wantReverse: []string{
				"ALTER TABLE `t` DROP PRIMARY KEY", "ALTER TABLE `t` MODIFY COLUMN `a` integer", "ALTER TABLE `t` MODIFY COLUMN `b` integer",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			forward, reverse := tableKeyPlan(c, test.dialect, test.caps, [3]string{"t", "a", "b"}, "integer", test.declared)

			for _, want := range test.wantForward {
				c.Assert(forward, qt.Contains, want)
			}
			c.Assert(statementHeads(reverse), qt.DeepEquals, test.wantReverse)
		})
	}
}
