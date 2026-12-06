package mysql_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// alteredProcedure is a diff that changes the procedure rt of the database
// shop, where the read found heldOnShopRt, in changes.
func alteredProcedure(changes map[string]string, desired schemamodel.Function) *difftypes.SchemaDiff {
	diff := replacedProcedure("rt", heldOnShopRt()...)
	desired.Name, desired.Kind, desired.Language = "rt", schemamodel.FunctionKindProcedure, "sql"
	diff.FunctionsModified[0].Changes = changes
	diff.FunctionsModified[0].Desired = desired
	return diff
}

// A change of a MySQL or MariaDB routine confined to its data access, SQL
// SECURITY and COMMENT is one ALTER PROCEDURE. Nothing is dropped, so the
// privileges on the routine stay where they are and none is granted again,
// and the definer and the sql_mode stay as the server holds them.
func TestPlan_AltersARoutineWhoseCharacteristicsChange(t *testing.T) {
	tests := []struct {
		name    string
		changes map[string]string
		desired schemamodel.Function
		want    []string
	}{
		{
			name:    "the data access",
			changes: map[string]string{"data_access": "READS SQL DATA -> MODIFIES SQL DATA"},
			desired: schemamodel.Function{
				Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA", Security: "DEFINER",
				SQLMode: new("NO_ENGINE_SUBSTITUTION"), Body: "BEGIN UPDATE t SET n = 1; END",
			},
			want: []string{"-- Alter procedure rt: data_access\n" +
				"ALTER PROCEDURE `rt` MODIFIES SQL DATA SQL SECURITY DEFINER COMMENT ''"},
		},
		{
			name: "the security and the comment",
			changes: map[string]string{
				"security": "DEFINER -> INVOKER", "comment": " -> audits",
			},
			desired: schemamodel.Function{
				Volatility: "VOLATILE", Security: "INVOKER", Comment: "audits", Body: "BEGIN SELECT 2; END",
			},
			want: []string{"-- Alter procedure rt: comment, security\n" +
				"ALTER PROCEDURE `rt` READS SQL DATA SQL SECURITY INVOKER COMMENT 'audits'"},
		},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()),
					alteredProcedure(test.changes, test.desired), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(statements, qt.DeepEquals, test.want)
			})
		}
	}
}

// A change beside the characteristics needs a CREATE, so the routine is
// dropped and created again, under its mode, and its privileges are granted
// again: the body, the deterministic flag and the sql_mode are not
// characteristics an ALTER sets, and neither is a security mode the ALTER
// cannot write.
func TestPlan_ReplacesARoutineWhoseOtherPartsChange(t *testing.T) {
	tests := []struct {
		name    string
		changes map[string]string
	}{
		{name: "the body beside the data access", changes: map[string]string{
			"body": "BEGIN SELECT 1; END -> BEGIN SELECT 2; END", "data_access": "READS SQL DATA -> MODIFIES SQL DATA",
		}},
		{name: "the volatility", changes: map[string]string{"volatility": "IMMUTABLE -> VOLATILE"}},
		{name: "the sql_mode", changes: map[string]string{"sql_mode": "STRICT_TRANS_TABLES -> NO_ENGINE_SUBSTITUTION"}},
		{name: "a security mode the ALTER cannot write", changes: map[string]string{"security": "DEFINER -> "}},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()),
					alteredProcedure(test.changes, schemamodel.Function{
						Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA",
						SQLMode: new("NO_ENGINE_SUBSTITUTION"), Body: "BEGIN SELECT 2; END",
					}), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(statements, qt.HasLen, 8)
				c.Assert(statements[0], qt.Matches, "(?s)-- Replace procedure rt: .*\nDROP PROCEDURE IF EXISTS `rt`")
				c.Assert(statements[3], qt.Equals, "CREATE PROCEDURE `rt`() NOT DETERMINISTIC MODIFIES SQL DATA BEGIN SELECT 2; END")
			})
		}
	}
}
