package mysql_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
)

// handoverDesired declares the table v that takes the name of a view.
var handoverDesired = &schemamodel.Database{
	Tables: []schemamodel.Table{{Name: "v", StructName: "V"}},
	Fields: []schemamodel.Field{{Name: "id", StructName: "V", Type: "INT", Primary: true}},
}

// A view the plan drops while it creates a table under the same name is
// dropped ahead of the table: the servers this planner writes for keep tables
// and views in one namespace, and MySQL 8.4 answers CREATE TABLE v with Error
// 1050 while the view v exists. The plan drops the view once, and a view
// dropped for good beside it stays in the removal phase, after the tables.
func TestPlanner_GenerateMigrationAST_DropsAViewBeforeTheTableTakingItsName(t *testing.T) {
	for _, dialect := range mysqlFamilyDialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				TablesAdded:  difftypes.TableCreationsFor(handoverDesired, identifier.ForDialect(dialect), "v"),
				ViewsRemoved: difftypes.ViewChanges{{Name: "v", Body: "SELECT 1 AS id"}, {Name: "gone", Body: "SELECT 1 AS id"}},
			}

			sql := renderMySQLFamily(c, dialect, diff, handoverDesired)

			assertContainsBefore(c, sql, "DROP VIEW IF EXISTS v;", "CREATE TABLE v")
			assertContainsBefore(c, sql, "CREATE TABLE v", "DROP VIEW IF EXISTS gone;")
			c.Assert(strings.Count(sql, "DROP VIEW IF EXISTS v;"), qt.Equals, 1, qt.Commentf("%s", sql))
		})
	}
}

// A table the plan drops while it creates a view under the same name is
// dropped ahead of the view, the other direction of the same refusal. The
// foreign key another table holds on it is dropped first, since the server
// refuses to drop a table a key names, and its trigger is not dropped by name,
// since DROP TABLE takes it. A table dropped for good beside it stays in the
// removal phase, after the views.
func TestPlanner_GenerateMigrationAST_DropsATableBeforeTheViewTakingItsName(t *testing.T) {
	for _, dialect := range mysqlFamilyDialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect(dialect)
			diff := &difftypes.SchemaDiff{
				TablesRemoved: difftypes.TableRemovals{{Name: "v"}, {Name: "gone"}},
				ViewsAdded:    difftypes.ViewChanges{{Name: "v", Body: "SELECT id FROM t"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{
					Name: "c_v_fk", TableName: "c", Type: "FOREIGN KEY", Identity: constraintscope.Identity(semantics, "c", "c_v_fk"),
				}},
				TriggersRemoved: []difftypes.TriggerRef{{TriggerName: "v_audit", TableName: "v"}},
			}

			sql := renderMySQLFamily(c, dialect, diff, &schemamodel.Database{})

			assertContainsBefore(c, sql, "DROP FOREIGN KEY c_v_fk", "DROP TABLE IF EXISTS v;")
			assertContainsBefore(c, sql, "DROP TABLE IF EXISTS v;", "VIEW v AS")
			assertContainsBefore(c, sql, "VIEW v AS", "DROP TABLE IF EXISTS gone;")
			c.Assert(strings.Count(sql, "DROP TABLE IF EXISTS v;"), qt.Equals, 1, qt.Commentf("%s", sql))
			c.Assert(strings.Count(sql, "DROP FOREIGN KEY c_v_fk"), qt.Equals, 1, qt.Commentf("%s", sql))
			c.Assert(sql, qt.Not(qt.Contains), "v_audit")
		})
	}
}
