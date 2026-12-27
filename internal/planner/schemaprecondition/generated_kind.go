package schemaprecondition

import (
	"fmt"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/planrefusal"
)

// RefuseGeneratedKindChanges refuses a diff that changes the kind of an
// existing generated column, such as STORED to VIRTUAL. ALTER COLUMN SET
// EXPRESSION keeps the kind a column holds: measured on PostgreSQL 18, the
// statement over a VIRTUAL column declared STORED runs, the column stays
// VIRTUAL, and the next comparison plans the same statement again. No
// statement this planner writes changes the kind in place, so the plan stops
// and names every such column rather than write one that changes nothing. The
// refusal carries the columns, so a plan report names each one with both kinds.
func RefuseGeneratedKindChanges(dialect string, caps capability.Capabilities, diff *difftypes.SchemaDiff) error {
	if diff == nil {
		return nil
	}
	var columns []planrefusal.GeneratedKind
	var clauses []string
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if _, changed := column.Changes["generated"]; !changed {
				continue
			}
			held := strings.ToUpper(strings.TrimSpace(column.PreviousGeneratedKind))
			declared := strings.ToUpper(strings.TrimSpace(column.Desired.GeneratedKind))
			if !unsupportedGeneratedKind(dialect, caps, held, declared) {
				continue
			}
			if held == "" {
				held = "plain"
			}
			if declared == "" {
				declared = "plain"
			}
			columns = append(columns, planrefusal.GeneratedKind{
				Table: table.TableName, Column: column.ColumnName, HeldKind: held, DeclaredKind: declared,
			})
			clauses = append(clauses, fmt.Sprintf("generated column %s.%s is %s and the schema declares it %s; "+
				"the %s planner cannot change a generated column's kind in place, "+
				"so %s",
				table.TableName, column.ColumnName, held, declared, dialect, generatedKindRemedy(held, declared)))
		}
	}
	if len(columns) == 0 {
		return nil
	}
	return &planrefusal.GeneratedKindError{
		Columns: columns,
		Err:     fmt.Errorf("%w: %s", ptaherr.ErrUnsupportedFeature, strings.Join(clauses, "; ")),
	}
}

func generatedKindRemedy(held, declared string) string {
	if held == "plain" || declared == "plain" {
		return "drop the column and add it back in an explicit migration"
	}
	return "drop the column and add it back, or declare it " + held
}

// unsupportedGeneratedKind reports the in-place transitions the owning
// planner cannot carry. A renderer that uses MODIFY can restate a MySQL
// stored column as plain, but removing VIRTUAL would discard its generation
// without any stored values to preserve.
func unsupportedGeneratedKind(dialect string, caps capability.Capabilities, held, declared string) bool {
	if held == declared {
		return false
	}
	switch dialect {
	case platform.MySQL, platform.MariaDB:
		return held != "" && declared != "" ||
			held == "" && declared == "VIRTUAL" ||
			held == "VIRTUAL" && declared == ""
	case platform.Postgres:
		return held != "" && (held != "STORED" || declared != "" || !caps.Has(capability.DropStoredGeneratedExpression))
	case platform.CockroachDB, platform.YugabyteDB:
		return held != ""
	default:
		return held != "" && declared == ""
	}
}
