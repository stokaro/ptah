package pglint

import (
	"cmp"
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

// pgWireFamily is the set of engines the SET NOT NULL spelling was measured
// on: PostgreSQL and the two built-in engines that speak its wire protocol.
// locking/set-not-null names each of them deliberately, one measurement per engine, where
// every other PG rule names postgres alone.
var pgWireFamily = []string{"postgres", "cockroachdb", "yugabytedb"}

// setNotNullConsequence says what each engine does with SET NOT NULL, as
// measured; the PostgreSQL sentence also answers a run with no dialect. The
// measurements are recorded beside data-dependent/set-not-null in migration lint, the rule that
// reports the same hazard where the spelling restates the whole column.
func setNotNullConsequence(dialect string) string {
	switch dialect {
	case "cockroachdb":
		return "SET NOT NULL validates every existing row in a schema-change job, and a row holding NULL fails it " +
			"(validation of column NOT NULL failed on row, SQLSTATE 23502); backfill first so the validation meets no NULL"
	case "yugabytedb":
		return "SET NOT NULL checks every existing row, and a row holding NULL aborts it (column contains null values); " +
			"backfill first so the check meets no NULL"
	default:
		return "SET NOT NULL scans the whole table under an ACCESS EXCLUSIVE lock to check existing rows, and a row holding NULL aborts it " +
			"(column contains null values); backfill first, then add CHECK (col IS NOT NULL) NOT VALID, validate it under a weaker lock, " +
			"and SET NOT NULL afterwards, which then scans nothing"
	}
}

// setNotNullRule (locking/set-not-null) reads the statement text: SET NOT NULL says what
// it does, and the row that decides the outcome is not in the schema. The
// columns a statement sets NOT NULL are its subjects, in the order the
// statement writes them. On the compatibility surface, which reports each
// column on its own, a statement that sets several asks for the state its
// version starts from, and its columns follow the table's order there; see
// [catalogOrder]. The native surface reports the statement once and asks for
// nothing.
func setNotNullRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "locking/set-not-null",
			Title:    "not-null validation scans existing rows",
			Severity: lintext.Warning,
			Targets:  pgWireFamily,
			Input:    lintext.InputBaselineRefinement,
		},
		BaselineSubjects: func(file *lintkit.File) []int {
			if file.Compatibility != atlasCompatibility {
				return nil
			}
			var statements []int
			for index := range file.Statements {
				stmt := &file.Statements[index]
				if lintkit.IsAlterTable(stmt.Words) && len(lintkit.SetNotNullColumns(stmt.Words, stmt.SourceWords)) > 1 {
					statements = append(statements, index)
				}
			}
			return statements
		},
		File: func(file *lintkit.File) []lintext.Violation {
			var findings []lintext.Violation
			for index := range file.Statements {
				stmt := &file.Statements[index]
				if !lintkit.IsAlterTable(stmt.Words) || !lintkit.ScanSetNotNull(stmt.Words) {
					continue
				}
				table := lintkit.AlterTableReference(stmt.Words, stmt.SourceWords)
				var subjects []lintext.Subject
				for _, column := range catalogOrder(file, table.Normalized, lintkit.SetNotNullColumns(stmt.Words, stmt.SourceWords)) {
					subjects = append(subjects, lintext.Subject{Kind: lintext.SubjectColumn, Name: column, Parent: table.Name})
				}
				findings = append(findings, lintext.Violation{
					Statement: index, Message: setNotNullConsequence(file.Target.Name), Subjects: subjects,
				})
			}
			return findings
		},
	}
}

// catalogOrder is columns, names of table's columns as a statement writes
// them, in the order the table holds them in the state the file's version
// starts from. A column that state does not hold, such as one an earlier
// statement of the version adds, follows the ones it holds, in the order the
// statement writes them, and a state that does not hold the table leaves the
// order as written.
//
// The order is the one the community Atlas binary reports the columns in,
// one warning each. Measured on v1.4.1 against PostgreSQL 17: on `t (id, c,
// d)`, `ALTER TABLE t ALTER COLUMN d SET NOT NULL, ALTER id SET NOT NULL,
// ALTER c SET NOT NULL` warns for id, c and d in that order, and on `t (mid,
// zeta, alpha)` the same statement shape warns for mid, zeta and alpha.
func catalogOrder(file *lintkit.File, table string, columns []string) []string {
	held := file.Baseline.TableColumns(table)
	if len(held) == 0 || len(columns) < 2 {
		return columns
	}
	position := make(map[string]int, len(held))
	for i, column := range held {
		position[lintkit.NormalizeIdent(column.Name)] = i
	}
	ordered := slices.Clone(columns)
	slices.SortStableFunc(ordered, func(a, b string) int {
		left, leftHeld := position[lintkit.NormalizeIdent(a)]
		right, rightHeld := position[lintkit.NormalizeIdent(b)]
		switch {
		case leftHeld && rightHeld:
			return cmp.Compare(left, right)
		case leftHeld != rightHeld:
			return map[bool]int{true: -1, false: 1}[leftHeld]
		default:
			return 0
		}
	})
	return ordered
}
