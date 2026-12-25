package lint

import (
	"slices"
	"strings"

	"ptah.run/internal/lintkit"
)

// rowsRemovedMessages say how a statement removes rows, by the way it does
// ([lintkit.RowRemoval]).
var rowsRemovedMessages = map[lintkit.RowRemoval]string{
	lintkit.DeletesEveryRow: "this DELETE has no condition that keeps a row, so every row it reaches is removed, " +
		"every row of its table in the plain form; name the rows in a WHERE clause, or take a verified backup first",
	lintkit.MergeDeletes: "a MERGE with a DELETE arm removes the target rows the arm matches, " +
		"every row the source does not hold under WHEN NOT MATCHED BY SOURCE; take a verified backup first",
	lintkit.DeletesDuplicates: "ALTER IGNORE TABLE deletes each row whose new key another row already holds, " +
		"where the statement without IGNORE fails and keeps them all; find the duplicates and settle them first",
}

// rowsRemovedRule reports destructive/delete-rows on a statement that removes rows no
// condition of its own selects ([lintkit.RemovedRows]), and on ClickHouse's
// ALTER TABLE ... DELETE with a condition true for every row. A DELETE whose
// WHERE clause can keep a row is a change of data its author described, and is
// not reported.
func rowsRemovedRule() Rule {
	const name, title = "destructive/delete-rows", "rows deleted without a condition"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			return existingTableFindings(file, name, title, func(stmt *Statement) (string, []Subject) {
				removal := lintkit.RemovedRows(stmt.Words, stmt.Canonical)
				if removal == lintkit.NoRemoval && dropsFromTable(file.dialect, stmt, lintkit.DropsRows) {
					removal = lintkit.DeletesEveryRow
				}
				return rowsRemovedMessages[removal], nil
			})
		},
	}
}

// columnClearedRule reports destructive/clear-column on ClickHouse's CLEAR COLUMN, which
// keeps the column and removes what the rows hold in it.
func columnClearedRule() Rule {
	const name, title = "destructive/clear-column", "column values cleared"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			return existingTableFindings(file, name, title, func(stmt *Statement) (string, []Subject) {
				subjects := tableDropSubjects(file.dialect, stmt.Words, stmt.sourceWords, lintkit.ClearsColumn)
				if len(subjects) == 0 {
					return "", nil
				}
				return "CLEAR COLUMN sets every value of the column back to its default, in the whole table or in the partition it names, " +
					"and nothing a rollback of this migration does restores them; take a verified backup first", subjects
			})
		},
	}
}

// partitionDroppedRule reports destructive/drop-partition on a clause that removes the rows
// of a partition: DROP and TRUNCATE PARTITION, and ClickHouse's DROP PART, DROP
// DETACHED PARTITION and REPLACE PARTITION.
func partitionDroppedRule() Rule {
	const name, title = "destructive/drop-partition", "partition dropped with its rows"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			return existingTableFindings(file, name, title, func(stmt *Statement) (string, []Subject) {
				if !dropsFromTable(file.dialect, stmt, lintkit.DropsPartition) {
					return "", nil
				}
				return "dropping, truncating or replacing a partition deletes every row it holds, with no separate DELETE " +
					"and nothing a rollback of this migration restores; take a verified backup of the partition first", nil
			})
		},
	}
}

// dropsFromTable reports an ALTER TABLE with a clause that takes away an object
// of kind.
func dropsFromTable(dialect string, stmt *Statement, kind lintkit.TableDropKind) bool {
	return slices.ContainsFunc(lintkit.TableDrops(dialect, stmt.Words), func(drop lintkit.TableDrop) bool { return drop.Kind == kind })
}

// existingTableFindings reports each statement of an up file that message gives
// a text for, except one that changes only a table the file itself created:
// nothing that table holds was there before the file ran.
func existingTableFindings(file *File, rule, title string, message func(*Statement) (string, []Subject)) []Finding {
	if !file.IsUp {
		return nil
	}
	var findings []Finding
	created := make(map[string]bool)
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if ref := lintkit.CreatedTableRef(stmt.Words); ref != "" && !lintkit.CreatesTableIfNotExists(stmt.Words) {
			created[ref] = true
			continue
		}
		if a, b, ok := exchangedTables(stmt.Words, stmt.sourceWords); ok {
			exchangeCreated(created, a, b)
			continue
		}
		text, subjects := message(stmt)
		if text == "" || lintkit.RefersToCreated(created, changedTable(stmt).Normalized) {
			continue
		}
		findings = append(findings, Finding{
			Rule:     rule,
			Title:    title,
			Severity: SeverityError,
			File:     file.Path,
			Line:     stmt.Line,
			Message:  text,
			Context:  statementFindingContext(i, subjects...),
		})
	}
	return findings
}

// changedTable is the one table an ALTER TABLE or a DELETE changes, and an empty
// reference for any other statement.
func changedTable(stmt *Statement) lintkit.TableReference {
	if lintkit.IsAlterTable(stmt.Words) {
		return lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)
	}
	return lintkit.DeletedTable(stmt.Words, stmt.sourceWords)
}

// replacingVerb is the statement that replaces a table, as its words spell it:
// CREATE OR REPLACE TABLE or REPLACE TABLE.
func replacingVerb(w []string) string {
	at, _ := lintkit.ReplacesTable(w)
	return strings.Join(w[:at], " ")
}
