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

// rowLoss is what a statement takes from the rows of tables: the text of the
// finding, empty where it takes nothing, what the finding names, and the tables
// that lose the rows. An empty reference among them is a table the statement
// does not show.
type rowLoss struct {
	text     string
	subjects []Subject
	from     []lintkit.TableReference
}

// rowsRemovedRule reports destructive/delete-rows on a statement that removes rows no
// condition of its own selects ([lintkit.RowsRemoved]), and on ClickHouse's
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
			return existingTableFindings(file, name, title, func(stmt *Statement) rowLoss {
				if len(tableDropsOf(file.dialect, stmt, lintkit.DropsRows)) > 0 {
					return rowLoss{text: rowsRemovedMessages[lintkit.DeletesEveryRow], from: alteredTable(stmt)}
				}
				var loss rowLoss
				for _, removed := range lintkit.RowsRemoved(stmt.Words, stmt.sourceWords, stmt.Canonical) {
					if loss.text == "" {
						loss.text = rowsRemovedMessages[removed.How]
					}
					loss.from = append(loss.from, removed.Table)
				}
				return loss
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
			return existingTableFindings(file, name, title, func(stmt *Statement) rowLoss {
				subjects := tableDropSubjects(file.dialect, stmt.Words, stmt.sourceWords, lintkit.ClearsColumn)
				if len(subjects) == 0 {
					return rowLoss{}
				}
				return rowLoss{
					text: "CLEAR COLUMN sets every value of the column back to its default, in the whole table or in the partition it names, " +
						"and nothing a rollback of this migration does restores them; take a verified backup first",
					subjects: subjects,
					from:     alteredTable(stmt),
				}
			})
		},
	}
}

// partitionDroppedRule reports destructive/drop-partition on a clause that removes the rows
// of a partition: DROP and TRUNCATE PARTITION, and ClickHouse's DROP PART, DROP
// DETACHED PARTITION and REPLACE PARTITION; and on one that hands the rows of a
// table or a partition to another table ([lintkit.MovesRows]).
func partitionDroppedRule() Rule {
	const name, title = "destructive/drop-partition", "partition dropped with its rows"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			return existingTableFindings(file, name, title, func(stmt *Statement) rowLoss {
				if len(tableDropsOf(file.dialect, stmt, lintkit.DropsPartition)) > 0 {
					return rowLoss{
						text: "dropping, truncating or replacing a partition deletes every row it holds, with no separate DELETE " +
							"and nothing a rollback of this migration restores; take a verified backup of the partition first",
						from: alteredTable(stmt),
					}
				}
				moved := tableDropsOf(file.dialect, stmt, lintkit.MovesRows)
				if len(moved) == 0 {
					return rowLoss{}
				}
				loss := rowLoss{
					text: "this ALTER TABLE hands the rows of the table or of a partition to another table, and queries of this one " +
						"no longer find them; a DROP TABLE or a TRUNCATE of the other table then deletes them",
					from: alteredTable(stmt),
				}
				for _, move := range moved {
					if other := lintkit.ExchangedTable(stmt.Words, stmt.sourceWords, move.At); other.Normalized != "" {
						loss.from = append(loss.from, other)
					}
				}
				return loss
			})
		},
	}
}

// tableDropsOf are the clauses of an ALTER TABLE that take away an object of
// kind.
func tableDropsOf(dialect string, stmt *Statement, kind lintkit.TableDropKind) []lintkit.TableDrop {
	return slices.DeleteFunc(lintkit.TableDrops(dialect, stmt.Words), func(drop lintkit.TableDrop) bool { return drop.Kind != kind })
}

// alteredTable is the table an ALTER TABLE changes.
func alteredTable(stmt *Statement) []lintkit.TableReference {
	return []lintkit.TableReference{lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)}
}

// existingTableFindings reports each statement of an up file that takes rows
// from a table, as read reads it, except one that takes them only from tables
// the file itself made ([File.ownsTable]).
func existingTableFindings(file *File, rule, title string, read func(*Statement) rowLoss) []Finding {
	if !file.IsUp {
		return nil
	}
	var findings []Finding
	for i := range file.Statements {
		stmt := &file.Statements[i]
		loss := read(stmt)
		if loss.text == "" || !slices.ContainsFunc(loss.from, func(table lintkit.TableReference) bool { return !file.ownsTable(i, table) }) {
			continue
		}
		findings = append(findings, Finding{
			Rule:     rule,
			Title:    title,
			Severity: SeverityError,
			File:     file.Path,
			Line:     stmt.Line,
			Message:  loss.text,
			Context:  statementFindingContext(i, loss.subjects...),
		})
	}
	return findings
}

// replacingVerb is the statement that replaces a table, as its words spell it:
// CREATE OR REPLACE TABLE or REPLACE TABLE.
func replacingVerb(w []string) string {
	at, _ := lintkit.ReplacesTable(w)
	return strings.Join(w[:at], " ")
}
