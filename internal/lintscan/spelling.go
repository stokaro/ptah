package lintscan

import (
	"slices"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// spellings are the words by which a dialect spells a statement every dialect
// has in another way. The words rules read are the shared ones, so a rule for
// ALTER TABLE reads MariaDB's ALTER ONLINE TABLE, and one for DROP TABLE reads
// MySQL's DROP TABLES. A rule that compared each spelling for itself would
// pass over the one it does not know, and so would the apply gate behind it.
type spellings struct {
	// alterTable are the words that may stand between ALTER and TABLE
	// ([descriptor.Lint.AlterTableWords]).
	alterTable []string
	// pluralTables reads DROP TABLES and RENAME TABLES as DROP TABLE and
	// RENAME TABLE ([descriptor.StatementForms.PluralTables]).
	pluralTables bool
}

var spellingsByDialect = descriptortable.New(func(described descriptor.Dialect) spellings {
	return spellings{
		alterTable:   described.Lint.AlterTableWords,
		pluralTables: described.Grammar.Forms.PluralTables,
	}
})

// everySpelling is the spellings of all dialects together, for a run that names
// none.
var everySpelling = descriptortable.NewIndex(func(dialects []descriptor.Dialect) spellings {
	var all spellings
	for _, described := range dialects {
		all.alterTable = append(all.alterTable, described.Lint.AlterTableWords...)
		all.pluralTables = all.pluralTables || described.Grammar.Forms.PluralTables
	}
	return all
})

// shared returns a statement's words in the shared spelling. The two forms
// stay parallel: a word that goes, goes from both.
func (s spellings) shared(words statementWords) statementWords {
	upper := words.upper
	switch {
	case len(upper) < 2:
		return words
	case upper[0] == "ALTER":
		table := 1
		for table < len(upper) && slices.Contains(s.alterTable, upper[table]) {
			table++
		}
		if table < len(upper) && upper[table] == "TABLE" {
			return statementWords{
				upper:  slices.Delete(upper, 1, table),
				source: slices.Delete(words.source, 1, table),
			}
		}
	case s.pluralTables && (upper[0] == "DROP" || upper[0] == "RENAME"):
		table := 1
		if upper[table] == "TEMPORARY" {
			table++
		}
		if table < len(upper) && upper[table] == "TABLES" {
			upper[table], words.source[table] = "TABLE", "TABLE"
		}
	}
	return words
}
