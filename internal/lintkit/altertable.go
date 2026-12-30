package lintkit

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// alterTableOptions are the options every dialect takes between the table of
// an ALTER TABLE and its first action, each as its words. No engine starts an
// action with the words of another one's option, so one list serves them all
// and a reader of a statement's words need not know its dialect.
var alterTableOptions = descriptortable.NewIndex(func(dialects []descriptor.Dialect) [][]string {
	var options [][]string
	for _, described := range dialects {
		for _, option := range described.Lint.AlterTableOptions {
			options = append(options, strings.Fields(option))
		}
	}
	return options
})

// skipAlterTableOptions returns the index past the options at w[j], the word
// after an ALTER TABLE's table.
func skipAlterTableOptions(w []string, j int) int {
	for {
		next := j
		for _, option := range alterTableOptions.Get() {
			if optionAt(w[j:], option) {
				next = j + len(option)
				break
			}
		}
		if next == j {
			return j
		}
		j = next
	}
}

// optionAt reports whether w starts with option, whose ? stands for any word.
func optionAt(w, option []string) bool {
	if len(w) < len(option) {
		return false
	}
	for i, word := range option {
		if word != "?" && word != w[i] {
			return false
		}
	}
	return true
}

// ColumnTypeModification returns the offset of the name in a ClickHouse
// MODIFY COLUMN that supplies a type. The mutation and data-loss checks
// must agree on property-only changes such as REMOVE DEFAULT.
func ColumnTypeModification(clause []string) (int, bool) {
	if !HasWordPrefix(clause, "MODIFY", "COLUMN") {
		return 0, false
	}
	name := SkipIfExists(clause, 2)
	if name+1 >= len(clause) || !IdentLike(clause[name]) {
		return 0, false
	}
	switch clause[name+1] {
	case "REMOVE", "COMMENT", "CODEC", "TTL", "DEFAULT", "ALIAS", "MATERIALIZED", "RESET", "MODIFY", "SET", "SETTINGS", "FIRST", "AFTER":
		return 0, false
	}
	return name, IdentLike(clause[name+1])
}
