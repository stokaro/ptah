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
