// Package dbmatesql reads a dbmate migration file: which lines are its
// `-- migrate:up` and `-- migrate:down` directives, and the SQL under each.
//
// The native importer and the Atlas-compatible reader both take the file apart
// here. A directive one of them read as a comment would leave a rollback at the
// end of the migration it reverts, and a comment read as a directive would drop
// the SQL under it.
package dbmatesql

import (
	"fmt"
	"regexp"
	"strings"

	"ptah.run/internal/sqlscript"
)

// Direction is the side of a migration a directive opens.
type Direction string

// The directions a directive names.
const (
	Up   Direction = "up"
	Down Direction = "down"
)

// directiveRE matches a directive as dbmate does: at the start of the line, in
// lower case, with any run of blanks or none after the dashes, and nothing but
// options after the direction.
var directiveRE = regexp.MustCompile(`^--\s*migrate:(up|down)(?:\s+(\S.*?))?\s*$`)

// misspelledRE matches a line that names a direction and nothing else besides
// options, and that [directiveRE] passes over for its case or its blanks.
var misspelledRE = regexp.MustCompile(`(?i)^\s*--\s*migrate\s*:\s*(up|down)(?:\s+\S+:\S+)*\s*$`)

// DirectiveOf reports the direction line opens, with the options that follow it.
//
// dbmate has these two directives and no other, so `-- migrate: copy the rows`
// is a comment.
func DirectiveOf(line string) (direction Direction, options string, ok bool) {
	match := directiveRE.FindStringSubmatch(line)
	if match == nil {
		return "", "", false
	}
	return Direction(match[1]), match[2], true
}

// HasUp reports whether content opens an up section, which is what makes a file
// a dbmate migration.
func HasUp(content string) bool {
	for line := range strings.SplitSeq(content, "\n") {
		if direction, _, ok := DirectiveOf(line); ok && direction == Up {
			return true
		}
	}
	return false
}

// Section is the SQL under one directive, as its author wrote it.
type Section struct {
	Direction Direction
	SQL       string
	// NoTransaction reports the option transaction:false.
	NoTransaction bool
}

// Split reads content into its sections, in file order. A file may hold several
// pairs of up and down sections.
//
// It refuses a file dbmate would not run: SQL above the first `-- migrate:up`,
// which belongs to no section, and up and down sections that do not take turns.
// A file that ends after an up section passes, and has no rollback. It also
// refuses a line that names a direction in
// a spelling dbmate reads as a comment, such as `-- MIGRATE:DOWN`. dbmate runs
// the lines under it with the section above, and its author meant the opposite.
//
// The error names the line and not the file, which the caller knows.
func Split(content string) ([]Section, error) {
	content = strings.TrimPrefix(content, "\ufeff")
	var sections []Section
	var body []string
	// closeSection gives the section that ends here the lines read under it.
	closeSection := func() {
		if len(sections) > 0 {
			sections[len(sections)-1].SQL = strings.Join(body, "\n")
		}
		body = nil
	}
	for index, line := range strings.Split(content, "\n") {
		direction, options, ok := DirectiveOf(line)
		if !ok {
			if match := misspelledRE.FindStringSubmatch(line); match != nil {
				return nil, fmt.Errorf("line %d: dbmate reads %q as a comment, because it takes a directive in lower case "+
					"at the start of a line only; write %q",
					index+1, strings.TrimSpace(line), "-- migrate:"+strings.ToLower(match[1]))
			}
			body = append(body, line)
			continue
		}
		if len(sections) == 0 && !sqlscript.CommentOnly(strings.Join(body, "\n")) {
			return nil, fmt.Errorf("line %d: SQL stands above the first %q, and dbmate refuses such a file", index+1, "-- migrate:up")
		}
		previous := Down
		if len(sections) > 0 {
			previous = sections[len(sections)-1].Direction
		}
		if direction == previous {
			return nil, fmt.Errorf("line %d: %q does not follow %q, and dbmate refuses such a file",
				index+1, "-- migrate:"+direction, "-- migrate:"+opposite(direction))
		}
		closeSection()
		sections = append(sections, Section{Direction: direction, NoTransaction: disablesTransaction(options)})
	}
	closeSection()
	return sections, nil
}

func opposite(direction Direction) Direction {
	if direction == Up {
		return Down
	}
	return Up
}

// disablesTransaction reports whether a directive's options carry
// transaction:false.
func disablesTransaction(options string) bool {
	disabled := false
	for option := range strings.FieldsSeq(options) {
		if value, ok := strings.CutPrefix(option, "transaction:"); ok {
			disabled = value == "false"
		}
	}
	return disabled
}
