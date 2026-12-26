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

// wordRE matches a line that has the form of a directive and may name no
// direction, such as `-- migrate:rollback` or `-- migrate:down;`. With a blank
// beside the colon, a line has that form when the word down follows, whatever
// stands behind it, as in `-- migrate: down -- drop a`, or when one word does,
// with options and marks at most, as in `-- migrate: dwon ;`.
// `-- migrate: copy the rows` is prose.
var wordRE = regexp.MustCompile(`(?i)^\s*--\s*migrate(?::\S|\s*:\s*(?:down\b.*|\S+(?:\s+\S+:\S+)*\W*)\s*$)`)

// byteOrderMark may stand at the start of a file. dbmate leaves it out.
const byteOrderMark = "\ufeff"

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
	for line := range strings.SplitSeq(strings.TrimPrefix(content, byteOrderMark), "\n") {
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

// Resembled reports a line that has the form of a directive and that dbmate
// reads as a comment, such as `-- MIGRATE:DOWN` or `-- migrate:dwon`. direction is
// empty where the line names none.
func Resembled(line string) (direction Direction, ok bool) {
	if _, _, directive := DirectiveOf(line); directive {
		return "", false
	}
	if match := misspelledRE.FindStringSubmatch(line); match != nil {
		return Direction(strings.ToLower(match[1])), true
	}
	return "", wordRE.MatchString(line)
}

// Split reads content into its sections, in file order. A file may hold several
// pairs of up and down sections.
//
// It refuses a file dbmate would not run: SQL above the first `-- migrate:up`,
// which belongs to no section, and up and down sections that do not take turns.
// It also refuses a line that names a direction in a spelling dbmate reads as a
// comment, such as `-- MIGRATE:DOWN`. dbmate runs the lines under it with the
// section above, and its author meant the opposite.
//
// dbmate refuses a file that ends in an up section. Split takes it, because an
// up section with no rollback loses nothing, unless a line of that section has
// the form of a directive and is none, such as `-- migrate:dwon`. That line may
// be the missing directive, and the lines under it the rollback.
//
// The error names the line and not the file, which the caller knows.
func Split(content string) ([]Section, error) {
	content = strings.TrimPrefix(content, byteOrderMark)
	var sections []Section
	// unknown is the error for the first line of the open section that has the
	// form of a directive and is none.
	var unknown error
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
					index+1, strings.TrimRight(line, " \t\r"), "-- migrate:"+strings.ToLower(match[1]))
			}
			if unknown == nil && wordRE.MatchString(line) {
				unknown = fmt.Errorf("line %d: dbmate has no directive %q, and no %q follows the up section, so the lines "+
					"under it would run as part of the migration; correct the directive, or change the comment",
					index+1, strings.TrimSpace(line), "-- migrate:down")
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
		unknown = nil
		sections = append(sections, Section{Direction: direction, NoTransaction: disablesTransaction(options)})
	}
	if unknown != nil && len(sections) > 0 && sections[len(sections)-1].Direction == Up {
		return nil, unknown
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
