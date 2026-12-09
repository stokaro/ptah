package generator

import (
	"fmt"
	"strings"

	"ptah.run/migration/safety"
)

// DestructiveStatementsError is the error [PlanMigration] and
// [GenerateMigration] return, before any file is written, when
// [GenerateMigrationOptions.CheckDestructive] is set,
// [GenerateMigrationOptions.AllowDestructive] is not, and the planned up
// migration holds a destructive statement.
//
// A command line that maps the options to flags finds the error with
// [errors.As] and words the refusal with its own flag and
// [DestructiveStatementsError.Summary], so the option name never reaches its
// user.
type DestructiveStatementsError struct {
	// Destructive holds the assessment of each destructive statement, in the
	// order the migration runs them. In an error the generator returns it is
	// never empty.
	Destructive []safety.StatementAssessment
}

// destructiveRefusal is the text of every refusal, before the summary.
const destructiveRefusal = "destructive migration statements require AllowDestructive"

// Error names the first destructive statement, why it is destructive, and how
// many more there are, in the terms of [GenerateMigrationOptions]. An error
// with no statement, a nil one included, says only that destructive statements
// require AllowDestructive.
func (e *DestructiveStatementsError) Error() string {
	summary := e.Summary()
	if summary == "" {
		return destructiveRefusal
	}
	return destructiveRefusal + ": " + summary
}

// Summary describes the destructive statements in one line and names no
// option: the first statement, why it is destructive, and how many more there
// are. A statement of more than one line is named by its first line, and a
// native operation, which has no statement, by its kind and its subject. An
// error with no statement, a nil one included, has an empty summary.
func (e *DestructiveStatementsError) Summary() string {
	if e == nil || len(e.Destructive) == 0 {
		return ""
	}
	first := e.Destructive[0]
	statement, _, _ := strings.Cut(strings.TrimSpace(first.Statement), "\n")
	if statement == "" {
		statement = strings.TrimSpace(first.NodeType + " " + first.Subject)
	}
	description := fmt.Sprintf("%s (%s)", strings.TrimSuffix(statement, ";"), first.Reason)
	switch more := len(e.Destructive) - 1; more {
	case 0:
		return description
	case 1:
		return description + ", and 1 more"
	default:
		return fmt.Sprintf("%s, and %d more", description, more)
	}
}
