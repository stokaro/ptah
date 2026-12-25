package lint

import (
	"fmt"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintscan"
)

// ObservedChange is what a dev database showed one statement of an up file to
// change, for a statement whose words do not show what it runs: a DO block, a
// CALL, a SELECT of a function.
type ObservedChange struct {
	// Version is the migration version of the file.
	Version int64
	// Index is the place of the statement among those statements of the file,
	// from 0.
	Index int
	// SQL are DDL statements in the dialect of the run that make the same
	// change of the schema, one statement in each: `DROP TABLE "users"` for a
	// block that built and executed that statement.
	SQL []string
}

// observations reads [Options.Observed] along the statements of one file.
type observations struct {
	mode    lintscan.Mode
	version int64
	changes []ObservedChange
	// next is the place of the next statement that hides what it runs.
	next int
}

// newObservations returns the observations of file, or nil where the
// statements a block holds are judged by their text: in a run that observed
// nothing, and in a down file, which no replay runs.
func newObservations(mode lintscan.Mode, file *File, observed []ObservedChange) *observations {
	if observed == nil || !file.IsUp {
		return nil
	}
	return &observations{mode: mode, version: file.Version, changes: observed}
}

// hidden reports a file with a statement whose words do not show what it runs,
// once the statements were read.
func (o *observations) hidden() bool { return o != nil && o.next > 0 }

// carrier is what the dev database shows statement to have run, and nil for a
// statement whose words show it. attached is statement as a rule reads it.
func (o *observations) carrier(
	statement lintext.Statement,
	attached Statement,
	directive func(comment string) ([]noLintTarget, error),
) (*carrier, error) {
	if !o.mode.HidesWhatItRuns(statement) {
		return nil, nil
	}
	index := o.next
	o.next++
	observed := &carrier{}
	for _, change := range o.changes {
		if change.Version != o.version || change.Index != index {
			continue
		}
		for _, sql := range change.SQL {
			read := lintscan.Split(sql, o.mode)
			if len(read) != 1 {
				return nil, fmt.Errorf("line %d: an observed change holds %d statements instead of one: %s", statement.Line, len(read), sql)
			}
			stmt, err := placeCarried(lintscan.CarriedStatement{Statement: read[0]}, statement, attached, directive)
			if err != nil {
				return nil, err
			}
			stmt.observed = true
			observed.statements = append(observed.statements, *stmt)
		}
	}
	return observed, nil
}
