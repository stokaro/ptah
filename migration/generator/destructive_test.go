package generator_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/generator"
	"ptah.run/migration/safety"
)

// dropAudit and dropNotes are the assessments of two destructive statements.
var (
	dropAudit = safety.StatementAssessment{
		Statement: "DROP TABLE audit;", Severity: safety.Destructive, Reason: "DROP TABLE removes the table and all rows",
	}
	dropNotes = safety.StatementAssessment{
		Statement: "DROP TABLE notes;", Severity: safety.Destructive, Reason: "DROP TABLE removes the table and all rows",
	}
)

// TestDestructiveStatementsError_Summary describes the destructive statements
// in one line without naming an option: the first statement without its
// semicolon, why it is destructive, and how many more there are. A statement of
// more than one line is named by its first line, and a native operation by its
// kind and its subject.
func TestDestructiveStatementsError_Summary(t *testing.T) {
	tests := []struct {
		name        string
		destructive []safety.StatementAssessment
		want        string
	}{
		{
			name:        "one statement",
			destructive: []safety.StatementAssessment{dropAudit},
			want:        "DROP TABLE audit (DROP TABLE removes the table and all rows)",
		},
		{
			name:        "two statements",
			destructive: []safety.StatementAssessment{dropAudit, dropNotes},
			want:        "DROP TABLE audit (DROP TABLE removes the table and all rows), and 1 more",
		},
		{
			name:        "three statements",
			destructive: []safety.StatementAssessment{dropAudit, dropNotes, dropNotes},
			want:        "DROP TABLE audit (DROP TABLE removes the table and all rows), and 2 more",
		},
		{
			name: "a statement of more than one line",
			destructive: []safety.StatementAssessment{{
				Statement: "ALTER TABLE audit\n  DROP COLUMN note;", Severity: safety.Destructive, Reason: "DROP COLUMN removes the column and its values",
			}},
			want: "ALTER TABLE audit (DROP COLUMN removes the column and its values)",
		},
		{
			name: "a native operation",
			destructive: []safety.StatementAssessment{{
				NodeType: "drop_table", Subject: "audit", Severity: safety.Destructive, Reason: "the table and its rows are removed",
			}},
			want: "drop_table audit (the table and its rows are removed)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			refusal := &generator.DestructiveStatementsError{Destructive: test.destructive}

			c.Assert(refusal.Summary(), qt.Equals, test.want)
			c.Assert(refusal.Error(), qt.Equals, "destructive migration statements require AllowDestructive: "+test.want)
		})
	}
}

// TestDestructiveStatementsError_ReadThroughAWrap finds the refusal with
// errors.As under a wrap, which is how a command line finds it to name its
// own flag.
func TestDestructiveStatementsError_ReadThroughAWrap(t *testing.T) {
	c := qt.New(t)
	wrapped := fmt.Errorf("generate: %w", &generator.DestructiveStatementsError{Destructive: []safety.StatementAssessment{dropAudit}})

	var refusal *generator.DestructiveStatementsError

	c.Assert(wrapped, qt.ErrorAs, &refusal)
	c.Assert(refusal.Destructive, qt.DeepEquals, []safety.StatementAssessment{dropAudit})
}

// TestDestructiveStatementsError_NoStatement says only that destructive
// statements require AllowDestructive when the error holds no statement, a
// nil error included, and leaves no colon behind for a summary that is not
// there.
func TestDestructiveStatementsError_NoStatement(t *testing.T) {
	tests := []struct {
		name    string
		refusal *generator.DestructiveStatementsError
	}{
		{name: "nil", refusal: nil},
		{name: "empty", refusal: &generator.DestructiveStatementsError{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.refusal.Summary(), qt.Equals, "")
			c.Assert(test.refusal.Error(), qt.Equals, "destructive migration statements require AllowDestructive")
		})
	}
}
