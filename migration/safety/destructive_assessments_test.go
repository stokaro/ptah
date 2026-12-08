package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/safety"
)

// TestDestructiveAssessments keeps the destructive assessments in their order
// and drops the others, and HasDestructiveAssessment answers whether it kept
// any.
func TestDestructiveAssessments(t *testing.T) {
	dropAudit := safety.StatementAssessment{Index: 1, Statement: "DROP TABLE audit;", Severity: safety.Destructive}
	addNote := safety.StatementAssessment{Index: 2, Statement: "ALTER TABLE t ADD note text;", Severity: safety.Safe}
	renameUsers := safety.StatementAssessment{Index: 3, Statement: "ALTER TABLE users RENAME TO people;", Severity: safety.Warning}
	dropNotes := safety.StatementAssessment{Index: 4, Statement: "DROP TABLE notes;", Severity: safety.Destructive}
	tests := []struct {
		name            string
		assessments     []safety.StatementAssessment
		want            []safety.StatementAssessment
		wantDestructive bool
	}{
		{
			name:            "mixed severities",
			assessments:     []safety.StatementAssessment{dropAudit, addNote, renameUsers, dropNotes},
			want:            []safety.StatementAssessment{dropAudit, dropNotes},
			wantDestructive: true,
		},
		{name: "none destructive", assessments: []safety.StatementAssessment{addNote, renameUsers}},
		{name: "no assessment"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			input := append([]safety.StatementAssessment(nil), test.assessments...)

			got := safety.DestructiveAssessments(input)

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(safety.HasDestructiveAssessment(input), qt.Equals, test.wantDestructive)
			c.Assert(input, qt.DeepEquals, test.assessments)
		})
	}
}
