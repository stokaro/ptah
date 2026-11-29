package atlascodes_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/atlascodes"
	"ptah.run/migration/lint"
)

// strictFinding is a finding of rule at error severity with Ptah's message and
// the given subjects.
func strictFinding(rule string, subjects ...lint.Subject) lint.Finding {
	return lint.Finding{
		Rule: rule, Severity: lint.SeverityError, Message: "ptah message",
		Context: &lint.FindingContext{Subjects: subjects},
	}
}

var (
	foreignKey = lint.Subject{Kind: lint.SubjectConstraint, Name: "c_fk", Parent: "c", ConstraintType: lintext.BaselineForeignKey}
	checkKey   = lint.Subject{Kind: lint.SubjectConstraint, Name: "c_ck", Parent: "c", ConstraintType: lintext.BaselineCheck}
	untypedKey = lint.Subject{Kind: lint.SubjectConstraint, Name: "c_x", Parent: "c"}
	schemaS    = lint.Subject{Kind: lint.SubjectSchema, Name: `"s"`}
	tableT     = lint.Subject{Kind: lint.SubjectTable, Name: "t", Parent: `"s"`}
	tableU     = lint.Subject{Kind: lint.SubjectTable, Name: "u", Parent: `"s"`}
)

// TestStrictFinding_Kept pins the findings the strict policy reports and how
// it reports them, each measured against the community binary v1.3.0 on
// PostgreSQL 17: a dropped foreign key is a CD101 warning, a dropped schema a
// DS101 error, both in the community wording. A dropped constraint the dev database could not type keeps Ptah's rule and
// its error, so the run fails rather than passing in silence.
func TestStrictFinding_Kept(t *testing.T) {
	tests := []struct {
		name    string
		finding lint.Finding
		want    lint.Finding
	}{
		{
			name:    "a dropped foreign key",
			finding: strictFinding("integrity/drop-untyped-constraint", foreignKey),
			want: lint.Finding{Rule: "integrity/drop-untyped-constraint", Severity: lint.SeverityWarning,
				Message: `Dropping foreign-key constraint "c_fk"`, Context: &lint.FindingContext{Subjects: []lint.Subject{foreignKey}}},
		},
		{
			name:    "a dropped constraint the dev database could not type",
			finding: strictFinding("integrity/drop-untyped-constraint", untypedKey),
			want: lint.Finding{Rule: "integrity/drop-untyped-constraint", Severity: lint.SeverityError,
				Message: "ptah message", Context: &lint.FindingContext{Subjects: []lint.Subject{untypedKey}}},
		},
		{
			name:    "an empty schema",
			finding: strictFinding("destructive/drop-object", schemaS),
			want: lint.Finding{Rule: "destructive/drop-object", Severity: lint.SeverityError,
				Message: `Dropping schema "s"`, Context: &lint.FindingContext{Subjects: []lint.Subject{schemaS}}},
		},
		{
			name:    "a schema holding one table",
			finding: strictFinding("destructive/drop-object", schemaS, tableT),
			want: lint.Finding{Rule: "destructive/drop-object", Severity: lint.SeverityError,
				Message: `Dropping non-empty schema "s" with 1 table`, Context: &lint.FindingContext{Subjects: []lint.Subject{schemaS, tableT}}},
		},
		{
			name:    "a schema holding two tables",
			finding: strictFinding("destructive/drop-object", schemaS, tableT, tableU),
			want: lint.Finding{Rule: "destructive/drop-object", Severity: lint.SeverityError,
				Message: `Dropping non-empty schema "s" with 2 tables`, Context: &lint.FindingContext{Subjects: []lint.Subject{schemaS, tableT, tableU}}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, kept := atlascodes.StrictFinding(test.finding, "postgres")

			c.Assert(kept, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestStrictFinding_LeftOut pins the findings the strict policy leaves out:
// the community binary prints nothing for a dropped check, primary key or
// unique constraint, and has no check for a dropped function.
func TestStrictFinding_LeftOut(t *testing.T) {
	tests := []struct {
		name    string
		finding lint.Finding
	}{
		{name: "a dropped check typed by the dev database", finding: strictFinding("integrity/drop-untyped-constraint", checkKey)},
		{name: "a dropped check typed by the statement", finding: strictFinding("integrity/drop-check")},
		{name: "a dropped primary key typed by the statement", finding: strictFinding("integrity/drop-primary-key")},
		{name: "a dropped function", finding: strictFinding("destructive/drop-object")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, kept := atlascodes.StrictFinding(test.finding, "postgres")

			c.Assert(kept, qt.IsFalse)
		})
	}
}
