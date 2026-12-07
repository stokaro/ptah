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
	columnC    = lint.Subject{Kind: lint.SubjectColumn, Name: `"c"`, Parent: "t"}
	columnD    = lint.Subject{Kind: lint.SubjectColumn, Name: "d", Parent: "t"}
	indexTC    = lint.Subject{Kind: lint.SubjectIndex, Name: "public.t_c", Parent: "public.t"}
)

// TestStrictFindings_Kept pins the findings the strict policy reports and how
// it reports them, each measured against the community binary v1.3.0 on
// PostgreSQL 17: a dropped foreign key is a CD101 warning, a dropped schema a
// DS101 error, both in the community wording. A dropped constraint the dev database could not type keeps Ptah's rule and
// its error, so the run fails rather than passing in silence.
func TestStrictFindings_Kept(t *testing.T) {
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
		{
			// Measured on v1.4.0: the community binary has no PG303 and
			// reports the statement as an MF104 warning.
			name:    "a column SET NOT NULL",
			finding: strictFinding("locking/set-not-null", columnC),
			want: lint.Finding{Rule: "data-dependent/set-not-null", Severity: lint.SeverityWarning,
				Message: `Modifying nullable column "c" to non-nullable might fail in case it contains NULL values`,
				Context: &lint.FindingContext{Subjects: []lint.Subject{columnC}}},
		},
		{
			name:    "a unique index of one column",
			finding: strictFinding("data-dependent/add-unique-index", indexTC, columnC),
			want: lint.Finding{Rule: "data-dependent/add-unique-index", Severity: lint.SeverityWarning,
				Message: `Adding a unique index "t_c" on table "t" might fail in case column "c" contains duplicate entries`,
				Context: &lint.FindingContext{Subjects: []lint.Subject{indexTC, columnC}}},
		},
		{
			name:    "a unique index of two columns",
			finding: strictFinding("data-dependent/add-unique-index", indexTC, columnC, columnD),
			want: lint.Finding{Rule: "data-dependent/add-unique-index", Severity: lint.SeverityWarning,
				Message: `Adding a unique index "t_c" on table "t" might fail in case columns "c", "d" contain duplicate entries`,
				Context: &lint.FindingContext{Subjects: []lint.Subject{indexTC, columnC, columnD}}},
		},
		{
			name:    "a unique index the server names",
			finding: strictFinding("data-dependent/add-unique-index", columnC),
			want: lint.Finding{Rule: "data-dependent/add-unique-index", Severity: lint.SeverityWarning,
				Message: "ptah message", Context: &lint.FindingContext{Subjects: []lint.Subject{columnC}}},
		},
		{
			// The key reader names no column for a key that is an expression.
			name:    "a unique index over an expression",
			finding: strictFinding("data-dependent/add-unique-index", indexTC),
			want: lint.Finding{Rule: "data-dependent/add-unique-index", Severity: lint.SeverityWarning,
				Message: "ptah message", Context: &lint.FindingContext{Subjects: []lint.Subject{indexTC}}},
		},
		{
			name:    "a NOT NULL constraint added, which names no column",
			finding: strictFinding("locking/set-not-null"),
			want: lint.Finding{Rule: "data-dependent/set-not-null", Severity: lint.SeverityWarning,
				Message: "ptah message", Context: &lint.FindingContext{}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := atlascodes.StrictFindings(test.finding, "postgres")

			c.Assert(got, qt.DeepEquals, []lint.Finding{test.want})
		})
	}
}

// TestStrictFindings_LeftOut pins the findings the strict policy leaves out:
// the community binary prints nothing for a dropped check, primary key or
// unique constraint, for an index built without CONCURRENTLY, or for the lock
// a unique constraint takes, and has no check for a dropped function.
func TestStrictFindings_LeftOut(t *testing.T) {
	tests := []struct {
		name    string
		finding lint.Finding
	}{
		{name: "a dropped check typed by the dev database", finding: strictFinding("integrity/drop-untyped-constraint", checkKey)},
		{name: "a dropped check typed by the statement", finding: strictFinding("integrity/drop-check")},
		{name: "a dropped primary key typed by the statement", finding: strictFinding("integrity/drop-primary-key")},
		{name: "a dropped function", finding: strictFinding("destructive/drop-object")},
		{name: "an index built without CONCURRENTLY", finding: strictFinding("locking/create-index")},
		{name: "a unique constraint added", finding: strictFinding("locking/add-unique-constraint")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := atlascodes.StrictFindings(test.finding, "postgres")

			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// TestStrictFindings_OnePerColumn pins the MF104 finding of a statement that
// sets several columns NOT NULL, which the community binary reports once per
// column. Measured on v1.4.1 against PostgreSQL 17: `ALTER TABLE t ALTER
// COLUMN c SET NOT NULL, ALTER id SET NOT NULL` prints one warning for "id"
// and one for "c", each for the same line; the rule names the columns in the
// order the warnings follow.
func TestStrictFindings_OnePerColumn(t *testing.T) {
	c := qt.New(t)
	finding := strictFinding("locking/set-not-null", columnD, columnC)
	finding.Line, finding.Context.StatementIndex = 3, 2

	got := atlascodes.StrictFindings(finding, "postgres")

	c.Assert(got, qt.DeepEquals, []lint.Finding{
		{Rule: "data-dependent/set-not-null", Severity: lint.SeverityWarning, Line: 3,
			Message: `Modifying nullable column "d" to non-nullable might fail in case it contains NULL values`,
			Context: &lint.FindingContext{StatementIndex: 2, Subjects: []lint.Subject{columnD}}},
		{Rule: "data-dependent/set-not-null", Severity: lint.SeverityWarning, Line: 3,
			Message: `Modifying nullable column "c" to non-nullable might fail in case it contains NULL values`,
			Context: &lint.FindingContext{StatementIndex: 2, Subjects: []lint.Subject{columnC}}},
	})
}
