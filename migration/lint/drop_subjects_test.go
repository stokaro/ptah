package lint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// analyzeDropSubjects lints version 2 of a two-version PostgreSQL directory
// against the starting state the row supplies and returns the findings of
// rule.
func analyzeDropSubjects(c *qt.C, rule, base, change string, baseline lint.Options) []lint.Finding {
	c.Helper()
	baseline.Dialect = "postgres"
	baseline.DirFormat = migrationfile.DirFormatAtlas
	baseline.Selection = lint.VersionSelection{Versions: []int64{2}, Restricted: true}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   base,
		"2_change.sql": change,
	}), baseline)
	c.Assert(err, qt.IsNil)
	var findings []lint.Finding
	for _, finding := range analysis.Findings() {
		if finding.Rule == rule {
			findings = append(findings, finding)
		}
	}
	return findings
}

// constraintState is a starting state of version 2 that holds the
// constraints of table c.
func constraintState(constraints ...lintext.BaselineConstraint) lint.Options {
	return lint.Options{
		BaselineConstraints: constraints,
		BaselineRead:        []lintext.BaselineRead{{Version: 2}},
	}
}

// TestDroppedConstraint_SubjectCarriesTheRecordedKind pins the kind the
// starting state gives a constraint the ANSI DROP CONSTRAINT names. The text
// names no kind, so without the state the kind stays empty, and the rule, its
// message and its severity stay the same whatever the kind.
func TestDroppedConstraint_SubjectCarriesTheRecordedKind(t *testing.T) {
	const base = "CREATE TABLE c (id int PRIMARY KEY, pid int);"
	tests := []struct {
		name   string
		change string
		state  lint.Options
		want   []lint.Subject
	}{
		{
			name:   "a foreign key",
			change: "ALTER TABLE c DROP CONSTRAINT c_fk;",
			state:  constraintState(lintext.BaselineConstraint{Version: 2, Table: "c", Name: "c_fk", Kind: lintext.BaselineForeignKey}),
			want:   []lint.Subject{{Kind: lint.SubjectConstraint, Name: "c_fk", Parent: "c", ConstraintType: lintext.BaselineForeignKey}},
		},
		{
			name:   "a check, under IF EXISTS and a quoted name",
			change: `ALTER TABLE c DROP CONSTRAINT IF EXISTS "C_ck";`,
			state:  constraintState(lintext.BaselineConstraint{Version: 2, Table: "c", Name: "C_ck", Kind: lintext.BaselineCheck}),
			want:   []lint.Subject{{Kind: lint.SubjectConstraint, Name: `"C_ck"`, Parent: "c", ConstraintType: lintext.BaselineCheck}},
		},
		{
			name:   "two constraints of one statement",
			change: "ALTER TABLE c DROP CONSTRAINT c_fk, DROP CONSTRAINT c_uq;",
			state: constraintState(
				lintext.BaselineConstraint{Version: 2, Table: "c", Name: "c_uq", Kind: lintext.BaselineUnique},
				lintext.BaselineConstraint{Version: 2, Table: "c", Name: "c_fk", Kind: lintext.BaselineForeignKey},
			),
			want: []lint.Subject{
				{Kind: lint.SubjectConstraint, Name: "c_fk", Parent: "c", ConstraintType: lintext.BaselineForeignKey},
				{Kind: lint.SubjectConstraint, Name: "c_uq", Parent: "c", ConstraintType: lintext.BaselineUnique},
			},
		},
		{
			name:   "a constraint of another table of the same name",
			change: "ALTER TABLE c DROP CONSTRAINT c_fk;",
			state:  constraintState(lintext.BaselineConstraint{Version: 2, Table: "other", Name: "c_fk", Kind: lintext.BaselineForeignKey}),
			want:   []lint.Subject{{Kind: lint.SubjectConstraint, Name: "c_fk", Parent: "c"}},
		},
		{
			name:   "a state nobody read",
			change: "ALTER TABLE c DROP CONSTRAINT c_fk;",
			want:   []lint.Subject{{Kind: lint.SubjectConstraint, Name: "c_fk", Parent: "c"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := analyzeDropSubjects(c, "integrity/drop-untyped-constraint", base, test.change, test.state)

			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Severity, qt.Equals, lint.SeverityError)
			c.Assert(findings[0].Context.Subjects, qt.DeepEquals, test.want)
		})
	}
}

// schemaState is a starting state of version 2 that names the schemas its
// tables belong to, as a dev database read across schemas does.
func schemaState(columns ...lintext.BaselineColumn) lint.Options {
	return lint.Options{Baseline: columns, BaselineRead: []lintext.BaselineRead{{Version: 2}}}
}

// TestDroppedSchema_SubjectsListItsTables pins the subjects of a DROP SCHEMA
// finding: the schema, then each table the starting state shows it holding,
// less a table an earlier statement of the file drops.
func TestDroppedSchema_SubjectsListItsTables(t *testing.T) {
	const base = "CREATE SCHEMA s; CREATE TABLE s.t (id int); CREATE TABLE s.u (id int); CREATE TABLE public.k (id int);"
	held := []lintext.BaselineColumn{
		{Version: 2, Schema: "s", Table: "t", Name: "id"},
		{Version: 2, Schema: "s", Table: "u", Name: "id"},
		{Version: 2, Schema: "public", Table: "k", Name: "id"},
	}
	tests := []struct {
		name   string
		change string
		state  lint.Options
		want   []lint.Subject
	}{
		{
			name:   "a schema holding two tables",
			change: "DROP SCHEMA s CASCADE;",
			state:  schemaState(held...),
			want: []lint.Subject{
				{Kind: lint.SubjectSchema, Name: "s"},
				{Kind: lint.SubjectTable, Name: "t", Parent: "s"},
				{Kind: lint.SubjectTable, Name: "u", Parent: "s"},
			},
		},
		{
			name:   "a table the file drops first",
			change: "DROP TABLE s.t; DROP SCHEMA IF EXISTS s CASCADE;",
			state:  schemaState(held...),
			want: []lint.Subject{
				{Kind: lint.SubjectSchema, Name: "s"},
				{Kind: lint.SubjectTable, Name: "u", Parent: "s"},
			},
		},
		{
			name:   "two schemas of one statement",
			change: "DROP SCHEMA s, public CASCADE;",
			state:  schemaState(held...),
			want: []lint.Subject{
				{Kind: lint.SubjectSchema, Name: "s"},
				{Kind: lint.SubjectTable, Name: "t", Parent: "s"},
				{Kind: lint.SubjectTable, Name: "u", Parent: "s"},
				{Kind: lint.SubjectSchema, Name: "public"},
				{Kind: lint.SubjectTable, Name: "k", Parent: "public"},
			},
		},
		{
			name:   "a state nobody read",
			change: "DROP SCHEMA s CASCADE;",
			want:   []lint.Subject{{Kind: lint.SubjectSchema, Name: "s"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := analyzeDropSubjects(c, "destructive/drop-object", base, test.change, test.state)

			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Context.Subjects, qt.DeepEquals, test.want)
		})
	}
}

// TestDroppedObject_OtherDropsCarryNoSubject is the control for the schema
// subjects: a drop of another object kind reports under the same rule with no
// subject, so no reader can take it for a dropped schema.
func TestDroppedObject_OtherDropsCarryNoSubject(t *testing.T) {
	c := qt.New(t)

	findings := analyzeDropSubjects(c, "destructive/drop-object",
		"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'select 1';", "DROP FUNCTION f();", lint.Options{})

	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Context.Subjects, qt.HasLen, 0)
}

// TestFindingPolicy_ConfiguredSeverityStays pins the order of the two
// severity sources: the policy rewrites a finding, and a severity the run's
// configuration sets for the rule stays over the policy's. A rule left
// unconfigured takes the policy's severity, and a finding the policy refuses
// is gone.
func TestFindingPolicy_ConfiguredSeverityStays(t *testing.T) {
	policy := func(finding lint.Finding, _ string) []lint.Finding {
		finding.Severity = lint.SeverityInfo
		finding.Message = "rewritten"
		return map[bool][]lint.Finding{true: {finding}}[finding.Rule != "destructive/drop-column"]
	}
	tests := []struct {
		name    string
		configs map[string]lint.RuleConfig
		want    []string
	}{
		{
			name: "unconfigured",
			want: []string{"destructive/drop-table:info:rewritten"},
		},
		{
			name:    "configured",
			configs: map[string]lint.RuleConfig{"destructive/drop-table": {Severity: lint.SeverityWarning}},
			want:    []string{"destructive/drop-table:warning:rewritten"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"1_base.sql":   "CREATE TABLE a (id int, x int); CREATE TABLE b (id int);",
				"2_change.sql": "ALTER TABLE a DROP COLUMN x;\nDROP TABLE b;",
			}), lint.Options{
				Dialect:       "postgres",
				DirFormat:     migrationfile.DirFormatAtlas,
				Selection:     lint.VersionSelection{Versions: []int64{2}, Restricted: true},
				RuleConfigs:   test.configs,
				FindingPolicy: policy,
			})
			c.Assert(err, qt.IsNil)

			// The other rules of the two statements are rewritten the same
			// way; the drops are what the configuration names.
			got := findingLines(analysis.Findings(), "destructive/drop-table", "destructive/drop-column")
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestFindingPolicy_ReportsOneFindingAsSeveral pins a policy that reports one
// finding as two: both are reported in its place, in the order the policy
// returns them, and a severity the configuration sets for the rule stays on
// each.
func TestFindingPolicy_ReportsOneFindingAsSeveral(t *testing.T) {
	policy := func(finding lint.Finding, _ string) []lint.Finding {
		first, second := finding, finding
		first.Severity, first.Message = lint.SeverityInfo, "first"
		second.Severity, second.Message = lint.SeverityInfo, "second"
		return []lint.Finding{first, second}
	}
	tests := []struct {
		name    string
		configs map[string]lint.RuleConfig
		want    []string
	}{
		{
			name: "unconfigured",
			want: []string{"destructive/drop-table:info:first", "destructive/drop-table:info:second"},
		},
		{
			name:    "configured",
			configs: map[string]lint.RuleConfig{"destructive/drop-table": {Severity: lint.SeverityWarning}},
			want:    []string{"destructive/drop-table:warning:first", "destructive/drop-table:warning:second"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"1_base.sql":   "CREATE TABLE b (id int);",
				"2_change.sql": "DROP TABLE b;",
			}), lint.Options{
				Dialect:       "postgres",
				DirFormat:     migrationfile.DirFormatAtlas,
				Selection:     lint.VersionSelection{Versions: []int64{2}, Restricted: true},
				RuleConfigs:   test.configs,
				FindingPolicy: policy,
			})
			c.Assert(err, qt.IsNil)

			c.Assert(findingLines(analysis.Findings(), "destructive/drop-table"), qt.DeepEquals, test.want)
		})
	}
}

// findingLines renders each finding of the named rules as rule:severity:message.
func findingLines(findings []lint.Finding, rules ...string) []string {
	var lines []string
	for _, finding := range findings {
		if slices.Contains(rules, finding.Rule) {
			lines = append(lines, finding.Rule+":"+string(finding.Severity)+":"+finding.Message)
		}
	}
	return lines
}
