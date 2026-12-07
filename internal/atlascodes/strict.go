package atlascodes

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/tableref"
	"ptah.run/migration/lint"
)

// StrictFindings is the strict policy's decision on one finding of a run on
// dialect, the [lint.Options.FindingPolicy] the strict compatibility surface
// sets: the findings the run reports in its place, none to leave it out.
//
// A finding no Atlas check reports is left out, as the strict policy leaves
// out every rule the table does not map. The exception is a dropped
// constraint the dev database could not type: the community binary types
// every dropped constraint from the schema it replays, so a foreign key it
// would report could hide behind that finding, and leaving it out would be
// looser than the binary. It is kept, under the Ptah rule's name and at its
// error severity, so the run fails rather than passing in silence.
//
// A finding under a check the community binary was measured to stay silent
// on is left out. One it was measured to report takes the measured severity,
// which a severity the run's configuration sets overrides in the lint core,
// and the community wording where [communityWordings] has it. A finding under
// a check the binary has no code for, and reports under another check
// ([Check.CommunityCode]), takes that check's first rule, so it prints under
// that check and is decided as one of its findings.
//
// An MF104 finding that names several columns is reported once per column,
// in the order the finding names them, as the community binary reports one
// statement that sets several columns NOT NULL. Measured on v1.4.1 against
// PostgreSQL 17: `ALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER id SET NOT
// NULL` on `t (id, c, d)` prints the warning for "id", then for "c", in the
// order of the table's columns; the rule that reports the statement names the
// columns in that order where the dev database read the table.
func StrictFindings(finding lint.Finding, dialect string) []lint.Finding {
	decided, keep := strictFinding(finding, dialect)
	if !keep {
		return nil
	}
	if rule := FindingRule(decided, dialect); rule.Code != "MF104" || decided.Context == nil {
		return []lint.Finding{decided}
	}
	columns := subjectsOf(decided, func(subject lint.Subject) bool { return subject.Kind == lint.SubjectColumn })
	if len(columns) < 2 {
		return []lint.Finding{decided}
	}
	split := make([]lint.Finding, 0, len(columns))
	for _, column := range columns {
		one := decided
		one.Context = &lint.FindingContext{StatementIndex: decided.Context.StatementIndex, Subjects: []lint.Subject{column}}
		message, ok := communityMessage("MF104", one)
		if !ok {
			return []lint.Finding{decided}
		}
		one.Message = message
		split = append(split, one)
	}
	return split
}

// strictFinding is [StrictFindings] for one finding reported as one.
func strictFinding(finding lint.Finding, dialect string) (lint.Finding, bool) {
	if untypedConstraintDrop(finding) {
		return finding, true
	}
	rule := FindingRule(finding, dialect)
	if !rule.Check {
		return finding, false
	}
	check, _ := checkFor(rule.Code)
	if community, ok := checkFor(check.CommunityCode); ok && len(community.PtahRules) > 0 {
		// The finding takes the rule the community check names first, so
		// the report prints it under that check, in that check's analyzer.
		finding.Rule = community.PtahRules[0]
		rule, check = FindingRule(finding, dialect), community
	}
	switch check.Community {
	case CommunitySilent:
		return finding, false
	case CommunityWarning:
		finding.Severity = lint.SeverityWarning
	case CommunityError:
		finding.Severity = lint.SeverityError
	case CommunityUnmeasured:
	}
	if message, ok := communityMessage(rule.Code, finding); ok {
		finding.Message = message
	}
	return finding, true
}

// untypedConstraintDrop reports a finding on a DROP CONSTRAINT that names at
// least one constraint the dev database did not type.
func untypedConstraintDrop(finding lint.Finding) bool {
	if finding.Rule != "integrity/drop-untyped-constraint" || finding.Context == nil {
		return false
	}
	return slices.ContainsFunc(finding.Context.Subjects, func(subject lint.Subject) bool {
		return subject.Kind == lint.SubjectConstraint && subject.ConstraintType == ""
	})
}

// communityWording is the sentence the community binary prints for one
// check, measured with migrate lint on v1.3.0 on PostgreSQL 17. Each format
// takes the object names unquoted and unqualified, as the binary prints them.
type communityWording struct {
	// one is the sentence for the finding's object; for DS101 the schema
	// that holds no table, for MF101 an index of one column.
	one string
	// counted is DS101's sentence for a schema that holds tables, which takes
	// the schema and the table count, and countedOne its form for one table.
	// For MF101 counted is the sentence for an index of several columns,
	// which takes the index, its table and the quoted column list.
	counted, countedOne string
}

// communityWordings holds the measured sentences per check code. A code with
// no entry keeps Ptah's message.
var communityWordings = map[string]communityWording{
	"DS101": {
		one:        `Dropping schema %q`,
		countedOne: `Dropping non-empty schema %q with %d table`,
		counted:    `Dropping non-empty schema %q with %d tables`,
	},
	"CD101": {one: `Dropping foreign-key constraint %q`},
	// Measured on v1.4.0 against PostgreSQL 17.
	"MF104": {one: `Modifying nullable column %q to non-nullable might fail in case it contains NULL values`},
	// Measured on v1.4.0 against PostgreSQL 17 and SQLite: the index, its
	// table, and its key columns, listed with a comma and no "and".
	"MF101": {
		one:     `Adding a unique index %q on table %q might fail in case column %q contains duplicate entries`,
		counted: `Adding a unique index %q on table %q might fail in case columns %s contain duplicate entries`,
	},
}

// communityMessage renders the community sentence for a finding under code,
// and false where the code has none or the finding lacks the subjects the
// sentence names: one schema for DS101, one foreign key for CD101.
func communityMessage(code string, finding lint.Finding) (string, bool) {
	wording, ok := communityWordings[code]
	if !ok || finding.Context == nil {
		return "", false
	}
	switch code {
	case "DS101":
		schemas := subjectsOf(finding, func(subject lint.Subject) bool { return subject.Kind == lint.SubjectSchema })
		if len(schemas) != 1 {
			return "", false
		}
		name, ok := logicalName(schemas[0].Name)
		if !ok {
			return "", false
		}
		tables := len(subjectsOf(finding, func(subject lint.Subject) bool {
			return subject.Kind == lint.SubjectTable && subject.Parent == schemas[0].Name
		}))
		switch tables {
		case 0:
			return fmt.Sprintf(wording.one, name), true
		case 1:
			return fmt.Sprintf(wording.countedOne, name, tables), true
		default:
			return fmt.Sprintf(wording.counted, name, tables), true
		}
	case "CD101":
		keys := subjectsOf(finding, func(subject lint.Subject) bool {
			return subject.Kind == lint.SubjectConstraint && subject.ConstraintType == "foreign_key"
		})
		if len(keys) != 1 {
			return "", false
		}
		name, ok := logicalName(keys[0].Name)
		if !ok {
			return "", false
		}
		return fmt.Sprintf(wording.one, name), true
	case "MF101":
		return uniqueIndexMessage(wording, finding)
	case "MF104":
		columns := subjectsOf(finding, func(subject lint.Subject) bool { return subject.Kind == lint.SubjectColumn })
		if len(columns) != 1 {
			return "", false
		}
		name, ok := logicalName(columns[0].Name)
		if !ok {
			return "", false
		}
		return fmt.Sprintf(wording.one, name), true
	default:
		return "", false
	}
}

// uniqueIndexMessage renders MF101's sentence: one named index, the table it
// is on, and its key columns. An index the server names, or a key that is an
// expression rather than a column, has no sentence here.
func uniqueIndexMessage(wording communityWording, finding lint.Finding) (string, bool) {
	indexes := subjectsOf(finding, func(subject lint.Subject) bool { return subject.Kind == lint.SubjectIndex })
	columns := subjectsOf(finding, func(subject lint.Subject) bool { return subject.Kind == lint.SubjectColumn })
	if len(indexes) != 1 || len(columns) == 0 {
		return "", false
	}
	index, ok := logicalName(indexes[0].Name)
	if !ok {
		return "", false
	}
	table, ok := logicalName(indexes[0].Parent)
	if !ok {
		return "", false
	}
	names := make([]string, 0, len(columns))
	for _, column := range columns {
		name, ok := logicalName(column.Name)
		if !ok {
			return "", false
		}
		names = append(names, name)
	}
	if len(names) == 1 {
		return fmt.Sprintf(wording.one, index, table, names[0]), true
	}
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, strconv.Quote(name))
	}
	return fmt.Sprintf(wording.counted, index, table, strings.Join(quoted, ", ")), true
}

// subjectsOf returns the finding's subjects keep selects, in order.
func subjectsOf(finding lint.Finding, keep func(lint.Subject) bool) []lint.Subject {
	var kept []lint.Subject
	for _, subject := range finding.Context.Subjects {
		if keep(subject) {
			kept = append(kept, subject)
		}
	}
	return kept
}

// logicalName is the object name the community binary prints for a name as
// the migration spells it: delimiters and qualification are syntax.
func logicalName(spelled string) (string, bool) {
	ref, ok := tableref.Parse(spelled)
	if !ok {
		return "", false
	}
	return ref.Name, true
}
