package atlascodes

import (
	"fmt"
	"slices"

	"ptah.run/internal/tableref"
	"ptah.run/migration/lint"
)

// StrictFinding is the strict policy's decision on one finding of a run on
// dialect, the [lint.Options.FindingPolicy] the strict compatibility surface
// sets.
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
// and the community wording where [communityWordings] has it.
func StrictFinding(finding lint.Finding, dialect string) (lint.Finding, bool) {
	if untypedConstraintDrop(finding) {
		return finding, true
	}
	rule := FindingRule(finding, dialect)
	if !rule.Check {
		return finding, false
	}
	check, _ := checkFor(rule.Code)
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
	// that holds no table.
	one string
	// counted is DS101's sentence for a schema that holds tables, which takes
	// the schema and the table count, and countedOne its form for one table.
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
	default:
		return "", false
	}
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
