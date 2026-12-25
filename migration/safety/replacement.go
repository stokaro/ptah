package safety

import (
	"strings"

	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// replaceableKinds are the objects a plan may drop and create again to change
// them ([lintkit.DefinedKinds]), each with the drift category its change is
// counted under. On PostgreSQL a view's grants go with the drop, which narrows
// access, a warning as well.
var replaceableKinds = map[string]string{
	"VIEW":    "views_modified",
	"TRIGGER": "triggers_modified",
}

// definedObject reads the view or the trigger a statement drops or creates
// ([lintkit.DefinedObjectOf]). Any other statement, and text that holds several,
// is judged by its words alone.
func definedObject(statement, target string) (lintkit.DefinedObject, bool) {
	split := lintscan.Split(statement, lintscan.ForDialect(target))
	if len(split) != 1 {
		return lintkit.DefinedObject{}, false
	}
	return lintkit.DefinedObjectOf(split[0].Words)
}

// replacement is the verdict on a statement that drops an object the same
// plan creates again.
type replacement struct {
	severity Severity
	reason   string
}

// replacements returns, for each statement, the verdict on a drop of an object
// a later statement of the same plan creates again with the same kind and
// name, on the same table for a trigger whose drop names one, and nil for
// every other statement.
//
// Without CASCADE the drop is half of a replacement: the plan changes the
// object, and the drop is rated as the drift report rates the change, under
// the kind's modified category. With CASCADE it stays destructive: it also
// drops every object that depends on the dropped one, and creating that one
// again brings none of them back.
func replacements(statements []string, target string) []*replacement {
	objects := make([]lintkit.DefinedObject, len(statements))
	read := make([]bool, len(statements))
	for i, statement := range statements {
		objects[i], read[i] = definedObject(statement, target)
	}
	verdicts := make([]*replacement, len(statements))
	for i := range statements {
		if !read[i] || !objects[i].Drop {
			continue
		}
		for j := i + 1; j < len(statements); j++ {
			if read[j] && objects[i].CreatedAgainBy(objects[j]) {
				verdicts[i] = replacementVerdict(objects[i])
				break
			}
		}
	}
	return verdicts
}

// replacementVerdict is the verdict on a drop the plan follows with a create
// of the same object.
func replacementVerdict(dropped lintkit.DefinedObject) *replacement {
	kind := dropped.Kind
	noun := strings.ToLower(kind)
	if dropped.Cascade {
		return &replacement{
			severity: Destructive,
			reason: "DROP " + kind + " with CASCADE also drops every object that depends on the " + noun +
				", and creating the " + noun + " again does not bring them back",
		}
	}
	return &replacement{
		severity: modifiedSeverity(replaceableKinds[kind]),
		reason:   "DROP " + kind + " is followed by CREATE " + kind + " of the same " + noun + ": the plan replaces the " + noun + " rather than removing it",
	}
}

// modifiedSeverity is the severity the drift report counts category at, read
// from the declaration it counts from.
func modifiedSeverity(category string) Severity {
	for _, counted := range countedCategories {
		if counted.name == category {
			return counted.severity
		}
	}
	return Destructive
}

// applyReplacements gives each statement the plan drops and creates again the
// verdict [replacements] reaches, where the statement's words decided its
// verdict: a statement an owner judged keeps the owner's verdict.
func applyReplacements(assessments []StatementAssessment, statements []string, target string, ownWords []bool) {
	for i, verdict := range replacements(statements, target) {
		if verdict == nil || !ownWords[i] {
			continue
		}
		assessments[i].Severity, assessments[i].Reason = verdict.severity, verdict.reason
	}
}

// replacesInPlace returns the kind a CREATE OR REPLACE or CREATE OR ALTER of a
// replaceable kind names, and "" for every other statement. Such a statement
// changes the object where it exists, and is rated as the drift report rates
// the change.
func replacesInPlace(words []string) string {
	if !lintkit.HasWordPrefix(words, "CREATE", "OR", "REPLACE") && !lintkit.HasWordPrefix(words, "CREATE", "OR", "ALTER") {
		return ""
	}
	if len(words) < 4 {
		return ""
	}
	if _, replaceable := replaceableKinds[words[3]]; !replaceable {
		return ""
	}
	return words[3]
}

// inPlaceReplacementReason is why a CREATE OR REPLACE of kind is a change.
func inPlaceReplacementReason(kind string) string {
	return inPlaceReplacementReasons[kind]
}

// inPlaceReplacementReasons say what a replacement in place changes, per kind.
var inPlaceReplacementReasons = map[string]string{
	"VIEW":    "CREATE OR REPLACE VIEW changes the view in place, and what every query that reads it gets",
	"TRIGGER": "CREATE OR REPLACE TRIGGER changes the trigger in place, and what every write to its table does",
}
