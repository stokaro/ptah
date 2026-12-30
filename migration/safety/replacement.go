package safety

import (
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// replaceableKinds are the objects a CREATE OR REPLACE changes in place, each
// with the drift category the change is counted under. On PostgreSQL a view's
// grants go with the drop, which narrows access, a warning as well.
var replaceableKinds = map[string]string{
	"VIEW":       "views_modified",
	"DICTIONARY": "dictionaries_modified",
	"FUNCTION":   "functions_modified",
	"PROCEDURE":  "functions_modified",
	"TRIGGER":    "triggers_modified",
}

// planDrops are the verdicts on the drops of one statement of a plan that the
// other statements of the plan decide ([lintkit.Objects]), by the display form
// of the drop.
type planDrops map[string]StatementAssessment

// planStatement is one statement the server runs from the statement of the plan
// at index.
type planStatement struct {
	index     int
	statement lintext.Statement
	partial   bool
}

// planStatements are the statements the server runs from statements, in order,
// those a DO block or another carrier runs behind it.
func planStatements(statements []string, target string) []planStatement {
	mode := lintscan.ForDialect(target)
	var plan []planStatement
	branches, texts := 0, 0
	number := func(host []lintext.Branch) []lintext.Branch {
		numbered := slices.Clone(host)
		for i := range numbered {
			numbered[i].ID += branches
		}
		return numbered
	}
	for index, text := range statements {
		split := lintscan.Split(text, mode)
		highest, before := branches, texts
		for i := range split {
			if split[i].Text != 0 {
				split[i].Text += before
				texts = max(texts, split[i].Text)
			}
			split[i].Branches = number(split[i].Branches)
			for _, branch := range split[i].Branches {
				highest = max(highest, branch.ID)
			}
		}
		for _, statement := range split {
			plan = append(plan, planStatement{index: index, statement: statement})
			carried, ok := mode.Carries(statement)
			if !ok {
				continue
			}
			var placed []lintscan.CarriedStatement
			placed, highest = carried.Within(statement.Branches, highest)
			for _, inner := range placed {
				plan = append(plan, planStatement{index: index, statement: inner.Statement, partial: inner.Partial})
			}
		}
		branches = highest
	}
	return plan
}

// dropsInPlan returns, for each statement, the drops the plan decides: those of
// an object a later statement creates again, or an earlier one created, as
// migration lint and the apply gate read them ([lintkit.ObjectsOf]).
//
// Without CASCADE the drop is half of a replacement: the plan changes the
// object, and the drop is a warning, as the drift report counts the change.
// With CASCADE, or with FORCE on Oracle, it stays destructive: it also drops
// every object that depends on the dropped one, and creating that one again
// brings none of them back.
func dropsInPlan(statements []string, target string) []planDrops {
	plan := planStatements(statements, target)
	read := make([]lintkit.ObjectStatement, 0, len(plan))
	for i := range plan {
		read = append(read, lintkit.ObjectStatement{Statement: &plan[i].statement, Partial: plan[i].partial})
	}
	objects := lintkit.ObjectsOf(target, lintkit.UnknownSession(), read)
	decided := make([]planDrops, len(statements))
	for i := range plan {
		verdict, ok := dropVerdict(objects, i)
		if !ok {
			continue
		}
		at, drop := plan[i].index, plan[i].statement.Canonical
		if decided[at] == nil {
			decided[at] = make(planDrops)
		}
		// Two drops written alike in one statement are rated by the worse.
		if other, twice := decided[at][drop]; twice && severityOutranks(other.Severity, verdict.Severity) {
			continue
		}
		decided[at][drop] = verdict
	}
	// So the plan decides neither where it leaves one of them undecided: in
	// `DROP VIEW v; CREATE VIEW v ...; DROP VIEW v` the last one loses the view.
	for i := range plan {
		if _, ok := dropVerdict(objects, i); !ok {
			delete(decided[plan[i].index], plan[i].statement.Canonical)
		}
	}
	return decided
}

// dropVerdict is the verdict on the statement at index of the plan objects
// reads, and false where the plan does not decide it.
func dropVerdict(objects lintkit.Objects, index int) (StatementAssessment, bool) {
	kind := objects.Kind(index)
	noun := strings.ToLower(kind)
	switch {
	case objects.Reach(index) != "":
		return StatementAssessment{
			Severity: Destructive,
			Reason: "DROP " + kind + " with " + objects.Reach(index) + " also drops every object that depends on the " + noun +
				", and nothing in the plan brings them back",
		}, true
	case objects.Kept(index) == lintkit.CreatedAgain:
		return StatementAssessment{
			Severity: Warning,
			Reason:   "DROP " + kind + " is followed by CREATE " + kind + " of the same " + noun + ": the plan replaces the " + noun + " rather than removing it",
		}, true
	case objects.Kept(index) == lintkit.CreatedBefore:
		return StatementAssessment{Severity: Safe, Reason: safeReason}, true
	default:
		return StatementAssessment{}, false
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

// replacesInPlace returns the kind a CREATE OR REPLACE or CREATE OR ALTER of a
// replaceable kind names, and "" for every other statement. Such a statement
// changes the object where it exists, and is rated as the drift report rates
// the change.
func replacesInPlace(words []string) string {
	if !lintkit.HasWordPrefix(words, "CREATE", "OR", "REPLACE") && !lintkit.HasWordPrefix(words, "CREATE", "OR", "ALTER") {
		return ""
	}
	_, kind := lintkit.CreatedObjectKind(words)
	if _, replaceable := replaceableKinds[kind]; !replaceable {
		return ""
	}
	return kind
}

// inPlaceReplacementReason is why a CREATE OR REPLACE of kind is a change.
func inPlaceReplacementReason(kind string) string {
	return inPlaceReplacementReasons[kind]
}

// inPlaceReplacementReasons say what a replacement in place changes, per kind.
var inPlaceReplacementReasons = map[string]string{
	"DICTIONARY": "replacing a dictionary changes what its readers look up",
	"FUNCTION":   "replacing a function changes what its callers execute",
	"PROCEDURE":  "replacing a procedure changes what its callers execute",
	"VIEW":       "CREATE OR REPLACE VIEW changes the view in place, and what every query that reads it gets",
	"TRIGGER":    "CREATE OR REPLACE TRIGGER changes the trigger in place, and what every write to its table does",
}
