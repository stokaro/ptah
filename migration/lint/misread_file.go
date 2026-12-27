package lint

import (
	"errors"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// ruleSyntaxError reports a migration file `migrations up` refuses to run
// because its text does not read as its author wrote it: a comment holds
// statements the server reads as comment text, or a SQL Server routine leaves
// untold where its body ends. The SQL linter reports the same hazards under
// the same name.
const ruleSyntaxError = "correctness/syntax-error"

// misreadFileRules is [ruleSyntaxError] for a file a run refuses.
func misreadFileRules() []Rule {
	return []Rule{{
		Name:     ruleSyntaxError,
		Title:    "SQL parse error",
		Severity: SeverityError,
		Dialects: misreadDialects(),
		// The finding is about the file, not a statement: the statements in
		// the comment are comment text, so the split shows none of them, and
		// it shows the ones a routine takes in as part of the routine.
		CheckFile: checkMisreadFile,
		wholeFile: true,
	}}
}

// misreadDialects lists the analyzed dialects. An unclosed block comment can
// swallow statements on each of them.
func misreadDialects() []string {
	var names []string
	for _, described := range platform.Dialects().Dialects() {
		if described.Lint.Analyzed {
			names = append(names, described.Name)
		}
	}
	return names
}

// checkMisreadFile reports a file that ends inside a block comment, holds a
// line comment with a carriage return no line feed follows, or leaves untold
// where a SQL Server routine's body ends, at the line and column `migrations
// up` names when it refuses the file before its first statement
// ([sqlutil.VerifyCommentsEnd], [sqlutil.VerifyRoutineBodiesEnd]). An unclosed
// comment hides the statements after it from both the server and the splitter.
// ptah-compat does not report it:
// the community binary has no such check, and its lint output keeps the
// community shape.
func checkMisreadFile(file *File) []Finding {
	if file.compatibility == CompatibilityProfileAtlas {
		return nil
	}
	position, ok := errors.AsType[*sqlutil.PositionError](errors.Join(
		sqlutil.VerifyCommentsEnd(file.SQL, file.dialect),
		sqlutil.VerifyRoutineBodiesEnd(file.SQL, file.dialect),
	))
	if !ok {
		return nil
	}
	// The half of a file that holds both starts lineOffset lines into it, and
	// the message names the line the finding does.
	position.Line += file.lineOffset
	return []Finding{{
		Rule: ruleSyntaxError, Title: "SQL parse error", Severity: SeverityError,
		File: file.Path, Line: position.Line, Message: position.Error(),
	}}
}
