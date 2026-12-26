package lint

import (
	"errors"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// ruleSyntaxError reports a migration file whose comment holds statements the
// server reads as comment text. The SQL linter reports the same hazard under
// the same name.
const ruleSyntaxError = "correctness/syntax-error"

// openCommentRules is [ruleSyntaxError] for a file whose comment holds
// statements.
func openCommentRules() []Rule {
	return []Rule{{
		Name:      ruleSyntaxError,
		wholeFile: true,
		Title:     "SQL parse error",
		Severity:  SeverityError,
		Dialects:  commentRunDialects(),
		// The finding is about the file, not a statement: the statements in
		// the comment are comment text, so the split shows none of them.
		CheckFile: checkOpenComment,
	}}
}

// commentRunDialects are the analyzed dialects where a comment can run past
// the place a reader expects it to end: block comments nest, so a /* inside
// one needs a */ of its own, or a line comment ends at a line feed alone, so
// a carriage return does not end it.
func commentRunDialects() []string {
	var names []string
	for _, described := range platform.Dialects().Dialects() {
		lexical := described.Lexical
		if described.Lint.Analyzed && (lexical.NestedComments || lexical.LineCommentsEndAtLineFeed) {
			names = append(names, described.Name)
		}
	}
	return names
}

// checkOpenComment reports a file that ends inside a block comment, or holds
// a line comment with a carriage return no line feed follows, at the line and
// column `migrations up` names when it refuses the file before its first
// statement ([sqlutil.VerifyCommentsEnd]). A /* inside a comment, such as the
// glob in `/* load files logs/*.csv */`, opens a comment of its own, so every
// statement after it is comment text the server never runs, and the split
// shows lint none of them. ptah-compat does not report it: the community
// binary has no such check, and its lint output keeps the community shape.
func checkOpenComment(file *File) []Finding {
	if file.compatibility == CompatibilityProfileAtlas {
		return nil
	}
	position, ok := errors.AsType[*sqlutil.PositionError](sqlutil.VerifyCommentsEnd(file.SQL, file.dialect))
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
