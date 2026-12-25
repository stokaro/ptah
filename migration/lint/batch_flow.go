package lint

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/batchflow"
)

// ruleBatchControlFlow reports a T-SQL RETURN or GOTO whose effect changes
// because the migrator sends its batch as pieces; see [batchflow.Find].
const ruleBatchControlFlow = "side-effect/batch-control-flow"

// batchControlFlowTitle is the title of [ruleBatchControlFlow], which the SQL
// linter reports under the same name.
const batchControlFlowTitle = "RETURN or GOTO acts on one statement of the batch"

// batchFlowRules is [ruleBatchControlFlow].
func batchFlowRules() []Rule {
	return []Rule{{
		Name:      ruleBatchControlFlow,
		wholeFile: true,
		Title:     batchControlFlowTitle,
		Severity:  SeverityWarning,
		Dialects:  transactSQLDialects(),
		// The rule reads the batches and the pieces the migrator sends,
		// which the scanner's statements do not show: the scanner cuts a
		// BEGIN ... END block at the semicolons inside it, where the
		// migrator sends the block whole.
		CheckFile: checkBatchFlow,
	}}
}

// transactSQLDialects are the analyzed dialects whose text is T-SQL, which
// the migrator sends a batch of as pieces.
func transactSQLDialects() []string {
	var names []string
	for _, described := range platform.Dialects().Dialects() {
		if described.Lint.Analyzed && described.Scripts.Bodies == descriptor.BodiesTransactSQL {
			names = append(names, described.Name)
		}
	}
	return names
}

// checkBatchFlow reports each RETURN and GOTO of an up or a down half whose
// effect changes when its batch is sent as pieces. The migrator sends both
// halves the same way. A finding is on the line of the RETURN or GOTO and
// belongs to the statement its piece opens with, so a suppression directive
// above the piece silences it: the scanner may cut `IF ... RETURN` in two,
// and a directive is written above the IF. ptah-compat does not report it: the community binary
// has no such check, and its lint output keeps the community shape.
func checkBatchFlow(file *File) []Finding {
	if !file.IsUp && !file.IsDown || file.compatibility == CompatibilityProfileAtlas {
		return nil
	}
	var findings []Finding
	for _, found := range batchflow.Find(file.SQL, file.dialect) {
		finding := Finding{
			Rule: ruleBatchControlFlow, Title: batchControlFlowTitle, Severity: SeverityWarning,
			File: file.Path, Line: strings.Count(file.SQL[:found.Offset], "\n") + 1 + file.lineOffset,
			Message: batchflow.Message(found),
		}
		for i := range file.Statements {
			if file.Statements[i].Span.End > found.Piece {
				finding.Context = statementFindingContext(i)
				break
			}
		}
		findings = append(findings, finding)
	}
	return findings
}
