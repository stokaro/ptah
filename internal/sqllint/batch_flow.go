package sqllint

import (
	"ptah.run/internal/batchflow"
	"ptah.run/internal/sourcepos"
)

// RuleBatchControlFlow reports a T-SQL RETURN or GOTO whose effect changes
// because Ptah sends its batch as pieces; see [batchflow.Find]. Migration lint
// reports the same hazard under the same name.
const RuleBatchControlFlow = "side-effect/batch-control-flow"

// batchControlFlowTitle is the title [RuleBatchControlFlow] carries.
const batchControlFlowTitle = "RETURN or GOTO acts on one statement of the batch"

// batchFlowFindings reports each RETURN and GOTO of source that
// [batchflow.Find] returns. A dialect whose text is not T-SQL has none.
func batchFlowFindings(source Source, opts Options) []Finding {
	var findings []Finding
	for _, found := range batchflow.Find(source.SQL, opts.Dialect) {
		line, column := sourcepos.Locate(source.SQL, found.Offset)
		findings = append(findings, Finding{
			Rule:     RuleBatchControlFlow,
			Title:    batchControlFlowTitle,
			Severity: SeverityWarning,
			File:     source.Name,
			Line:     line,
			Column:   column,
			Dialect:  opts.Dialect,
			Message:  batchflow.Message(found),
			Rationale: "SQL Server runs each statement Ptah sends as a batch of its own, and RETURN and GOTO act on the batch " +
				"they run in.",
		})
	}
	return findings
}
