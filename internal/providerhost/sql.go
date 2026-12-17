package providerhost

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/core/schemaext"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// splitsStatements reports whether the engine's statements can be split for
// lint: its own lint service frames them, or the provider analyzes SQL. An
// engine with neither, such as one whose changes are no SQL at all, registers
// no splitter, so a lint run on it is refused by name rather than sent SQL
// the provider never claimed to read.
func (t *target) splitsStatements() bool {
	return t.supportsLint() || slices.Contains(t.host.description.GetFeatures(), provider.AnalyzeSQLFeature)
}

// SplitStatements uses only the selected owner's framing and safety facts.
func (t *target) SplitStatements(ctx context.Context, request lintext.SplitRequest) (lintext.SplitResult, error) {
	if request.Target != t.engine.GetId() {
		return lintext.SplitResult{}, fmt.Errorf("provider SQL analysis target changed")
	}
	if t.supportsLint() {
		return t.splitLint(ctx, request)
	}
	sources := make([]string, 0, len(request.Sources))
	for _, source := range request.Sources {
		sources = append(sources, source.SQL)
	}
	analysis, err := t.host.client.AnalyzeSQL(ctx, &protocol.AnalyzeSQLRequest{Engine: t.engine.GetId(), Sources: sources})
	if err != nil {
		return lintext.SplitResult{}, err
	}
	result := lintext.SplitResult{Judged: []lintext.Fact{lintext.FactSafetyEffect}, Files: make([][]lintext.Statement, len(sources))}
	for i, file := range analysis.GetFiles() {
		for _, statement := range file.GetStatements() {
			value := lintext.Statement{Start: int(statement.GetStart()), End: int(statement.GetEnd()), Line: int(statement.GetLine()),
				SQL:       sources[i][statement.GetStart():statement.GetEnd()],
				Canonical: statement.GetCanonical(), Words: slices.Clone(statement.GetWords()), SourceWords: slices.Clone(statement.GetSourceWords())}
			if statement.GetSafety() != protocol.SQLStatement_COMMON_DDL {
				impact := schemaext.Destructive
				if statement.GetSafety() == protocol.SQLStatement_BEHAVIORAL {
					impact = schemaext.Behavioral
				}
				value.Effects = []lintext.Effect{{Fact: lintext.FactSafetyEffect, Impact: impact, Reason: statement.GetReason()}}
			}
			result.Files[i] = append(result.Files[i], value)
		}
	}
	return result, nil
}
