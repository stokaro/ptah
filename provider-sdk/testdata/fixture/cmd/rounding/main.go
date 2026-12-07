// Package main serves the fixture's engine with the operator statements a
// host reads rows through, and, where FIXTURE_ROUNDING is "stated", with the
// conditions SQLite reads a value with that a column type change would round
// or cut (engine.rounding). The host then reads the rows before such a change
// and writes the check that reads them, as it does for a built-in engine;
// without them it refuses the change unless the request to round is made.
package main

import (
	"fmt"
	"os"

	"example.com/ptah-fixture-provider/backend"
	"example.com/ptah-fixture-provider/statements"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, fmt.Appendf(nil, "%d", os.Getpid()), 0o600); err != nil { // #nosec G703 -- the host selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	description := backend.Description()
	description.SemanticIdentity += "-rounding"
	description.Features = append(description.Features, statements.Features()...)
	description.Engines[0].Features = append(description.Engines[0].Features, statements.Features()...)
	if os.Getenv("FIXTURE_ROUNDING") == "stated" {
		description.SemanticIdentity += "-stated"
		description.Features = append(description.Features, provider.RoundingFeature)
		description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingFeature)
		description.Engines[0].Rounding = &protocol.EngineRounding{
			Decimal:   "{column} <> CAST({column} AS {type})",
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
		}
	}
	owner := &backend.Provider{}
	err := runtime.Serve(runtime.Server{Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner,
		Statements: &statements.Service{Sessions: owner}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
