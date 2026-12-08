// Package main serves the fixture's engine with the operator statements a
// host reads rows through, and, where FIXTURE_ROUNDING is "stated", with the
// conditions SQLite reads a value with that a column type change would round
// or cut (engine.rounding). The host then reads the rows before such a change
// and writes the check that reads them, as it does for a built-in engine;
// without them it refuses the change unless the request to round is made.
//
// Where FIXTURE_ROUNDING is "raising", the conditions also fail on a value
// outside the range of the type a column is converted to, as Spanner's CAST
// fails with "int64 out of range": SQLite's CAST keeps such a value at the
// edge of the range, and abs of the lowest integer raises "integer overflow".
// The failure needs a stored value, which is how the host tells it from a
// condition the engine refuses whatever the rows hold. Where FIXTURE_ROUNDING
// is "refused", the conditions call a function SQLite does not have, which
// the engine refuses with no row to read.
//
// Where FIXTURE_ROUNDING is "read", the conditions of "stated" come with
// readings (engine.rounding-readings) of type names a declaration may write
// as YDB spells them: Float is a 32-bit float, Double a 64-bit one, and Utf8
// text. The host then reads Double under Float as a change that keeps fewer
// significant digits and Int32 under Utf8 as one that keeps every value,
// where without the readings it reads neither.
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

// conditions are the rounding conditions each FIXTURE_ROUNDING value states.
var conditions = map[string]*protocol.EngineRounding{
	"stated": {
		Decimal:   "{column} <> CAST({column} AS {type})",
		RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
	},
	"raising": {
		Decimal:   "abs(CAST({column} AS {type})) >= 0 AND {column} <> CAST({column} AS {type})",
		RoundTrip: "abs(CAST({column} AS {type})) >= 0 AND {column} <> CAST(CAST({column} AS {type}) AS {held})",
	},
	"refused": {
		Decimal:   "fixture_absent({column}) <> CAST({column} AS {type})",
		RoundTrip: "fixture_absent({column}) <> CAST(CAST({column} AS {type}) AS {held})",
	},
	"read": {
		Decimal:   "{column} <> CAST({column} AS {type})",
		RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
		Readings:  map[string]string{"float": "float4", "double": "float8", "utf8": "text"},
	},
}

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
	if rounding, stated := conditions[os.Getenv("FIXTURE_ROUNDING")]; stated {
		description.SemanticIdentity += "-" + os.Getenv("FIXTURE_ROUNDING")
		description.Features = append(description.Features, provider.RoundingFeature)
		description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingFeature)
		description.Engines[0].Rounding = rounding
		if len(rounding.GetReadings()) > 0 {
			description.Features = append(description.Features, provider.RoundingReadingsFeature)
			description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingReadingsFeature)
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
