// Package main is the fixture with promises that its engine alone lists: the
// next value as the start of an observed sequence, and a vulnerability scan
// with its advisory snapshot. An SDK of contract 26.9 serves it, and a later
// one refuses the description before the provider serves anything. It uses
// nothing of a contract after 26.9, so it builds against either.
package main

import (
	"fmt"
	"os"

	"example.com/ptah-fixture-provider/backend"

	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	description := backend.Description()
	description.SemanticIdentity += "-sdk-engine-promises"
	description.Features = append(description.Features, provider.SecurityAdvisorySnapshotFeature)
	engine := description.Engines[0]
	engine.Features = append(engine.Features, provider.SequenceStartIsNextValueFeature, provider.VulnerabilityScanFeature, provider.SecurityAdvisorySnapshotFeature)
	engine.AdvisorySnapshotJson = []byte(`{"schema_version":2,"product":"fixture","advisories":[]}`)
	owner := &backend.Provider{}
	if err := runtime.Serve(runtime.Server{Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
