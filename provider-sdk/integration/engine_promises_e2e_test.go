//go:build integration

package integration_test

import (
	"os/exec"
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	transport "ptah.run/provider-sdk/runtime"
)

// promisesSDK is an SDK release of contract 26.9, which accepts a promise
// that only an engine lists.
const promisesSDK = sdkModule + "@v0.53.0"

// enginePromises are the features the sdk-engine-promises program lists on
// its engine and not on the provider, and the snapshot that goes with one.
var enginePromises = []string{provider.SequenceStartIsNextValueFeature, provider.VulnerabilityScanFeature, provider.SecurityAdvisorySnapshotFeature}

// A host of this SDK works with a provider of a released one whose engine
// alone lists a promise. No host acts on such a promise, so the client drops
// it, with the advisory snapshot of the scan, and the provider serves a
// session.
func TestHostWorksWithAReleasedProviderWhoseEngineAlonePromises(t *testing.T) {
	c := qt.New(t)

	client := start(c, newHostOptions(c, buildReleasedFixture(c, promisesSDK, "sdk-engine-promises")))

	engine := client.Description().GetEngines()[0]
	for _, feature := range enginePromises {
		c.Assert(engine.GetFeatures(), qt.Not(qt.Contains), feature)
	}
	c.Assert(engine.GetAdvisorySnapshotJson(), qt.HasLen, 0)
	schema, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: open(c, client, "").GetId()})
	c.Assert(err, qt.IsNil)
	c.Assert(schema.GetComplete(), qt.IsTrue)
}

// The author of the same provider learns of it when the provider is rebuilt
// with this SDK: it refuses its own description and names the feature.
func TestProviderOfThisSDKRefusesAPromiseOfTheEngineAlone_FailurePath(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-engine-promises")

	_, err := startProvider(c.Context(), newHostOptions(c, binary))
	c.Assert(err, qt.ErrorIs, transport.ErrStartup)
	output, err := exec.CommandContext(c.Context(), binary).CombinedOutput() // #nosec G204 -- the test built the executable
	c.Assert(err, qt.ErrorMatches, "exit status 1")
	c.Assert(string(output), qt.Contains, "engine schema.sequence-start-is-next-value requires the provider's")
}
