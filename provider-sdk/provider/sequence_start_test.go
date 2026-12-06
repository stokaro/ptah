package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

func TestSequenceStartIsNextValueIsOneWay(t *testing.T) {
	c := qt.New(t)
	c.Assert(provider.TwoWayFeatures(), qt.Not(qt.Contains), provider.SequenceStartIsNextValueFeature)
}
