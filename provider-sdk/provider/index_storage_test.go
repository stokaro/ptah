package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

func TestPreparedIndexStorageParameters(t *testing.T) {
	for _, row := range []struct {
		name       string
		parameters map[string]string
		want       error
	}{
		{"normalized", map[string]string{"ef_construction": "128"}, nil},
		{"omitted", nil, provider.ErrProtocol},
		{"malformed", map[string]string{"ef_construction": " 128 "}, provider.ErrProtocol},
		{"invented", map[string]string{"ef_construction": "128", "m": "16"}, provider.ErrProtocol},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			description, request, prepared := indexMethodsExchange()
			description.Features = append(description.Features, provider.IndexStorageParametersFeature)
			description.Engines[0].Features = append(description.Engines[0].Features, provider.IndexStorageParametersFeature)
			request.TargetFeatures = append(request.TargetFeatures, provider.IndexStorageParametersFeature)
			request.Tables[0].Desired.Indexes[0].StorageParameters = map[string]string{"EF_CONSTRUCTION": "0128"}
			prepared.Tables[0].Indexes[0].StorageParameters = row.parameters
			c.Assert(provider.ValidateDescription(description, nil), qt.IsNil)
			c.Assert(provider.ValidatePreparedTables(description, request, prepared), qt.ErrorIs, row.want)
		})
	}
}

func TestPreparedStorageParametersRequireNegotiation(t *testing.T) {
	c := qt.New(t)
	description, request, prepared := indexMethodsExchange()
	prepared.Tables[0].Indexes[0].StorageParameters = map[string]string{"ef_construction": "128"}

	c.Assert(provider.ValidatePreparedTables(description, request, prepared), qt.ErrorIs, provider.ErrProtocol)
	c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.IndexStorageParametersFeature)
}
