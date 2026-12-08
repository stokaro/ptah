package providerhost

import (
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/roundingrules"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// declareRounding registers the rounding conditions each engine states
// (provider.RoundingFeature) with internal/roundingrules, under the engine's
// ID and aliases, and returns what releases them. A plan then reads the rows
// before a column type change that rounds or cuts a value on the engine, and a
// generated migration file carries the check that reads them, as for a built-in
// engine. An engine that states none keeps the refusal of such a change unless
// the request to round is made, and an engine the process registry describes
// keeps its descriptor's conditions. The SDK client checks the conditions
// against the contract before the host sees them; the host holds them to the
// rules its own plan relies on as well, and conditions it refuses refuse the
// provider, naming it, and release what was registered before them.
func declareRounding(providerID string, engines []*protocol.Engine) ([]func(), error) {
	var releases []func()
	for _, engine := range engines {
		stated := engine.GetRounding()
		if stated == nil {
			continue
		}
		if _, described := platform.Lookup(engine.GetId()); described {
			continue
		}
		release, err := roundingrules.Declare(roundingConditions(stated), append([]string{engine.GetId()}, engine.GetAliases()...)...)
		if err != nil {
			for _, registered := range releases {
				registered()
			}
			return nil, fmt.Errorf("%w: provider %s states rounding conditions for engine %s that the host cannot use: %w",
				provider.ErrProtocol, providerID, engine.GetId(), err)
		}
		releases = append(releases, release)
	}
	return releases, nil
}

// roundingConditions reads stated rounding conditions into the descriptor's
// rounding section. The field names are the descriptor's, so each value moves
// across as it is; an empty list or map stays nil, as a descriptor that lists
// nothing holds it.
func roundingConditions(stated *protocol.EngineRounding) descriptor.Rounding {
	return descriptor.Rounding{
		Decimal:      stated.GetDecimal(),
		Temporal:     stated.GetTemporal(),
		RoundTrip:    stated.GetRoundTrip(),
		Arrays:       stated.GetArrays(),
		CastTypes:    ownedMap(stated.GetCastTypes()),
		Domains:      ownedMap(stated.GetDomains()),
		Wrappers:     ownedList(stated.GetWrappers()),
		Composites:   ownedList(stated.GetComposites()),
		Synonyms:     ownedMap(stated.GetSynonyms()),
		BuiltIns:     ownedList(stated.GetBuiltIns()),
		CatalogNames: ownedList(stated.GetCatalogNames()),
		Readings:     ownedMap(stated.GetReadings()),
	}
}

// ownedMap copies values, so the registration shares nothing with the wire
// message, and is nil for none.
func ownedMap(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	return maps.Clone(values)
}

// ownedList copies values, so the registration shares nothing with the wire
// message, and is nil for none.
func ownedList(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	return slices.Clone(values)
}
