package provider

import (
	"fmt"
	"slices"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// RenderFileUnitsFeature enables the FILE form of RenderRequest.form and the
// refusal reason NO_FILE_FORM: a host asks Render for the units a versioned
// migration file of a format the engine declares holds. Each unit's
// preconditions hold on any database at the plan's version, with no binding
// to the identities of the planned database's objects, such as a
// collection's UUID, and EncodeMigration writes the unit unchanged. A change
// without such a unit refuses the batch with NO_FILE_FORM and names the
// change. A provider whose units bind object identities lists the feature,
// beside RenderFeature and MigrationFormatFeature, and so does each engine
// whose migration formats hold its units. It is a two-way feature: without it
// negotiated, or without MigrationFormatFeature negotiated, the host sends no
// FILE form. A host sends it only where it renders units for a migration
// file. Contract 26.9.
const RenderFileUnitsFeature = "render.file-units"

// validateFileUnitsFeatures checks what the feature requires of the
// provider: rendering and migration formats.
func validateFileUnitsFeatures(features []string) error {
	if !slices.Contains(features, RenderFileUnitsFeature) {
		return nil
	}
	for _, required := range []string{RenderFeature, MigrationFormatFeature} {
		if !slices.Contains(features, required) {
			return fmt.Errorf("%w: %s requires %s", ErrProtocol, RenderFileUnitsFeature, required)
		}
	}
	return nil
}

// validateFileUnitsEngine refuses an engine that lists the feature without
// the provider's, or without migration formats of its own to write the units
// in.
func validateFileUnitsEngine(description *protocol.Description, engine *protocol.Engine) error {
	if !slices.Contains(engine.GetFeatures(), RenderFileUnitsFeature) {
		return nil
	}
	if !slices.Contains(description.GetFeatures(), RenderFileUnitsFeature) || !slices.Contains(engine.GetFeatures(), MigrationFormatFeature) {
		return fmt.Errorf("%w: an engine's %s needs the provider's and the engine's %s", ErrProtocol, RenderFileUnitsFeature, MigrationFormatFeature)
	}
	return nil
}

// validateFileRefusal accepts a refusal of a change without a unit a
// migration file holds: no unit, a change the request holds, the reason
// NO_FILE_FORM and one line of text.
func validateFileRefusal(result *protocol.RenderResult, requested func(string) bool) error {
	refusal := result.GetRefusal()
	if result.GetComplete() || len(result.GetUnits()) != 0 {
		return fmt.Errorf("%w: a refused render exposes units", ErrProtocol)
	}
	if refusal.GetReason() != protocol.RenderRefusal_NO_FILE_FORM || !requested(refusal.GetChangeId()) || !diagnosticLine(refusal.GetMessage()) {
		return fmt.Errorf("%w: a file refusal needs a change of the request, NO_FILE_FORM and one line of text", ErrProtocol)
	}
	return nil
}
