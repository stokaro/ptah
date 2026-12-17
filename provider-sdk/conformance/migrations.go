package conformance

import (
	"context"
	"fmt"
	"slices"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// migrationFormats checks each migration format an engine declares under a
// host that lists every two-way feature: a file of no units encodes in each
// direction to a body the SDK's validator accepts, the same body each time
// and from a second process, and the split of that body in the same format
// holds no unit.
func (r *run) migrationFormats(ctx context.Context) {
	var failures []string
	checked := false
	for _, engine := range r.all.description.GetEngines() {
		if !slices.Contains(engine.GetFeatures(), provider.MigrationFormatFeature) {
			continue
		}
		for _, format := range engine.GetMigrationFormats() {
			for _, direction := range []protocol.EncodeMigrationRequest_Direction{protocol.EncodeMigrationRequest_UP, protocol.EncodeMigrationRequest_DOWN} {
				checked = true
				request := &protocol.EncodeMigrationRequest{Engine: engine.GetId(), Format: format.GetExtension(), Direction: direction, Description: "conformance"}
				failures = append(failures, r.emptyMigration(ctx, request)...)
			}
		}
	}
	if !checked {
		r.add(checkMigrationFormats, NotApplicable, "no engine declares a migration format")
		return
	}
	r.result(checkMigrationFormats, failures)
}

// emptyMigration encodes a file of no units and splits it back.
func (r *run) emptyMigration(ctx context.Context, request *protocol.EncodeMigrationRequest) []string {
	where := fmt.Sprintf("the empty %s file of %s, format %s", request.GetDirection(), request.GetEngine(), request.GetFormat())
	if failures := r.answered(ctx, offlineRPCFor(request), request, false, r.all, r.second); len(failures) != 0 {
		return prefixed(where, failures)
	}
	encoded, err := invoke(ctx, r, r.all, "EncodeMigration", r.all.client.EncodeMigration, request)
	if err != nil {
		return []string{where + ": EncodeMigration refused the request: " + errorText(err)}
	}
	if encoded.GetRefusal() != nil {
		return []string{where + ": EncodeMigration refused a file of no units"}
	}
	split := &protocol.SplitMigrationRequest{Engine: request.GetEngine(), Body: encoded.GetBody(), Format: request.GetFormat()}
	units, err := invoke(ctx, r, r.all, "SplitMigration", r.all.client.SplitMigration, split)
	if err != nil {
		return []string{where + ": SplitMigration refused the encoded body: " + errorText(err)}
	}
	if err := provider.ValidateMigrationSplitReply(r.all.description, split, units); err != nil {
		return []string{where + ": the split of the encoded body fails the SDK's validator: " + err.Error()}
	}
	if err := provider.ValidateMigrationRoundTrip(request, units); err != nil {
		return []string{where + ": " + err.Error()}
	}
	return nil
}

// prefixed puts where before each failure.
func prefixed(where string, failures []string) []string {
	out := make([]string, 0, len(failures))
	for _, failure := range failures {
		out = append(out, where+": "+failure)
	}
	return out
}
