package conformance

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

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
	if failures := r.answered(ctx, offlineRPCFor(request), request, false, r.all, r.second, nil); len(failures) != 0 {
		return prefixed(where, failures)
	}
	encoded, err := invoke(ctx, r, r.all, "EncodeMigration", r.all.client.EncodeMigration, request)
	if err != nil {
		return []string{where + ": EncodeMigration refused the request: " + errorText(err)}
	}
	if encoded.GetRefusal() != nil {
		return []string{where + ": EncodeMigration refused a file of no units"}
	}
	return prefixed(where, r.splitBack(ctx, request, encoded.GetBody()))
}

// encodedCall checks the round trip of a configured EncodeMigration call
// that is not refused: the body it encodes splits back into its units, in
// order. A reply that refuses the units leaves no body to split.
func (r *run) encodedCall(ctx context.Context, request *protocol.EncodeMigrationRequest) []string {
	encoded, err := invoke(ctx, r, r.all, "EncodeMigration", r.all.client.EncodeMigration, request)
	if err != nil {
		return []string{"EncodeMigration refused the request: " + errorText(err)}
	}
	if encoded.GetRefusal() != nil {
		return nil
	}
	return r.splitBack(ctx, request, encoded.GetBody())
}

// splitBack splits a body request encoded in the same format: the split must
// pass the SDK's validator and hold the encoded units, in order.
func (r *run) splitBack(ctx context.Context, request *protocol.EncodeMigrationRequest, body string) []string {
	split := &protocol.SplitMigrationRequest{Engine: request.GetEngine(), Body: body, Format: request.GetFormat()}
	units, err := invoke(ctx, r, r.all, "SplitMigration", r.all.client.SplitMigration, split)
	if err != nil {
		return []string{"SplitMigration refused the encoded body: " + errorText(err)}
	}
	if err := provider.ValidateMigrationSplitReply(r.all.description, split, units); err != nil {
		return []string{"the split of the encoded body fails the SDK's validator: " + err.Error()}
	}
	if err := provider.ValidateMigrationRoundTrip(request, units); err != nil {
		return []string{err.Error()}
	}
	return nil
}

// fileUnits checks the FILE form of each configured Render call that is not
// refused and whose engine lists render.file-units, under a host that lists
// every two-way feature. The call, sent again in the FILE form, must answer
// within the contract as a configured call does. Its units, encoded in each
// format the engine declares and in each direction, must encode and split
// back unchanged: a migration file holds every unit the FILE form renders,
// so a refusal to encode one fails. A render that refuses a change by name
// leaves nothing to encode; when every one does, the check passes and says
// that no file was encoded.
func (r *run) fileUnits(ctx context.Context) {
	var failures []string
	checked, files := false, 0
	for _, call := range r.config.Calls {
		render, isRender := call.Request.(*protocol.RenderRequest)
		engine := fileUnitsEngine(r.all.description, render.GetEngine())
		if !isRender || call.Refused || engine == nil {
			continue
		}
		checked = true
		callFailures, encoded := r.fileCall(ctx, engine, render)
		failures = append(failures, prefixed("the FILE form of call "+call.Name, callFailures)...)
		files += encoded
	}
	switch {
	case !checked:
		r.add(checkFileUnits, NotApplicable, "no configured Render call names an engine that lists "+provider.RenderFileUnitsFeature)
	case len(failures) == 0 && files == 0:
		r.add(checkFileUnits, Passed, "every FILE render refused a change; no file was encoded")
	default:
		r.result(checkFileUnits, failures)
	}
}

// fileUnitsEngine returns the engine named id when the description lists
// render.file-units for the provider and for it, and nil otherwise.
func fileUnitsEngine(description *protocol.Description, id string) *protocol.Engine {
	if !slices.Contains(description.GetFeatures(), provider.RenderFileUnitsFeature) {
		return nil
	}
	for _, engine := range description.GetEngines() {
		if engine.GetId() == id && slices.Contains(engine.GetFeatures(), provider.RenderFileUnitsFeature) {
			return engine
		}
	}
	return nil
}

// fileCall renders a configured Render call in the FILE form and writes its
// units in each declared format and direction. It returns the failures and
// the number of files it encoded. Under the narrowed host the SDK's server
// refuses the FILE form before the provider sees it, so that call checks a
// provider not built on the SDK's server.
func (r *run) fileCall(ctx context.Context, engine *protocol.Engine, render *protocol.RenderRequest) ([]string, int) {
	request := proto.CloneOf(render)
	request.Form = protocol.RenderRequest_FILE
	entry := offlineRPCFor(request)
	failures := r.answered(ctx, entry, request, false, r.all, r.second, nil)
	if r.none != nil {
		failures = append(failures, r.narrowed(ctx, entry, request, false, r.none)...)
	}
	if len(failures) != 0 {
		return failures, 0
	}
	rendered, err := invoke(ctx, r, r.all, "Render", r.all.client.Render, request)
	if err != nil {
		return []string{"Render refused the request: " + errorText(err)}, 0
	}
	if rendered.GetRefusal() != nil {
		return nil, 0
	}
	files := 0
	for _, format := range engine.GetMigrationFormats() {
		for _, direction := range []protocol.EncodeMigrationRequest_Direction{protocol.EncodeMigrationRequest_UP, protocol.EncodeMigrationRequest_DOWN} {
			encode := &protocol.EncodeMigrationRequest{Engine: engine.GetId(), Format: format.GetExtension(), Direction: direction, Description: "conformance",
				Units: rendered.GetUnits()}
			failures = append(failures, r.fileEncoding(ctx, encode)...)
			files++
		}
	}
	return failures, files
}

// fileEncoding encodes the units of a FILE render and splits the body back.
func (r *run) fileEncoding(ctx context.Context, encode *protocol.EncodeMigrationRequest) []string {
	where := fmt.Sprintf("the %s file of format %s", encode.GetDirection(), encode.GetFormat())
	encoded, err := invoke(ctx, r, r.all, "EncodeMigration", r.all.client.EncodeMigration, encode)
	if err != nil {
		return []string{where + ": EncodeMigration refused the request: " + errorText(err)}
	}
	if err := provider.ValidateEncodedMigration(r.all.description, encode, encoded); err != nil {
		return []string{where + ": the reply fails the SDK's validator: " + err.Error()}
	}
	if refusal := encoded.GetRefusal(); refusal != nil {
		return []string{fmt.Sprintf("%s: EncodeMigration refused the FILE units, at unit %q: %s", where, refusal.GetChangeId(), refusal.GetReason())}
	}
	return prefixed(where, r.splitBack(ctx, encode, encoded.GetBody()))
}

// prefixed puts where before each failure.
func prefixed(where string, failures []string) []string {
	out := make([]string, 0, len(failures))
	for _, failure := range failures {
		out = append(out, where+": "+failure)
	}
	return out
}
