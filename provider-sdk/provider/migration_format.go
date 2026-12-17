package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// MigrationFormatFeature enables Engine.migration_formats,
// SplitMigrationRequest.format, MigrationUnit.native and EncodeMigration: an
// engine declares formats of versioned migration files that its provider
// writes and splits, so an engine without SQL keeps its migrations in a format
// of its own. It is a two-way feature. A provider lists it beside
// MigrationSplitFeature, and so does each engine that declares formats.
// Without both features negotiated, the description a host receives declares
// no format. Contract 26.8.
const MigrationFormatFeature = "units.migration-format"

// MigrationEncoder writes versioned migration files offline.
type MigrationEncoder interface {
	// EncodeMigration returns the complete body of one file of a format the
	// engine declares, holding the request's units in order, or a refusal. A
	// SplitMigration of the body in the same format returns units equal to
	// the request's, in order; see [ValidateMigrationRoundTrip]. It never
	// rewrites a unit: it refuses one it cannot write back unchanged, such
	// as a unit bound to the identity of an object of the planned database,
	// and names it. The FILE form of Render (RenderFileUnitsFeature) renders
	// the units a file holds. It runs nothing.
	EncodeMigration(context.Context, *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error)
}

func migrationFormatError(reason string) error {
	return fmt.Errorf("%w: migration format: %s", ErrProtocol, reason)
}

// validMigrationExtension accepts segments of lower-case ASCII letters and
// digits joined by single dots. No segment names a direction, so the
// direction is the only ".up." or ".down." of a file name. The last segment
// is none of those the host reads in a migration directory for itself: sql
// for the SQL form, yaml and yml for migration tests, and hcl for Atlas tests
// and schema files. Another reader of the directory then never takes a file
// of the format for its own.
func validMigrationExtension(extension string) bool {
	segments := strings.Split(extension, ".")
	if slices.Contains([]string{"sql", "yaml", "yml", "hcl"}, segments[len(segments)-1]) {
		return false
	}
	for _, segment := range segments {
		if segment == "" || segment == "up" || segment == "down" ||
			strings.ContainsFunc(segment, func(r rune) bool { return (r < 'a' || r > 'z') && (r < '0' || r > '9') }) {
			return false
		}
	}
	return true
}

// validateMigrationFormatFeatures checks what the feature requires of the
// provider: migration splits.
func validateMigrationFormatFeatures(features []string) error {
	if slices.Contains(features, MigrationFormatFeature) && !slices.Contains(features, MigrationSplitFeature) {
		return fmt.Errorf("%w: %s requires %s", ErrProtocol, MigrationFormatFeature, MigrationSplitFeature)
	}
	return nil
}

// validateMigrationFormatEngine checks an engine's formats: declared exactly
// when the engine lists the feature, which needs the provider's and the
// engine's migration splits, each a valid extension declared once.
func validateMigrationFormatEngine(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), MigrationFormatFeature)
	if listed && (!slices.Contains(description.GetFeatures(), MigrationFormatFeature) || !slices.Contains(engine.GetFeatures(), MigrationSplitFeature)) {
		return migrationFormatError("an engine's formats need the provider's " + MigrationFormatFeature + " and the engine's " + MigrationSplitFeature)
	}
	formats := engine.GetMigrationFormats()
	if listed != (len(formats) != 0) {
		return migrationFormatError("an engine declares formats exactly when it lists " + MigrationFormatFeature)
	}
	for i, format := range formats {
		if !validMigrationExtension(format.GetExtension()) || slices.ContainsFunc(formats[:i], func(other *protocol.MigrationFormat) bool {
			return other.GetExtension() == format.GetExtension()
		}) {
			return migrationFormatError("an extension is lower-case letters and digits in dotted segments, names no direction, ends in none of sql, yaml, yml and hcl, and is declared once")
		}
	}
	return nil
}

// negotiateMigrationFormats removes the feature and every engine's formats
// unless the host lists both MigrationFormatFeature and MigrationSplitFeature:
// a format is read only through a split. RenderFileUnitsFeature goes with
// them, since its units are written only in a declared format.
func negotiateMigrationFormats(description *protocol.Description, hostFeatures []string) {
	if slices.Contains(hostFeatures, MigrationFormatFeature) && slices.Contains(hostFeatures, MigrationSplitFeature) {
		return
	}
	unlisted := func(feature string) bool {
		return feature == MigrationFormatFeature || feature == RenderFileUnitsFeature
	}
	description.Features = slices.DeleteFunc(description.Features, unlisted)
	for _, engine := range description.GetEngines() {
		engine.Features = slices.DeleteFunc(engine.Features, unlisted)
		engine.MigrationFormats = nil
	}
}

// declaresMigrationFormat reports whether the negotiated description lists the
// feature for the provider and the engine, and the engine declares the format.
func declaresMigrationFormat(description *protocol.Description, engine *protocol.Engine, format string) bool {
	return slices.Contains(description.GetFeatures(), MigrationFormatFeature) && slices.Contains(engine.GetFeatures(), MigrationFormatFeature) &&
		slices.ContainsFunc(engine.GetMigrationFormats(), func(declared *protocol.MigrationFormat) bool { return declared.GetExtension() == format })
}

// ValidateEncodeMigrationRequest refuses a request without an engine, for a
// format the negotiated description does not declare for the engine, without
// a direction, with a description of more than one line, and with an invalid
// unit or two units of one change ID. Zero units are valid: the file then
// runs nothing.
func ValidateEncodeMigrationRequest(description *protocol.Description, request *protocol.EncodeMigrationRequest) error {
	if request.GetEngine() == "" {
		return migrationFormatError("the request names no engine")
	}
	if !slices.Contains(description.GetFeatures(), MigrationFormatFeature) {
		return migrationFormatError("the feature was not negotiated")
	}
	engine, _, err := valueTarget(description, request.GetEngine(), nil)
	if err != nil {
		return err
	}
	if !declaresMigrationFormat(description, engine, request.GetFormat()) {
		return migrationFormatError("the engine declares no such format")
	}
	switch request.GetDirection() {
	case protocol.EncodeMigrationRequest_UP, protocol.EncodeMigrationRequest_DOWN:
	default:
		return migrationFormatError("the request needs a known direction")
	}
	if request.GetDescription() != "" && !comparisonReason(request.GetDescription()) {
		return migrationFormatError("a description is one line")
	}
	for i, unit := range request.GetUnits() {
		if err := ValidateUnit(unit); err != nil {
			return err
		}
		if slices.ContainsFunc(request.GetUnits()[:i], func(other *protocol.Unit) bool { return other.GetChangeId() == unit.GetChangeId() }) {
			return migrationFormatError("two units have one change ID")
		}
	}
	return validateUnitContexts(description, request.GetEngine(), request.GetUnits())
}

// ValidateEncodedMigration checks a reply against its request: a body of
// UTF-8 text, or a refusal without one that names a unit of the request, or
// none, and gives its reason on one line.
func ValidateEncodedMigration(description *protocol.Description, request *protocol.EncodeMigrationRequest, result *protocol.EncodedMigration) error {
	if err := ValidateEncodeMigrationRequest(description, request); err != nil {
		return err
	}
	return ValidateEncodedMigrationReply(description, request, result)
}

// ValidateEncodedMigrationReply is [ValidateEncodedMigration] for a request
// that [ValidateEncodeMigrationRequest] accepted with description and that has
// not changed since. The SDK's client and server validate each request once
// and call it for the reply.
func ValidateEncodedMigrationReply(_ *protocol.Description, request *protocol.EncodeMigrationRequest, result *protocol.EncodedMigration) error {
	if result == nil {
		return migrationFormatError("the reply is missing")
	}
	refusal := result.GetRefusal()
	if refusal == nil {
		if result.GetBody() == "" || !utf8.ValidString(result.GetBody()) {
			return migrationFormatError("an encoded migration is a body of UTF-8 text")
		}
		return nil
	}
	if result.GetBody() != "" {
		return migrationFormatError("a refused migration has no body")
	}
	if refusal.GetChangeId() != "" && !slices.ContainsFunc(request.GetUnits(), func(unit *protocol.Unit) bool { return unit.GetChangeId() == refusal.GetChangeId() }) {
		return migrationFormatError("a refusal names a unit the request does not hold")
	}
	if !diagnosticLine(refusal.GetReason()) {
		return migrationFormatError("a refusal needs its reason on one line")
	}
	return nil
}

// ValidateMigrationRoundTrip checks the law that binds EncodeMigration to
// SplitMigration: the split of an encoded body, in the request's format,
// returns no refusal and a unit for each unit of the request, in order, with
// the same SQL text or a native body equal to the unit's. Placement and source
// are the split's own. A provider's tests and the conformance suite call it
// with a request and the split of the body it encoded.
func ValidateMigrationRoundTrip(request *protocol.EncodeMigrationRequest, split *protocol.MigrationSplit) error {
	if split.GetRefusal() != nil {
		return migrationFormatError("the split refused the body its provider encoded")
	}
	if len(split.GetUnits()) != len(request.GetUnits()) {
		return migrationFormatError(fmt.Sprintf("the request encodes %s and the split of its body holds %s", unitCount(len(request.GetUnits())), unitCount(len(split.GetUnits()))))
	}
	for i, unit := range request.GetUnits() {
		got := split.GetUnits()[i]
		if got.GetSql() != unit.GetSql() || !proto.Equal(got.GetNative(), unit.GetNative()) {
			return migrationFormatError(fmt.Sprintf("unit %d of the split of an encoded body differs from the unit it encodes", i+1))
		}
	}
	return nil
}

// unitCount names a number of units.
func unitCount(n int) string {
	if n == 1 {
		return "1 unit"
	}
	return fmt.Sprintf("%d units", n)
}
