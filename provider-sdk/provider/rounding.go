package provider

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// RoundingFeature has an engine state, in Engine.rounding, the conditions a
// plan reads a table with before a column type change that converts a value
// without an error, rounded or cut. The host then writes the check that reads
// the rows for the engine as it does for a built-in one. A host that does not
// list it plans such a change only where the request to round was made, and
// refuses it otherwise, as a host of contract 26.4 does. It is a two-way
// feature: the provider lists it, and so does each engine that states the
// conditions. Contract 26.5.
const RoundingFeature = "engine.rounding"

// RoundingReadingsFeature has an engine state, beside its rounding
// conditions, EngineRounding.readings: a type name of the engine mapped to the
// host's spelling of a type that holds the same values, such as float to
// float4 where the engine's float holds 32 bits. The host reads the kind,
// size, sign and precision of a change from the spelling, so it can tell a
// change that keeps every value from one that rounds or cuts one, and never
// writes the spelling into a condition or a statement. A host that does not
// list it receives the conditions without the readings and reads each type as
// it is spelled. It is a two-way feature: the provider lists it, and so does
// each engine that states readings, beside RoundingFeature. Contract 26.6.
const RoundingReadingsFeature = "engine.rounding-readings"

// The placeholders an EngineRounding condition holds, which the host's plan
// replaces; see EngineRounding.
const (
	roundingColumn = "{column}"
	roundingType   = "{type}"
	roundingDomain = "{domain}"
	roundingHeld   = "{held}"
)

// validateRounding checks an engine's rounding conditions: the engine states
// them exactly when it lists RoundingFeature, the provider lists the feature
// too, and the conditions are ones a host can fill in. Each condition is one
// line of text holding the placeholders it needs, an array or a composite is
// read only with a round trip, and every name is lowercase. Where the
// conditions list built-in names, a catalog name, a synonym and a reading
// begin with one of them. The engine states readings exactly when it lists
// RoundingReadingsFeature, and the provider lists that feature too; with
// readings, no condition compares in {domain}. The host
// reads the SQL of a condition and the spelling of a reading; the SDK does
// not.
func validateRounding(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), RoundingFeature)
	rounding := engine.GetRounding()
	switch {
	case listed && !slices.Contains(description.GetFeatures(), RoundingFeature):
		return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, RoundingFeature)
	case listed != (rounding != nil):
		return fmt.Errorf("%w: engine %s states rounding conditions exactly when it lists %s", ErrProtocol, engine.GetId(), RoundingFeature)
	}
	if err := validateRoundingReadingsFeature(description, engine); err != nil || rounding == nil {
		return err
	}
	if err := validateRoundingConditions(engine.GetId(), rounding); err != nil {
		return err
	}
	if err := validateRoundingNames(engine.GetId(), rounding); err != nil {
		return err
	}
	return validateRoundingBuiltIns(engine.GetId(), rounding)
}

// validateRoundingReadingsFeature checks that an engine states rounding
// readings exactly when it lists RoundingReadingsFeature, and that the
// provider lists the feature too.
func validateRoundingReadingsFeature(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), RoundingReadingsFeature)
	switch {
	case listed && !slices.Contains(description.GetFeatures(), RoundingReadingsFeature):
		return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, RoundingReadingsFeature)
	case listed != (len(engine.GetRounding().GetReadings()) > 0):
		return fmt.Errorf("%w: engine %s states rounding readings exactly when it lists %s", ErrProtocol, engine.GetId(), RoundingReadingsFeature)
	}
	return nil
}

// validateRoundingConditions checks the four conditions of rounding: at least
// one is stated, each is one line of text with its placeholders, none
// compares in {domain} where the engine states readings, and an array or a
// composite comes with the round trip that reads its elements. {domain} is
// the declared type's spelling, which a reading may say holds fewer values
// than the column, so beside readings a condition compares in {held}.
func validateRoundingConditions(engine string, rounding *protocol.EngineRounding) error {
	conditions := []struct {
		kind, condition string
		placeholders    []string
	}{
		{"a decimal", rounding.GetDecimal(), []string{roundingColumn, roundingType}},
		{"a temporal type", rounding.GetTemporal(), []string{roundingColumn, roundingType}},
		{"a round trip", rounding.GetRoundTrip(), []string{roundingColumn, roundingType, roundingHeld}},
		{"an array", rounding.GetArrays(), []string{roundingColumn}},
	}
	if !slices.ContainsFunc(conditions, func(stated struct {
		kind, condition string
		placeholders    []string
	},
	) bool {
		return stated.condition != ""
	}) {
		return fmt.Errorf("%w: the rounding of engine %s states no condition", ErrProtocol, engine)
	}
	for _, stated := range conditions {
		if stated.condition == "" {
			continue
		}
		if !comparisonReason(stated.condition) || len(stated.condition) > maxQuerySpelling {
			return fmt.Errorf("%w: the rounding condition for %s of engine %s is not one line of text", ErrProtocol, stated.kind, engine)
		}
		for _, placeholder := range stated.placeholders {
			if !strings.Contains(stated.condition, placeholder) {
				return fmt.Errorf("%w: the rounding condition for %s of engine %s has no %s", ErrProtocol, stated.kind, engine, placeholder)
			}
		}
		if len(rounding.GetReadings()) > 0 && strings.Contains(stated.condition, roundingDomain) {
			return fmt.Errorf("%w: the rounding condition for %s of engine %s compares in %s beside readings; "+
				"a condition of an engine that states readings compares in %s", ErrProtocol, stated.kind, engine, roundingDomain, roundingHeld)
		}
	}
	for _, needs := range []struct {
		kind   string
		stated bool
	}{{"an array", rounding.GetArrays() != ""}, {"a composite", len(rounding.GetComposites()) > 0}} {
		if needs.stated && rounding.GetRoundTrip() == "" {
			return fmt.Errorf("%w: the rounding of engine %s reads %s with no round trip to read its elements", ErrProtocol, engine, needs.kind)
		}
	}
	return nil
}

// validateRoundingNames checks the type names of rounding: each is
// lowercase and not empty, each spelling a map gives it is one line of text,
// and a reading names a type without parentheses, brackets or angle brackets,
// since the host looks a type up by its name without them.
func validateRoundingNames(engine string, rounding *protocol.EngineRounding) error {
	for _, spellings := range []struct {
		what string
		of   map[string]string
	}{
		{"cast type", rounding.GetCastTypes()}, {"domain", rounding.GetDomains()}, {"synonym", rounding.GetSynonyms()},
		{"reading", rounding.GetReadings()},
	} {
		for _, name := range slices.Sorted(maps.Keys(spellings.of)) {
			spelling := spellings.of[name]
			if !roundingName(name) || !comparisonReason(spelling) || len(spelling) > maxQuerySpelling {
				return fmt.Errorf("%w: the rounding %s %q of engine %s needs a lowercase name and one line of spelling",
					ErrProtocol, spellings.what, name, engine)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(rounding.GetReadings())) {
		if strings.ContainsAny(name, "([<") {
			return fmt.Errorf("%w: the rounding reading %q of engine %s names a type with its arguments; a reading names the type alone",
				ErrProtocol, name, engine)
		}
	}
	for _, names := range []struct {
		what string
		of   []string
	}{
		{"wrapper", rounding.GetWrappers()}, {"composite", rounding.GetComposites()}, {"built-in name", rounding.GetBuiltIns()},
		{"catalog name", rounding.GetCatalogNames()},
	} {
		for _, name := range names.of {
			if !roundingName(name) {
				return fmt.Errorf("%w: the rounding %s %q of engine %s needs a lowercase name", ErrProtocol, names.what, name, engine)
			}
		}
	}
	return nil
}

// roundingName reports a type name an EngineRounding can list: one line of
// text, in lowercase.
func roundingName(name string) bool {
	return comparisonReason(name) && len(name) <= maxQuerySpelling && name == strings.ToLower(name)
}

// validateRoundingBuiltIns refuses a catalog name, a synonym or a reading
// that does not begin with one of the engine's built-in names, where the
// rounding lists them: the host would read the name as the user's type, and
// the catalog name, the synonym or the reading as nothing.
func validateRoundingBuiltIns(engine string, rounding *protocol.EngineRounding) error {
	builtIns := rounding.GetBuiltIns()
	if len(builtIns) == 0 {
		return nil
	}
	names := slices.Concat(rounding.GetCatalogNames(), slices.Sorted(maps.Keys(rounding.GetSynonyms())), slices.Sorted(maps.Keys(rounding.GetReadings())))
	for _, name := range names {
		if first, _, _ := strings.Cut(name, " "); !slices.Contains(builtIns, first) {
			return fmt.Errorf("%w: the rounding name %q of engine %s is not one of its built-in names", ErrProtocol, name, engine)
		}
	}
	return nil
}

// negotiateRounding removes an engine's rounding conditions unless the host
// lists RoundingFeature, and their readings unless it lists
// RoundingReadingsFeature. An engine left without readings loses
// RoundingReadingsFeature, as one whose conditions the host did not ask for
// does.
func negotiateRounding(engine *protocol.Engine, hostFeatures []string) {
	if !slices.Contains(hostFeatures, RoundingFeature) {
		engine.Rounding = nil
	}
	if rounding := engine.GetRounding(); rounding != nil && !slices.Contains(hostFeatures, RoundingReadingsFeature) {
		rounding.Readings = nil
	}
	if len(engine.GetRounding().GetReadings()) == 0 {
		engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == RoundingReadingsFeature })
	}
}
