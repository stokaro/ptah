// Package providerdescription reads provider metadata without connecting
// to a database or starting a provider.
package providerdescription

import (
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/lintext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/providersource"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// PublishedAnnotations returns the Go annotation extension a provider's
// description claims, with the directives and attributes a started provider's
// extension declares, for a caller that reads them without starting the
// provider: an editor's completion and the annotation schema. It decodes no
// declaration, and states no coverage of a Go source: both refuse, naming the
// provider to select, because only the provider reads its claims. It returns
// false when no engine of the description claims a directive.
func PublishedAnnotations(description *protocol.Description) (annotation.Extension, bool, error) {
	claims, err := providersource.GoClaims(description.GetEngines())
	if err != nil {
		return annotation.Extension{}, false, err
	}
	extension, ok := Annotations(description, claims)
	if !ok {
		return annotation.Extension{}, false, nil
	}
	providerID := description.GetProviderId()
	unread := func() error {
		return fmt.Errorf("%w: provider %s reads its Go annotations; select it to read this file", ptaherr.ErrUnsupportedFeature, providerID)
	}
	extension.File = func() annotation.FileDecoder { return unreadFile{err: unread()} }
	extension.Coverage = func([]coverage.Object) (schemaext.Coverage, error) { return schemaext.Coverage{}, unread() }
	return extension, true, nil
}

// unreadFile refuses every declaration of a provider that was not started.
type unreadFile struct{ err error }

func (u unreadFile) Decode(annotation.Declaration) ([]annotation.Contribution, error) {
	return nil, u.err
}
func (u unreadFile) Finish(annotation.Tables) ([]annotation.Contribution, error) { return nil, u.err }

// claimedExtension describes the directives and attributes a provider claims,
// and the models they declare, without a decoder or a coverage claim.
func claimedExtension(providerID string, claims map[string]providersource.GoClaim) annotation.Extension {
	extension := annotation.Extension{Owner: providerID}
	for _, name := range slices.Sorted(maps.Keys(claims)) {
		owned := claims[name]
		claim := owned.Directive
		var attributes []annotation.Attribute
		for _, attribute := range claim.GetAttributes() {
			attributes = append(attributes, annotation.Attribute{Name: attribute, Value: "string",
				Description: "Attribute of " + name + ", read by provider " + providerID + "."})
		}
		if owned.Attributes {
			// The attributes of the directive the claim inherits reach the
			// provider with its own: an index's type, say. The SDK keeps an
			// inherited list only where both sides listed
			// provider.EntryKeysFeature.
			extension.Attributes = append(extension.Attributes, annotation.DirectiveAttributes{Directive: name, Attributes: attributes, PerFile: true,
				Reads: slices.Clone(claim.GetInherited())})
		} else {
			extension.Directives = append(extension.Directives, goDirective(providerID, name, claim, attributes))
		}
		for _, kind := range claim.GetModels() {
			if !slices.Contains(extension.Kinds, schemaext.Kind(kind)) {
				extension.Kinds = append(extension.Kinds, schemaext.Kind(kind))
			}
		}
	}
	return extension
}

// claimsIndexKinds reports whether an engine claims an index type it reads in
// place of the frontend's common index.
func claimsIndexKinds(engines []*protocol.Engine) bool {
	return slices.ContainsFunc(engines, func(engine *protocol.Engine) bool { return len(engine.GetIndexKinds()) != 0 })
}

// withIndexKinds lets the extension read the index declarations of every type
// an engine claims (provider.IndexKindsFeature), and adds the models their
// fragments declare to its kinds. The SDK keeps the claims only where both
// sides listed the feature.
func withIndexKinds(extension *annotation.Extension, engines []*protocol.Engine) {
	extension.ReadsIndex = ReadsIndex(engines)
	extension.Kinds = WithIndexKindModels(extension.Kinds, engines)
}

// ReadsIndex reports whether an engine claims an index type, for a frontend
// that hands the provider the declarations of the types it claims; nil when
// no engine claims one.
func ReadsIndex(engines []*protocol.Engine) func(indexType string) bool {
	if !claimsIndexKinds(engines) {
		return nil
	}
	return func(indexType string) bool { return IndexKindEngine(engines, indexType) != nil }
}

// WithIndexKindModels adds to kinds the models the engines' index-kind claims
// declare, each once.
func WithIndexKindModels(kinds []schemaext.Kind, engines []*protocol.Engine) []schemaext.Kind {
	for _, engine := range engines {
		for _, claim := range engine.GetIndexKinds() {
			for _, kind := range claim.GetModels() {
				if !slices.Contains(kinds, schemaext.Kind(kind)) {
					kinds = append(kinds, schemaext.Kind(kind))
				}
			}
		}
	}
	return kinds
}

// IndexKindEngine is the engine that claims the index type written, or nil.
func IndexKindEngine(engines []*protocol.Engine, indexType string) *protocol.Engine {
	for _, engine := range engines {
		if provider.IndexKindClaim(engine, indexType) != nil {
			return engine
		}
	}
	return nil
}

// goDirective describes a directive of the provider's own. Its scope says where
// the comment is written and which part of a table the declaration describes:
// a column directive sits on a field beside the field's directive, and an index
// directive beside the index directive it describes.
func goDirective(providerID, name string, claim *protocol.GoSourceDirective, attributes []annotation.Attribute) annotation.Directive {
	directive := annotation.Directive{Name: name, Attributes: attributes,
		Description: "Directive owned by provider " + providerID + ".",
		Scopes:      []annotation.Scope{annotation.ScopeStruct}}
	switch claim.GetScope() {
	case protocol.GoSourceDirective_COLUMN:
		directive.Scopes, directive.Describes = []annotation.Scope{annotation.ScopeField}, annotation.SubjectColumn
	case protocol.GoSourceDirective_INDEX:
		directive.Scopes, directive.Describes = []annotation.Scope{annotation.ScopeStruct, annotation.ScopeField}, annotation.SubjectIndex
	}
	return directive
}

// Annotations constructs the syntax common to a live provider and its
// published description. Callers attach their decoder and coverage policy.
func Annotations(description *protocol.Description, claims map[string]providersource.GoClaim) (annotation.Extension, bool) {
	if len(claims) == 0 && !claimsIndexKinds(description.GetEngines()) {
		return annotation.Extension{}, false
	}
	providerID := description.GetProviderId()
	extension := claimedExtension(providerID, claims)
	withIndexKinds(&extension, description.GetEngines())
	extension.Limits = GoHeaderKinds(description)
	return extension, true
}

// GoHeaderKinds returns the source limit headers supported by the engines.
func GoHeaderKinds(description *protocol.Description) []string {
	var kinds []string
	for _, engine := range description.GetEngines() {
		if !slices.Contains(engine.GetFeatures(), provider.SourceLimitsFeature) {
			continue
		}
		kinds = append(kinds, engine.GetGoHeaderKinds()...)
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

// PublishedLintRules returns the lint rules an engine's description publishes,
// as a runtime lists them: each rule targets the engine. It is the conversion a
// started provider's rules go through, for a caller that reads a description
// recorded from a provider without starting one.
func PublishedLintRules(declared *protocol.Engine) []lintext.Rule {
	severities := map[protocol.LintRule_Severity]lintext.Severity{
		protocol.LintRule_INFO: lintext.Info, protocol.LintRule_WARNING: lintext.Warning, protocol.LintRule_ERROR: lintext.Error,
	}
	rules := make([]lintext.Rule, 0, len(declared.GetLintRules()))
	// Phase D shim: the protocol field is still called `code` and carries the
	// rule's Ptah name until the provider protocol renames it.
	for _, rule := range declared.GetLintRules() {
		rules = append(rules, lintext.Rule{Name: rule.GetCode(), Title: rule.GetTitle(), Severity: severities[rule.GetSeverity()],
			Targets: []string{declared.GetId()}, AppliesToDown: rule.GetAppliesToDown(), Subsumes: slices.Clone(rule.GetSubsumes())})
	}
	return rules
}
