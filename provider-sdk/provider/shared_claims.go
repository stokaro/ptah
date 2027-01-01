package provider

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// validateSharedClaims checks what no engine shows by itself: the provider's
// identity, and what its engines say of one another's models, source claims
// and scope selections. A host keeps one registry for all engines of a
// provider, so each name in it has one owner and one meaning.
func validateSharedClaims(description *protocol.Description) error {
	if !namespacedPath(description.GetProviderId()) {
		return fmt.Errorf("%w: provider identity %q is not a namespaced path such as example.com/provider", ErrProtocol, description.GetProviderId())
	}
	for _, check := range []func(*protocol.Description) error{validateSharedModels, validateSharedDirectives, validateSharedBlocks, validateSharedSelections} {
		if err := check(description); err != nil {
			return err
		}
	}
	return nil
}

// namespacedPath reports whether name is a path of two or more components,
// the first with a dot in it and none of them empty, a dot or two, or with
// white space, a control character or a backslash.
func namespacedPath(name string) bool {
	parts := strings.Split(name, "/")
	if len(parts) < 2 || !strings.Contains(parts[0], ".") {
		return false
	}
	return !slices.ContainsFunc(parts, func(part string) bool {
		return part == "" || part == "." || part == ".." ||
			strings.ContainsFunc(part, func(r rune) bool { return r == '\\' || unicode.IsSpace(r) || unicode.IsControl(r) })
	})
}

// validateSharedModels requires a namespaced kind of every model, one display
// name of a model that several engines declare, and the service that
// normalizes the values of the models.
func validateSharedModels(description *protocol.Description) error {
	type key struct {
		kind           string
		representation protocol.ValueInput_Representation
	}
	type declaration struct{ engine, displayName string }
	declared := make(map[key]declaration)
	for _, engine := range description.GetEngines() {
		for _, model := range engine.GetValueModels() {
			if !namespacedPath(model.GetKind()) {
				return fmt.Errorf("%w: model kind %q of engine %q is not a namespaced path such as example.com/provider/model", ErrProtocol, model.GetKind(), engine.GetId())
			}
			name := key{model.GetKind(), model.GetRepresentation()}
			first, known := declared[name]
			if known && first.displayName != model.GetDisplayName() {
				return fmt.Errorf("%w: engines %q and %q give the %s model %s the display names %q and %q", ErrProtocol, first.engine, engine.GetId(),
					model.GetRepresentation(), model.GetKind(), first.displayName, model.GetDisplayName())
			}
			if !known {
				declared[name] = declaration{engine.GetId(), model.GetDisplayName()}
			}
		}
	}
	if len(declared) != 0 && !slices.Contains(description.GetFeatures(), NormalizeValuesFeature) {
		return fmt.Errorf("%w: declared models require value normalization", ErrProtocol)
	}
	return nil
}

// extendedDirectives are the directives of a Go source whose declarations
// take attributes of a provider, with the scope such a claim has.
var extendedDirectives = map[string]protocol.GoSourceDirective_Scope{
	"ptah:schema:table": protocol.GoSourceDirective_TABLE,
	"ptah:schema:field": protocol.GoSourceDirective_COLUMN,
	"ptah:schema:index": protocol.GoSourceDirective_INDEX,
}

// validateSharedDirectives gives each Go directive one engine, since a host
// picks the engine by the name a comment carries, and holds a claim on a
// directive of the host to its scope and to at least one attribute. Only such
// a claim has attributes to inherit.
func validateSharedDirectives(description *protocol.Description) error {
	owners := make(map[string]string)
	for _, engine := range description.GetEngines() {
		for _, claim := range engine.GetGoSourceDirectives() {
			name := claim.GetDirective()
			if owner, taken := owners[name]; taken {
				return fmt.Errorf("%w: Go directive %q is claimed by engines %q and %q; a directive name has one owner", ErrProtocol, name, owner, engine.GetId())
			}
			owners[name] = engine.GetId()
			scope, extends := extendedDirectives[name]
			switch {
			case extends && claim.GetScope() != scope:
				return fmt.Errorf("%w: Go directive %q of engine %q has scope %s, but the attributes of %s belong at scope %s", ErrProtocol, name, engine.GetId(),
					claim.GetScope(), name, scope)
			case extends && len(claim.GetAttributes()) == 0:
				return fmt.Errorf("%w: the claim of engine %q on Go directive %q adds no attribute", ErrProtocol, engine.GetId(), name)
			case !extends && len(claim.GetInherited()) != 0:
				return fmt.Errorf("%w: Go directive %q of engine %q inherits attributes, which only a claim on ptah:schema:table, ptah:schema:field or ptah:schema:index does",
					ErrProtocol, name, engine.GetId())
			}
		}
	}
	return nil
}

// validateSharedBlocks gives each HCL block of a site one engine, since a host
// picks the engine by the block a document writes.
func validateSharedBlocks(description *protocol.Description) error {
	type key struct {
		site protocol.HCLSourceBlock_Site
		name string
	}
	owners := make(map[key]string)
	for _, engine := range description.GetEngines() {
		for _, block := range engine.GetHclSource().GetBlocks() {
			claimed := key{block.GetSite(), block.GetType()}
			if owner, taken := owners[claimed]; taken {
				return fmt.Errorf("%w: HCL block %q at site %s is claimed by engines %q and %q; a block has one owner", ErrProtocol, block.GetType(), block.GetSite(),
					owner, engine.GetId())
			}
			owners[claimed] = engine.GetId()
		}
	}
	return nil
}

// validateSharedSelections requires engines that select one kind to declare it
// alike and to read names by the same rules, and gives a grant object type one
// kind: a scope reads a kind one way whichever engine holds it.
func validateSharedSelections(description *protocol.Description) error {
	type selected struct {
		engine    *protocol.Engine
		selection *protocol.ScopeSelection
	}
	kinds := make(map[string]selected)
	grants := make(map[string]string)
	for _, engine := range description.GetEngines() {
		for _, selection := range engine.GetScopeSelections() {
			kind := selection.GetKind()
			if known, seen := kinds[kind]; seen {
				if !sameScopeSelection(known.selection, selection) || !proto.Equal(known.engine.GetIdentifiers(), engine.GetIdentifiers()) ||
					known.engine.GetDefaultSchema() != engine.GetDefaultSchema() {
					return scopeSelectionError(fmt.Sprintf("engines %q and %q declare the selection of %s, or the names it reads, differently", known.engine.GetId(), engine.GetId(), kind))
				}
				continue
			}
			kinds[kind] = selected{engine, selection}
			if grant := selection.GetGrantObjectType(); grant != "" {
				if owner, taken := grants[grant]; taken {
					return scopeSelectionError(fmt.Sprintf("grant object type %s names %s and %s", grant, owner, kind))
				}
				grants[grant] = kind
			}
		}
	}
	return nil
}

// sameScopeSelection compares two selections of one kind. The order of the
// kinds a selection keeps says nothing.
func sameScopeSelection(a, b *protocol.ScopeSelection) bool {
	return a.GetSelectorType() == b.GetSelectorType() && a.GetNaming() == b.GetNaming() && a.GetRelation() == b.GetRelation() &&
		a.GetGrantObjectType() == b.GetGrantObjectType() &&
		slices.Equal(slices.Sorted(slices.Values(a.GetKeepsRequired())), slices.Sorted(slices.Values(b.GetKeepsRequired())))
}
