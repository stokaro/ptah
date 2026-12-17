package provider

import (
	"fmt"
	"slices"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// HCLNumbersFeature enables the NUMBER kind of an HCL attribute: the host
// sends the attribute's evaluated value as SourceValue.number, the exact
// decimal text of the HCL number. It is a two-way feature. A provider lists
// it beside HCLSourceFeature, and so does each engine whose HCL claims hold
// such an attribute. Without it negotiated, the description a host receives
// holds no claim with a NUMBER attribute. Contract 26.8.
const HCLNumbersFeature = "source.hcl-numbers"

// validateHCLNumbersFeatures checks what the feature requires of the
// provider: HCL claims.
func validateHCLNumbersFeatures(features []string) error {
	if slices.Contains(features, HCLNumbersFeature) && !slices.Contains(features, HCLSourceFeature) {
		return fmt.Errorf("%w: %s requires %s", ErrProtocol, HCLNumbersFeature, HCLSourceFeature)
	}
	return nil
}

// validateHCLNumbersEngine checks an engine's numbers: the feature needs the
// provider's and the engine's HCL claims, and a NUMBER attribute needs the
// engine's feature.
func validateHCLNumbersEngine(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), HCLNumbersFeature)
	if listed && (!slices.Contains(description.GetFeatures(), HCLNumbersFeature) || !slices.Contains(engine.GetFeatures(), HCLSourceFeature)) {
		return sourceError("HCL numbers need the provider's " + HCLNumbersFeature + " and the engine's " + HCLSourceFeature)
	}
	if !listed && slices.ContainsFunc(engine.GetHclSource().GetBlocks(), hclNumberClaim) {
		return sourceError("an HCL NUMBER attribute needs the engine's " + HCLNumbersFeature)
	}
	return nil
}

// hclNumberClaim reports whether a claim holds a NUMBER attribute, on its
// block or on one of its children.
func hclNumberClaim(block *protocol.HCLSourceBlock) bool {
	if slices.ContainsFunc(block.GetAttributes(), hclNumber) {
		return true
	}
	return slices.ContainsFunc(block.GetChildren(), func(child *protocol.HCLSourceChild) bool {
		return slices.ContainsFunc(child.GetAttributes(), hclNumber)
	})
}

func hclNumber(attribute *protocol.HCLSourceAttribute) bool {
	return attribute.GetKind() == protocol.HCLSourceAttribute_NUMBER
}

// negotiateHCLNumbers removes the claims that hold a NUMBER attribute unless
// the host lists HCLNumbersFeature, and HCL from the source formats of a
// model they named that no claim left names, except a claim of a table's
// platform group, which never makes a model's HCL its own. A host that does
// not read numbers then reads no HCL of those models, rather than reading
// their blocks without the numbers.
func negotiateHCLNumbers(engine *protocol.Engine, hostFeatures []string) {
	declaration := engine.GetHclSource()
	if declaration == nil || slices.Contains(hostFeatures, HCLNumbersFeature) {
		return
	}
	var removed []string
	declaration.Blocks = slices.DeleteFunc(declaration.Blocks, func(block *protocol.HCLSourceBlock) bool {
		if !hclNumberClaim(block) {
			return false
		}
		removed = append(removed, block.GetModels()...)
		return true
	})
	for _, model := range engine.GetValueModels() {
		if !slices.Contains(removed, model.GetKind()) || slices.ContainsFunc(declaration.GetBlocks(), func(block *protocol.HCLSourceBlock) bool {
			return block.GetSite() != protocol.HCLSourceBlock_TABLE_PLATFORM && slices.Contains(block.GetModels(), model.GetKind())
		}) {
			continue
		}
		model.SourceFormats = slices.DeleteFunc(model.SourceFormats, func(format protocol.SourceDocument_Format) bool {
			return format == protocol.SourceDocument_HCL
		})
	}
}

// hclNumberValues requires the value of each NUMBER attribute a mapping holds
// to be a number. The host reads a null as an absent attribute and sends no
// entry for it.
func hclNumberValues(mapping *protocol.SourceMapping, attributes []*protocol.HCLSourceAttribute) error {
	for _, entry := range mapping.GetEntries() {
		index := slices.IndexFunc(attributes, func(attribute *protocol.HCLSourceAttribute) bool { return attribute.GetName() == entry.GetKey() })
		if index >= 0 && hclNumber(attributes[index]) && entry.GetValue().GetNumber() == "" {
			return sourceError("an HCL NUMBER attribute carries a number")
		}
	}
	return nil
}
