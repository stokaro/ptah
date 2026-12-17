package provider_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func numberEntry(key, value string) *protocol.SourceEntry {
	return &protocol.SourceEntry{Key: key, KeySpan: sourceSpan(), Value: &protocol.SourceValue{Span: sourceSpan(), Value: &protocol.SourceValue_Number{Number: value}}}
}

// hclNumbersExchange is hclExchange with the retention block's seconds read
// as a number, and the feature listed by the provider and the engine.
func hclNumbersExchange() (*protocol.Description, *protocol.DecodeSourceRequest, *protocol.DecodedSource) {
	d, request, result := hclExchange()
	d.Features = append(d.Features, provider.HCLNumbersFeature)
	engine := d.Engines[0]
	engine.Features = append(engine.Features, provider.HCLNumbersFeature)
	claim := engine.HclSource.Blocks[0]
	claim.Attributes[0].Kind = protocol.HCLSourceAttribute_NUMBER
	fragment := request.Documents[0].Fragments[0]
	fragment.HclBlock = proto.CloneOf(claim)
	fragment.GetBlock().Attributes.Entries[0] = numberEntry("seconds", "60")
	return d, request, result
}

// numberChild reads the tier child's after as a number too.
func numberChild(d *protocol.Description, request *protocol.DecodeSourceRequest, after *protocol.SourceEntry) {
	claim := d.Engines[0].HclSource.Blocks[0]
	claim.Children[0].Attributes[0].Kind = protocol.HCLSourceAttribute_NUMBER
	fragment := request.Documents[0].Fragments[0]
	fragment.HclBlock = proto.CloneOf(claim)
	fragment.GetBlock().Children[0].Attributes.Entries[0] = after
}

// numberIndexKind reads the index declaration's partitions as a number, and
// sends the index as an index-kind fragment of a claimed "tree" type, which
// reads the attribute through the INDEX_ATTRIBUTES claim.
func numberIndexKind(d *protocol.Description, request *protocol.DecodeSourceRequest, partitions *protocol.SourceEntry) {
	d.Features = append(d.Features, provider.IndexKindsFeature)
	engine := d.Engines[0]
	engine.Features = append(engine.Features, provider.IndexKindsFeature)
	engine.HclSource.Blocks[1].Attributes[0].Kind = protocol.HCLSourceAttribute_NUMBER
	claim := &protocol.SourceIndexKind{Types: []string{"tree"}, Selector: "tree", Models: []string{engine.ValueModels[0].Kind}}
	engine.IndexKinds = []*protocol.SourceIndexKind{claim}
	fragment := request.Documents[0].Fragments[1]
	fragment.Selector, fragment.HclBlock, fragment.IndexKind = "tree", nil, proto.CloneOf(claim)
	fragment.InheritedAttributes = &protocol.SourceMapping{Entries: []*protocol.SourceEntry{textEntry("type", "tree"),
		{Key: "columns", KeySpan: sourceSpan(), Value: textSequence("name")}}}
	fragment.GetValue().GetMapping().Entries = []*protocol.SourceEntry{partitions}
}

// A NUMBER attribute carries the exact text of any JSON number, on a block,
// on its child and on an index-kind fragment.
func TestHCLNumbers_HappyPath(t *testing.T) {
	for _, number := range []string{"0", "-3", "0.5", "1e+21", "12345678901234567890.123456789"} {
		t.Run(number, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := hclNumbersExchange()
			numberChild(d, request, numberEntry("after", number))
			numberIndexKind(d, request, numberEntry("partitions", number))
			request.Documents[0].Fragments[0].GetBlock().Attributes.Entries[0] = numberEntry("seconds", number)

			c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
			c.Assert(provider.ValidateSourceRequest(d, request), qt.IsNil)
			c.Assert(provider.ValidateDecodedSource(d, request, result), qt.IsNil)
		})
	}
}

func TestHCLNumberDeclarations_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		want   string
		mutate func(*protocol.Description)
	}{
		{"a NUMBER attribute without the engine's feature", "an HCL NUMBER attribute needs the engine's source.hcl-numbers", func(d *protocol.Description) {
			d.Engines[0].Features = d.Engines[0].Features[:len(d.Engines[0].Features)-1]
		}},
		{"a NUMBER child attribute without the engine's feature", "an HCL NUMBER attribute needs the engine's source.hcl-numbers", func(d *protocol.Description) {
			d.Engines[0].Features = d.Engines[0].Features[:len(d.Engines[0].Features)-1]
			d.Engines[0].HclSource.Blocks[0].Attributes[0].Kind = protocol.HCLSourceAttribute_TEXT
			d.Engines[0].HclSource.Blocks[0].Children[0].Attributes[0].Kind = protocol.HCLSourceAttribute_NUMBER
		}},
		{"the engine's feature without the provider's", "HCL numbers need the provider's source.hcl-numbers and the engine's source.hcl", func(d *protocol.Description) {
			d.Features = d.Features[:len(d.Features)-1]
		}},
		{"the engine's feature without its HCL claims", "HCL numbers need the provider's source.hcl-numbers and the engine's source.hcl", func(d *protocol.Description) {
			d.Engines[0].Features = []string{provider.HCLNumbersFeature}
			d.Engines[0].HclSource = nil
			d.Engines[0].ValueModels[0].SourceFormats = nil
		}},
		{"the provider's feature without its HCL claims", "source.hcl-numbers requires source.hcl", func(d *protocol.Description) {
			*d = *description()
			d.Features = append(d.Features, provider.HCLNumbersFeature)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, _, _ := hclNumbersExchange()
			test.mutate(d)

			err := provider.ValidateDescription(d, nil)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+regexp.QuoteMeta(test.want))
		})
	}
}

// The host sends a number for a NUMBER attribute and no entry for a null, so
// every other value is refused, on a block, on its child and on an
// index-kind fragment.
func TestHCLNumberFragments_FailurePath(t *testing.T) {
	null := &protocol.SourceEntry{Key: "seconds", KeySpan: sourceSpan(), Value: &protocol.SourceValue{Span: sourceSpan(), Value: &protocol.SourceValue_Null{Null: &protocol.Empty{}}}}
	for _, test := range []struct {
		name       string
		seconds    *protocol.SourceEntry
		after      *protocol.SourceEntry
		partitions *protocol.SourceEntry
	}{
		{"text", textEntry("seconds", "60"), numberEntry("after", "1"), numberEntry("partitions", "4")},
		{"a null", null, numberEntry("after", "1"), numberEntry("partitions", "4")},
		{"a boolean", &protocol.SourceEntry{Key: "seconds", KeySpan: sourceSpan(), Value: &protocol.SourceValue{Span: sourceSpan(), Value: &protocol.SourceValue_Boolean{Boolean: true}}},
			numberEntry("after", "1"), numberEntry("partitions", "4")},
		{"text on a child", numberEntry("seconds", "60"), textEntry("after", "1"), numberEntry("partitions", "4")},
		{"text on an index-kind fragment", numberEntry("seconds", "60"), numberEntry("after", "1"), textEntry("partitions", "4")},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, _ := hclNumbersExchange()
			numberChild(d, request, test.after)
			numberIndexKind(d, request, test.partitions)
			request.Documents[0].Fragments[0].GetBlock().Attributes.Entries[0] = test.seconds

			err := provider.ValidateSourceRequest(d, request)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*an HCL NUMBER attribute carries a number")
		})
	}
}

// A host that does not list the feature receives no claim with a NUMBER
// attribute. A model another claim still names keeps HCL among its source
// formats; the fragment of the removed claim is then refused.
func TestHCLNumbersAreTwoWay_KeepsAModelAnotherClaimNames(t *testing.T) {
	c := qt.New(t)
	d, request, _ := hclNumbersExchange()
	without := []string{provider.HCLSourceFeature, provider.DecodeSourceFeature}

	unlisted := provider.NegotiatedDescription(d, without)
	listed := provider.NegotiatedDescription(d, append(without, provider.HCLNumbersFeature))

	c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.HCLNumbersFeature)
	c.Assert(provider.ValidateDescription(unlisted, nil), qt.IsNil)
	c.Assert(unlisted.Features, qt.Not(qt.Contains), provider.HCLNumbersFeature)
	c.Assert(unlisted.Engines[0].Features, qt.Not(qt.Contains), provider.HCLNumbersFeature)
	c.Assert(unlisted.Engines[0].HclSource.Blocks, qt.HasLen, 1)
	c.Assert(unlisted.Engines[0].HclSource.Blocks[0].Site, qt.Equals, protocol.HCLSourceBlock_INDEX_ATTRIBUTES)
	c.Assert(unlisted.Engines[0].ValueModels[0].SourceFormats, qt.DeepEquals, []protocol.SourceDocument_Format{protocol.SourceDocument_HCL})
	c.Assert(provider.ValidateSourceRequest(unlisted, request), qt.ErrorMatches, `.*HCL fragment changed its negotiated block claim`)
	c.Assert(provider.ValidateDescription(listed, nil), qt.IsNil)
	c.Assert(listed.Engines[0].HclSource.Blocks, qt.HasLen, 2)
	c.Assert(provider.ValidateSourceRequest(listed, request), qt.IsNil)
}

// A model whose every HCL claim holds a NUMBER attribute drops HCL from its
// source formats under a host that does not list the feature, so the
// description stays one the SDK accepts.
func TestHCLNumbersAreTwoWay_DropsHCLFromAModelNoClaimNames(t *testing.T) {
	c := qt.New(t)
	d, _, _ := hclNumbersExchange()
	d.Engines[0].HclSource.Blocks[1].Attributes[0].Kind = protocol.HCLSourceAttribute_NUMBER

	unlisted := provider.NegotiatedDescription(d, []string{provider.HCLSourceFeature, provider.DecodeSourceFeature})

	c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
	c.Assert(provider.ValidateDescription(unlisted, nil), qt.IsNil)
	c.Assert(unlisted.Engines[0].HclSource.Blocks, qt.HasLen, 0)
	c.Assert(unlisted.Engines[0].ValueModels[0].SourceFormats, qt.HasLen, 0)
	c.Assert(d.Engines[0].ValueModels[0].SourceFormats, qt.DeepEquals, []protocol.SourceDocument_Format{protocol.SourceDocument_HCL})
}

// HCL numbers extend HCL claims, so a host that lists the feature without
// source.hcl negotiates neither, and receives a description the SDK accepts.
func TestHCLNumbersNeedTheHostsHCLClaims(t *testing.T) {
	c := qt.New(t)
	d, _, _ := hclNumbersExchange()

	negotiated := provider.NegotiatedDescription(d, []string{provider.DecodeSourceFeature, provider.HCLNumbersFeature})

	c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	c.Assert(negotiated.Features, qt.Not(qt.Contains), provider.HCLNumbersFeature)
	c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.HCLNumbersFeature)
	c.Assert(negotiated.Engines[0].HclSource, qt.IsNil)
}
