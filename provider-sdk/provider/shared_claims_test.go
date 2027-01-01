package provider_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// twoEngines is a provider whose two engines declare the same models and the
// same selections, and each a Go directive and an HCL block of its own, as a
// provider of two products of one family does.
func twoEngines() *protocol.Description {
	d := selectionDescription()
	d.Features = append(d.Features, provider.DecodeSourceFeature, provider.HCLSourceFeature)
	first := d.Engines[0]
	first.Features = append(first.Features, provider.HCLSourceFeature)
	first.ValueModels[0].SourceFormats = []protocol.SourceDocument_Format{protocol.SourceDocument_GO_ANNOTATIONS, protocol.SourceDocument_HCL}
	first.GoSourceDirectives = []*protocol.GoSourceDirective{{Scope: protocol.GoSourceDirective_DOCUMENT, Directive: "ptah:first:topic", Selector: "topic",
		Attributes: []string{"name"}, Models: []string{topicKind}}}
	first.HclSource = &protocol.HCLSourceDeclaration{Blocks: []*protocol.HCLSourceBlock{{Site: protocol.HCLSourceBlock_TOP_LEVEL, Type: "first_topic",
		Selector: "topic", Models: []string{topicKind}, Naming: protocol.HCLSourceBlock_SCHEMA_AND_NAME}}}
	second := proto.CloneOf(first)
	second.Id, second.Aliases = "second", nil
	second.GoSourceDirectives[0].Directive = "ptah:second:topic"
	second.HclSource.Blocks[0].Type = "second_topic"
	d.Engines = append(d.Engines, second)
	return d
}

func TestValidateDescriptionSharedClaims_HappyPath(t *testing.T) {
	t.Run("two engines of one family", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(twoEngines(), nil), qt.IsNil)
	})
	t.Run("the kinds a selection keeps in another order", func(t *testing.T) {
		c := qt.New(t)
		d := twoEngines()
		d.Engines[0].ScopeSelections[2].KeepsRequired = []string{poolKind, topicKind}
		d.Engines[1].ScopeSelections[2].KeepsRequired = []string{topicKind, poolKind}
		c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
	})
	t.Run("other rules of an engine that selects nothing", func(t *testing.T) {
		c := qt.New(t)
		d := twoEngines()
		d.Engines[1].ScopeSelections, d.Engines[1].DefaultSchema = nil, "other"
		c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
	})
	t.Run("attributes on a directive of the host", func(t *testing.T) {
		c := qt.New(t)
		d := twoEngines()
		claim := d.Engines[0].GoSourceDirectives[0]
		claim.Directive, claim.Scope = "ptah:schema:index", protocol.GoSourceDirective_INDEX
		c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
	})
}

// Each row breaks a rule that no engine shows by itself, or that a host
// applies to a name of the provider. A host refuses each of them, so the SDK
// does too.
func TestValidateDescriptionSharedClaims_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		want   string
		mutate func(*protocol.Description)
	}{
		{"a provider identity without a namespace", `provider identity "fixture" is not a namespaced path such as example.com/provider`,
			func(d *protocol.Description) { d.ProviderId = "fixture" }},
		{"a provider identity without a domain", `provider identity "acme/fixture" is not a namespaced path such as example.com/provider`,
			func(d *protocol.Description) { d.ProviderId = "acme/fixture" }},
		{"a provider identity with an empty component", `provider identity "example.org//fixture" is not a namespaced path such as example.com/provider`,
			func(d *protocol.Description) { d.ProviderId = "example.org//fixture" }},
		{"a model kind without a domain", `model kind "acme/retention" of engine "fixture" is not a namespaced path such as example.com/provider/model`,
			func(d *protocol.Description) {
				d.Engines[0].ValueModels = append(d.Engines[0].ValueModels, selectionModel("acme/retention", protocol.ValueInput_OBSERVED))
			}},
		{"models without a normalizer", "declared models require value normalization", func(d *protocol.Description) {
			d.Features = []string{provider.ScopeSelectionsFeature}
			for _, engine := range d.Engines {
				engine.Features, engine.GoSourceDirectives, engine.HclSource = []string{provider.ScopeSelectionsFeature}, nil, nil
			}
		}},
		{"two display names of one model", `engines "fixture" and "second" give the OBSERVED model ` + poolKind + ` the display names "pools" and ""`,
			func(d *protocol.Description) { d.Engines[0].ValueModels[3].DisplayName = "pools" }},
		{"one HCL block of two engines", `HCL block "first_topic" at site TOP_LEVEL is claimed by engines "fixture" and "second"; a block has one owner`,
			func(d *protocol.Description) { d.Engines[1].HclSource.Blocks[0].Type = "first_topic" }},
		{"one Go directive of two engines", `Go directive "ptah:first:topic" is claimed by engines "fixture" and "second"; a directive name has one owner`,
			func(d *protocol.Description) { d.Engines[1].GoSourceDirectives[0].Directive = "ptah:first:topic" }},
		{"a claim on a directive of the host at another scope", `Go directive "ptah:schema:field" of engine "second" has scope DOCUMENT, but the attributes of ptah:schema:field belong at scope COLUMN`,
			func(d *protocol.Description) { d.Engines[1].GoSourceDirectives[0].Directive = "ptah:schema:field" }},
		{"a claim on a directive of the host without an attribute", `the claim of engine "second" on Go directive "ptah:schema:table" adds no attribute`,
			func(d *protocol.Description) {
				claim := d.Engines[1].GoSourceDirectives[0]
				claim.Directive, claim.Scope, claim.Attributes = "ptah:schema:table", protocol.GoSourceDirective_TABLE, nil
			}},
		{"a directive of the provider's own that inherits", `Go directive "ptah:second:topic" of engine "second" inherits attributes, which only a claim on ptah:schema:table, ptah:schema:field or ptah:schema:index does`,
			func(d *protocol.Description) {
				d.Features = append(d.Features, provider.EntryKeysFeature)
				d.Engines[1].Features = append(d.Engines[1].Features, provider.EntryKeysFeature)
				d.Engines[1].GoSourceDirectives[0].Inherited = []string{"type"}
			}},
		{"one kind selected with two selector types", `engines "fixture" and "second" declare the selection of ` + topicKind + `, or the names it reads, differently`,
			func(d *protocol.Description) { d.Engines[1].ScopeSelections[0].SelectorType = "stream" }},
		{"one kind selected under two rules of names", `engines "fixture" and "second" declare the selection of ` + topicKind + `, or the names it reads, differently`,
			func(d *protocol.Description) { d.Engines[1].DefaultSchema = "other" }},
		{"one grant object type of two kinds", "grant object type TOPIC names " + topicKind + " and " + poolKind, func(d *protocol.Description) {
			d.Engines[0].ScopeSelections = d.Engines[0].ScopeSelections[:1]
			d.Engines[1].ScopeSelections = d.Engines[1].ScopeSelections[1:2]
			d.Engines[1].ScopeSelections[0].GrantObjectType = "TOPIC"
		}},
		{"a SQL header kind of two words", "invalid or duplicate header kind", func(d *protocol.Description) {
			d.Features = append(d.Features, provider.ReadSQLSchemaFeature)
			d.Engines[1].Features = append(d.Engines[1].Features, provider.ReadSQLSchemaFeature)
			d.Engines[1].SqlSchema = &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_DOCUMENT, HeaderKinds: []string{"row retention"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d := twoEngines()
			test.mutate(d)
			err := provider.ValidateDescription(d, nil)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+regexp.QuoteMeta(test.want))
		})
	}
}
