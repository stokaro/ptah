package conformance

// White-box testing required: a feature nobody classified is reported as
// unused although a run uses it, and no report shows that the lists are
// incomplete. The tests hold the lists to the contract's features and to the
// names of the protocol.

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// oneWayWithoutRPC are the features a provider lists without asking the host,
// and that no RPC serves.
var oneWayWithoutRPC = []string{provider.CommonTableIdentityFeature, provider.SequenceStartIsNextValueFeature, provider.VulnerabilityScanFeature,
	provider.VulnerabilityScanNotApplicableFeature}

// Each feature of the contract has exactly one way in which a run sees it.
func TestEveryFeatureIsClassified(t *testing.T) {
	served := make(map[string]bool)
	for _, entry := range probes() {
		served[entry.feature] = true
	}
	for _, feature := range slices.Concat(provider.TwoWayFeatures(), oneWayWithoutRPC) {
		t.Run(feature, func(t *testing.T) {
			c := qt.New(t)
			_, shown := shownFeatures[feature]
			_, written := writtenFeatures[feature]
			_, planned := plannedFeatures[feature]
			_, promised := promisedFeatures[feature]
			ways := slices.DeleteFunc([]bool{served[feature], slices.Contains(namedFeatures, feature), shown, written, planned, promised,
				slices.Contains(describedFeatures, feature), slices.Contains(transportFeatures, feature)}, func(way bool) bool { return !way })
			c.Assert(ways, qt.HasLen, 1)
		})
	}
}

// Every name the lists read is a field or an enum value of the protocol, so a
// misspelled one does not leave its feature unused for good.
func TestShownFeaturesNameTheProtocol(t *testing.T) {
	prefix := protocol.File_protocol_experimental_provider_proto.Package() + "."
	for _, name := range slices.Concat(slices.Collect(maps.Values(shownFeatures))...) {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			found, err := protoregistry.GlobalFiles.FindDescriptorByName(prefix + protoreflect.FullName(name))
			c.Assert(err, qt.IsNil)
			c.Assert(relativeName(found.FullName()), qt.Equals, name)
		})
	}
}

// sourceOf is a request to decode one fragment of a document in format.
func sourceOf(format protocol.SourceDocument_Format, fragment *protocol.SourceFragment) proto.Message {
	return &protocol.DecodeSourceRequest{Documents: []*protocol.SourceDocument{{Format: format, Fragments: []*protocol.SourceFragment{fragment}}}}
}

// numberClaim is a claim that may read a number.
func numberClaim() *protocol.HCLSourceBlock {
	return &protocol.HCLSourceBlock{Attributes: []*protocol.HCLSourceAttribute{{Name: "seconds", Kind: protocol.HCLSourceAttribute_NUMBER}}}
}

// numbered is the content of a fragment that writes one attribute, a number.
func numbered() *protocol.SourceFragment_Value {
	return &protocol.SourceFragment_Value{Value: &protocol.SourceValue{Value: &protocol.SourceValue_Mapping{Mapping: &protocol.SourceMapping{
		Entries: []*protocol.SourceEntry{{Key: "seconds", Value: &protocol.SourceValue{Value: &protocol.SourceValue_Number{Number: "9"}}}}}}}}
}

// covers is a read that found no common object and covers kind as state says.
func covers(kind protocol.CommonObjectSupport_Kind, state protocol.ModelKnowledge_State) proto.Message {
	return &protocol.Schema{CommonObjects: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{{Kind: kind,
		Knowledge: &protocol.ModelKnowledge{State: state}}}}}
}

// A claim names all it may read, and a fragment holds a copy of it. So a
// fragment that leaves that out does not use the feature, and neither does a
// value of the same form that no claim of the feature reads, or a kind a read
// left uninspected.
func TestUsageIgnoresWhatACallOnlyNames(t *testing.T) {
	inherited := []string{"type"}
	for _, test := range []struct {
		name, feature string
		message       proto.Message
	}{
		{"a number the document leaves out", provider.HCLNumbersFeature, sourceOf(protocol.SourceDocument_HCL, &protocol.SourceFragment{HclBlock: numberClaim()})},
		{"a number without a claim", provider.HCLNumbersFeature, sourceOf(protocol.SourceDocument_HCL, &protocol.SourceFragment{Content: numbered()})},
		{"a number in YAML", provider.HCLNumbersFeature, sourceOf(protocol.SourceDocument_YAML, &protocol.SourceFragment{IndexKind: &protocol.SourceIndexKind{}, Content: numbered()})},
		{"an inherited attribute the directive leaves out", provider.EntryKeysFeature, sourceOf(protocol.SourceDocument_GO_ANNOTATIONS,
			&protocol.SourceFragment{GoDirective: &protocol.GoSourceDirective{Inherited: inherited}})},
		{"an inherited attribute the key leaves out", provider.EntryKeysFeature, sourceOf(protocol.SourceDocument_YAML,
			&protocol.SourceFragment{YamlKey: &protocol.YAMLSourceKey{Scope: protocol.YAMLSourceKey_TABLE, Inherited: inherited}})},
		{"the inherited attributes of an index kind", provider.EntryKeysFeature, sourceOf(protocol.SourceDocument_GO_ANNOTATIONS,
			&protocol.SourceFragment{IndexKind: &protocol.SourceIndexKind{}, InheritedAttributes: numbered().Value.GetMapping()})},
		{"role memberships left uninspected", provider.CommonAccessFeature, covers(protocol.CommonObjectSupport_ROLE_MEMBERSHIP, protocol.ModelKnowledge_UNINSPECTED)},
		{"roles alone", provider.CommonAccessFeature, covers(protocol.CommonObjectSupport_ROLE, protocol.ModelKnowledge_COMPLETE)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := &run{usage: newUsage()}

			r.used(&conn{}, "Method", test.message)

			c.Assert(r.usage.uses(test.feature), qt.IsFalse)
		})
	}
}

// The reply of an encoding does not say its format, so the one of the
// request decides what a number in it is.
func TestUsageReadsAReplyInTheFormatOfItsRequest(t *testing.T) {
	reply := &protocol.EncodedSource{Groups: []*protocol.EncodedSourceGroup{{Parts: []*protocol.EncodedSourcePart{{
		Fragment: &protocol.SourceFragment{IndexKind: &protocol.SourceIndexKind{}, Content: numbered()}}}}}}
	for _, test := range []struct {
		format protocol.SourceDocument_Format
		want   bool
	}{
		{format: protocol.SourceDocument_HCL, want: true},
		{format: protocol.SourceDocument_YAML},
	} {
		t.Run(test.format.String(), func(t *testing.T) {
			c := qt.New(t)
			r := &run{usage: newUsage()}

			r.used(&conn{}, "EncodeSource", &protocol.EncodeSourceRequest{Format: test.format}, reply)

			c.Assert(r.usage.uses(provider.HCLNumbersFeature), qt.Equals, test.want)
		})
	}
}

// Each row is a call as a run sends it, and the feature its fields show
// without naming it in target_features. The service of a PlanFeatures call
// shows what its declaration says of the tables it reads.
func TestUsageReadsTheFieldsOfACall(t *testing.T) {
	description := &protocol.Description{Engines: []*protocol.Engine{{Id: "fixture", Planning: []*protocol.ModelPlanning{
		{Id: "tables", OwnsTables: true}, {Id: "objects", Tables: protocol.PlanningTables_PLANNING_TABLES_OUTLINED}}}}}
	fragment := func(fragment *protocol.SourceFragment) proto.Message {
		return &protocol.DecodeSourceRequest{Documents: []*protocol.SourceDocument{{Fragments: []*protocol.SourceFragment{fragment}}}}
	}
	hcl := func(fragment *protocol.SourceFragment) proto.Message {
		return sourceOf(protocol.SourceDocument_HCL, fragment)
	}
	yaml := func(fragment *protocol.SourceFragment) proto.Message {
		return sourceOf(protocol.SourceDocument_YAML, fragment)
	}
	for _, test := range []struct {
		feature string
		message proto.Message
	}{
		{provider.HCLNumbersFeature, hcl(&protocol.SourceFragment{HclBlock: numberClaim(), Content: numbered()})},
		{provider.HCLNumbersFeature, hcl(&protocol.SourceFragment{HclBlock: numberClaim(), Content: &protocol.SourceFragment_Block{
			Block: &protocol.SourceBlock{Attributes: numbered().Value.GetMapping()}}})},
		{provider.HCLNumbersFeature, hcl(&protocol.SourceFragment{HclBlock: numberClaim(), Content: &protocol.SourceFragment_Block{
			Block: &protocol.SourceBlock{Children: []*protocol.SourceBlock{{Attributes: numbered().Value.GetMapping()}}}}})},
		{provider.HCLNumbersFeature, hcl(&protocol.SourceFragment{IndexKind: &protocol.SourceIndexKind{}, Content: numbered()})},
		{provider.EntryKeysFeature, yaml(&protocol.SourceFragment{YamlKey: &protocol.YAMLSourceKey{Scope: protocol.YAMLSourceKey_COLUMN}})},
		{provider.EntryKeysFeature, yaml(&protocol.SourceFragment{YamlKey: &protocol.YAMLSourceKey{Scope: protocol.YAMLSourceKey_TABLE}, InheritedAttributes: numbered().Value.GetMapping()})},
		{provider.EntryKeysFeature, sourceOf(protocol.SourceDocument_GO_ANNOTATIONS, &protocol.SourceFragment{GoDirective: &protocol.GoSourceDirective{},
			InheritedAttributes: numbered().Value.GetMapping()})},
		{provider.EntryKeysFeature, yaml(&protocol.SourceFragment{IndexKind: &protocol.SourceIndexKind{}, Content: numbered()})},
		{provider.CommonAccessFeature, covers(protocol.CommonObjectSupport_ROLE_MEMBERSHIP, protocol.ModelKnowledge_COMPLETE)},
		{provider.CommonAccessFeature, covers(protocol.CommonObjectSupport_OBJECT_OWNER, protocol.ModelKnowledge_COMPLETE)},
		{provider.CommonNamespacesFeature, covers(protocol.CommonObjectSupport_SCHEMA, protocol.ModelKnowledge_COMPLETE)},
		{provider.RenderFileUnitsFeature, &protocol.RenderRequest{Form: protocol.RenderRequest_FILE}},
		{provider.TextUnitsFeature, &protocol.RenderRowWritesRequest{Form: protocol.RenderRequest_TEXT}},
		{provider.TypedArgumentsFeature, &protocol.RunStatementRequest{TypedArguments: []*protocol.StatementArgument{{}}}},
		{provider.StatementTimeoutFeature, &protocol.ExecuteRequest{StatementTimeoutNanoseconds: 1}},
		{provider.AddressBaseFeature, &protocol.OpenRequest{AddressBaseDirectory: "/work"}},
		{provider.LintTransactionOwnerFeature, &protocol.CheckLintRequest{TransactionOwner: protocol.LintTransactionOwner_LINT_TRANSACTION_OWNER_FILE}},
		{provider.SQLTableClausesFeature, fragment(&protocol.SourceFragment{SqlTableClause: &protocol.SQLTableClause{}})},
		{provider.HCLPlatformFeature, fragment(&protocol.SourceFragment{HclBlock: &protocol.HCLSourceBlock{Site: protocol.HCLSourceBlock_TABLE_PLATFORM}})},
		{provider.PlanningStatementStyleFeature, &protocol.PlanFeaturesRequest{Policy: &protocol.PlanningPolicy{StatementStyle: 1}}},
		{provider.ObservedColumnsFeature, &protocol.Schema{TargetFeatures: []string{provider.ObservedColumnsFeature}}},
		{provider.TableOwnershipFeature, &protocol.PlanFeaturesRequest{Engine: "fixture", PlanningId: "tables"}},
		{provider.TableOutlinesFeature, &protocol.PlanFeaturesRequest{Engine: "fixture", PlanningId: "objects"}},
	} {
		t.Run(test.feature, func(t *testing.T) {
			c := qt.New(t)
			r := &run{usage: newUsage()}
			c.Assert(r.usage.uses(test.feature), qt.IsFalse)

			r.used(&conn{description: description}, "Method", test.message)

			c.Assert(r.usage.uses(test.feature), qt.IsTrue)
		})
	}
}
