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
			_, planned := plannedFeatures[feature]
			_, promised := promisedFeatures[feature]
			ways := slices.DeleteFunc([]bool{served[feature], slices.Contains(namedFeatures, feature), shown, planned, promised,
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

// Each row is a call as a run sends it, and the feature its fields show
// without naming it in target_features. The service of a PlanFeatures call
// shows what its declaration says of the tables it reads.
func TestUsageReadsTheFieldsOfACall(t *testing.T) {
	description := &protocol.Description{Engines: []*protocol.Engine{{Id: "fixture", Planning: []*protocol.ModelPlanning{
		{Id: "tables", OwnsTables: true}, {Id: "objects", Tables: protocol.PlanningTables_PLANNING_TABLES_OUTLINED}}}}}
	fragment := func(fragment *protocol.SourceFragment) proto.Message {
		return &protocol.DecodeSourceRequest{Documents: []*protocol.SourceDocument{{Fragments: []*protocol.SourceFragment{fragment}}}}
	}
	for _, test := range []struct {
		feature string
		message proto.Message
	}{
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
