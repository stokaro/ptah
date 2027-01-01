package conformance

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// A feature shows itself in one of the ways below, and a feature of a service
// by the RPCs that [probes] names for it. TestEveryFeatureIsClassified holds
// the lists to the contract, so a new feature is not reported as unused
// because nobody said how a message shows its use.

// namedFeatures are the features a message uses only when its
// target_features names them.
var namedFeatures = []string{
	provider.ValueContextFeature, provider.ReservedSeedsFeature, provider.UnreadTablesFeature, provider.DeclaredObjectsFeature, provider.IndexRenamesFeature,
	provider.ObservedUniqueConstraintsFeature, provider.DeclaredFacetsFeature, provider.RemovalBlockersFeature, provider.ObservedIndexFacetsFeature,
	provider.IndexNullsOrderFeature, provider.CurrentContextFeature, provider.DeclaredRelationsFeature, provider.ReservedRepeatableRecordFeature,
	provider.ObservedConstraintsFeature, provider.PlanningContextInventoryFeature, provider.SQLUndeclaredFeature, provider.NotDescribedFeature,
	provider.ComparisonCountsFeature, provider.ColumnCollationsFeature, provider.PlanningObjectContextFeature, provider.ObservedPrimaryKeysFeature,
	provider.ObservedIndexesFeature, provider.ViewQueryContextFeature, provider.IndexStorageParametersFeature, provider.RenderOmissionsFeature,
	provider.ObservedColumnsFeature, provider.IndexPredicatesFeature, provider.IndexMethodsFeature, provider.DatabaseKindsFeature, provider.CommonViewFacetsFeature,
}

// shownFeatures are the features a message uses by a field it sets or by an
// enum value it holds, whatever its target_features says. Each is the full
// name without the package of the protocol.
var shownFeatures = map[string][]string{
	provider.TextUnitsFeature:              {"RenderRequest.TEXT"},
	provider.RenderFileUnitsFeature:        {"RenderRequest.FILE"},
	provider.CommonNamespacesFeature:       {"ObservedCommonObjects.namespaces", "CommonObjectChange.create_schema", "CommonObjectChange.drop_schema"},
	provider.CommonAccessFeature:           {"ObservedCommonObjects.object_owners", "ObservedCommonObjects.memberships"},
	provider.RoleScopeReasonsFeature:       {"ObservedCommonObjects.roles_out_of_scope_reason"},
	provider.ViewCheckOptionsFeature:       {"SQLView.check_option"},
	provider.PasswordInputsFeature:         {"RoleCreation.password_input", "RoleAlteration.password_input"},
	provider.SQLRolePasswordsFeature:       {"SQLRole.password"},
	provider.SQLFacetsFeature:              {"SQLSchema.facets"},
	provider.SchemaSubtreeCoverageFeature:  {"ModelNamespace.schema_subtree", "ComparisonNamespace.schema_subtree"},
	provider.TableGrantsFeature:            {"PlanningTable.current_grants"},
	provider.PlanningPolicyFeature:         {"PlanFeaturesRequest.policy", "RequestedChange.written", "ComparedModels.resolved_requests"},
	provider.PlanningStatementStyleFeature: {"PlanningPolicy.statement_style"},
	provider.PlanningLifecycleFeature:      {"PlanningOperation.LIFECYCLE"},
	provider.SQLStatementsFeature:          {"SourceFragment.sql_statement"},
	provider.SQLTableClausesFeature:        {"SourceFragment.sql_table_clause"},
	provider.IndexKindsFeature:             {"SourceFragment.index_kind"},
	provider.HCLSourceFeature:              {"SourceFragment.hcl_block"},
	provider.HCLPlatformFeature:            {"HCLSourceBlock.TABLE_PLATFORM"},
	provider.HCLNumbersFeature:             {"HCLSourceAttribute.NUMBER"},
	provider.EntryKeysFeature:              {"YAMLSourceKey.COLUMN", "YAMLSourceKey.INDEX", "YAMLSourceKey.inherited", "GoSourceDirective.inherited"},
	provider.SourceLimitsFeature:           {"SourceDocument.limits", "EncodedSource.limits"},
	provider.EncodeGroupsFeature:           {"EncodedSource.groups"},
	provider.GoPlacementsFeature:           {"EncodedFragment.GO_AFTER_SCHEMAS", "EncodedFragment.GO_AFTER_VIEWS", "EncodedFragment.GO_AFTER_PRIVILEGES"},
	provider.LintTransactionOwnerFeature:   {"CheckLintRequest.transaction_owner"},
	provider.LintStatementFactsFeature:     {"LINT_FACT_STATEMENT_KIND", "LINT_FACT_MISSING_PRIMARY_KEY", "LINT_FACT_REQUIRED_CAPABILITY"},
	provider.TypedArgumentsFeature:         {"RunStatementRequest.typed_arguments"},
	provider.StatementTimeoutFeature:       {"ExecuteRequest.statement_timeout_nanoseconds"},
	provider.AddressBaseFeature:            {"OpenRequest.address_base_directory", "DatabaseContextRequest.address_base_directory", "ProvisionDevRequest.address_base_directory"},
	provider.ReplayTrustFeature:            {"OpenRequest.trusted_sql", "ReplayScope.trusted_sql"},
	provider.DevRealmsFeature:              {"ProvisionDevRequest.address"},
	// A reason reaches the run as a status detail too; see [run.reasonUsed].
	provider.ErrorReasonsFeature: {"Execution.diagnostic", "TransactionResult.diagnostic", "LockResult.diagnostic"},
}

// plannedFeatures say how a planning service reads a table or what it plans.
// A PlanFeatures call uses each where the service it names declares it, and no
// field of the call says so.
var plannedFeatures = map[string]func(*protocol.ModelPlanning) bool{
	provider.TableOwnershipFeature: (*protocol.ModelPlanning).GetOwnsTables,
	provider.TableOutlinesFeature: func(service *protocol.ModelPlanning) bool {
		return service.GetTables() == protocol.PlanningTables_PLANNING_TABLES_OUTLINED
	},
}

// describedFeatures add to the description alone. The checks of the
// description are all there is to them.
var describedFeatures = []string{
	provider.QueryDialectFeature, provider.QueryLexicalFeature, provider.QueryLexicalDollarsFeature, provider.QueryLexicalIdentifierEscapesFeature,
	provider.SecurityAdvisorySnapshotFeature, provider.SQLStatementFactsFeature, provider.RoundingFeature, provider.RoundingReadingsFeature,
	provider.ConnectionCapabilitySourceFeature, provider.OmissionCountsFeature, provider.DefaultCapabilitiesFeature, provider.ModelPredecessorsFeature,
	provider.OwnPredecessorsFeature, provider.LinkedReleaseLinesFeature, provider.EnumColumnsFeature, provider.ScopeSelectionsFeature,
}

// promisedFeatures say something about the engine that no message shows, so
// no run can tell whether it holds. The RPC of a feature, where it has one, is
// the one that would rely on it.
var promisedFeatures = map[string]string{
	provider.CommonTableIdentityFeature:            "",
	provider.SequenceStartIsNextValueFeature:       "",
	provider.VulnerabilityScanFeature:              "",
	provider.VulnerabilityScanNotApplicableFeature: "",
	provider.PrimaryKeyChangesFeature:              "PlanFeatures",
	provider.ConstraintChangesFeature:              "PlanFeatures",
}

// transportFeatures change how messages travel and not what a service does.
// The suite negotiates them on every connection, and resolves what they share
// in each reply.
var transportFeatures = []string{provider.LargeMessagesFeature, provider.SharedCoverageFeature, provider.ModelReferencesFeature}

// usage is what the calls of a run put to use: the RPCs, the features that
// messages name, and the fields and enum values they set, by full name without
// the package.
type usage struct {
	methods, features, shown map[string]bool
}

func newUsage() usage {
	return usage{methods: make(map[string]bool), features: make(map[string]bool), shown: make(map[string]bool)}
}

// used records a call of the run with its request and its reply. The probes
// of every RPC and the calls that name an unknown session are not recorded,
// because a provider refuses them before its service does anything.
func (r *run) used(c *conn, method string, messages ...proto.Message) {
	found := newUsage()
	found.methods[method] = true
	for _, message := range messages {
		found.read(message.ProtoReflect())
		if planned, isPlan := message.(*protocol.PlanFeaturesRequest); isPlan {
			found.plan(c.description, planned)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.usage.add(found)
}

func (u usage) add(other usage) {
	for _, pair := range [][2]map[string]bool{{u.methods, other.methods}, {u.features, other.features}, {u.shown, other.shown}} {
		for name := range pair[1] {
			pair[0][name] = true
		}
	}
}

// read records the features message names in a target_features, and each
// field and enum value set in it or below it.
func (u usage) read(message protoreflect.Message) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		u.shown[relativeName(field.FullName())] = true
		switch {
		case field.IsMap():
			value.Map().Range(func(_ protoreflect.MapKey, entry protoreflect.Value) bool {
				u.element(field.MapValue(), entry)
				return true
			})
		case field.IsList():
			for i := range value.List().Len() {
				element := value.List().Get(i)
				if field.Name() == "target_features" {
					u.features[element.String()] = true
				}
				u.element(field, element)
			}
		default:
			u.element(field, value)
		}
		return true
	})
}

func (u usage) element(field protoreflect.FieldDescriptor, value protoreflect.Value) {
	if field.Message() != nil {
		u.read(value.Message())
	}
	if field.Enum() != nil {
		if known := field.Enum().Values().ByNumber(value.Enum()); known != nil {
			u.shown[relativeName(known.FullName())] = true
		}
	}
}

// relativeName is a name of the protocol without its package.
func relativeName(name protoreflect.FullName) string {
	return strings.TrimPrefix(string(name), string(protocol.File_protocol_experimental_provider_proto.Package())+".")
}

// plan records the planned features of the service a call names.
func (u usage) plan(description *protocol.Description, request *protocol.PlanFeaturesRequest) {
	for _, engine := range description.GetEngines() {
		if engine.GetId() != request.GetEngine() {
			continue
		}
		for _, service := range engine.GetPlanning() {
			for feature, declares := range plannedFeatures {
				if service.GetId() == request.GetPlanningId() && declares(service) {
					u.features[feature] = true
				}
			}
		}
	}
}

// uses reports whether a call used feature, which no RPC serves.
func (u usage) uses(feature string) bool {
	return u.features[feature] || slices.ContainsFunc(shownFeatures[feature], func(name string) bool { return u.shown[name] })
}

// unexercised names the features the provider offers that the run did not put
// to use. An empty request reaches every RPC, and every answer to it but
// Unimplemented passes, so without this check a service that does nothing
// looks like one the suite checked. It fails no provider: what a run
// exercises is the configuration's choice. What no run can tell is the detail
// of a check that passes.
func (r *run) unexercised() {
	r.mu.Lock()
	calls := newUsage()
	calls.add(r.usage)
	r.mu.Unlock()
	served := make(map[string][]string)
	for _, entry := range probes() {
		if entry.feature != "" {
			served[entry.feature] = append(served[entry.feature], entry.method)
		}
	}
	var left, unused, untold []string
	offered := append(slices.Clone(r.full.GetFeatures()), engineFeatures(r.full)...)
	slices.Sort(offered)
	for _, feature := range slices.Compact(offered) {
		serving, hasRPC := served[feature]
		relies, promised := promisedFeatures[feature]
		switch {
		case hasRPC:
			silent := slices.DeleteFunc(slices.Clone(serving), func(method string) bool { return calls.methods[method] })
			if len(silent) != 0 {
				left = append(left, fmt.Sprintf("%s: %s received no request but an empty one", feature, strings.Join(silent, ", ")))
			}
		case promised && (relies == "" || calls.methods[relies]):
			untold = append(untold, feature)
		case slices.Contains(describedFeatures, feature), slices.Contains(transportFeatures, feature), calls.uses(feature):
		default:
			unused = append(unused, feature)
		}
	}
	if len(unused) != 0 {
		left = append(left, "no request or reply used "+strings.Join(unused, ", ")+"; only the description and its negotiation were checked")
	}
	outcome := NotApplicable
	if len(left) == 0 {
		outcome = Passed
	}
	if len(untold) != 0 {
		left = append(left, "no message shows whether the engine does what "+strings.Join(untold, ", ")+" says")
	}
	r.add(checkExercised, outcome, joinFailures(left))
}
