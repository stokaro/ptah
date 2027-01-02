// Package providerhost adapts explicitly trusted subprocess providers to the
// application pipeline. It owns processes, not comparison or migration policy.
package providerhost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/internal/providercatalog"
	"ptah.run/internal/providersource"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	providerruntime "ptah.run/provider-sdk/runtime"
)

// startupFailure names a startup that ran out of time. The SDK reports the end
// of its startup context as a bare deadline, and its launcher can give up at
// the same moment as an unspecified startup failure; a caller whose own context
// ended gets the error unchanged, because the time was the caller's, not the
// provider's.
func startupFailure(ctx context.Context, spec Spec, elapsed time.Duration, err error) error {
	timedOut := errors.Is(err, context.DeadlineExceeded) ||
		(errors.Is(err, providerruntime.ErrStartup) && elapsed >= startupLimit(ctx))
	if ctx.Err() != nil || !timedOut {
		return err
	}
	return startupTimeoutError(fmt.Sprintf("provider %s (%s) did not finish its handshake within %s; it ran for %s. "+
		"The first start of a new executable can take longer while the system checks it, so run the command again, "+
		"and if it fails again, check the executable with `ptah providers check`",
		spec.ProviderID, spec.Executable, startupLimit(ctx), elapsed.Round(100*time.Millisecond)))
}

// startupTimeoutError is the sentence [startupFailure] writes. It matches
// [ErrStartupTimeout] and [context.DeadlineExceeded] without repeating either
// text, which would only restate the sentence.
type startupTimeoutError string

func (e startupTimeoutError) Error() string { return string(e) }

func (startupTimeoutError) Is(target error) bool {
	return target == ErrStartupTimeout || target == context.DeadlineExceeded
}

// Spec selects an executable explicitly trusted by the caller. Environment is
// an explicit non-secret allowlist. Addresses belong to connection requests.
type Spec struct {
	Executable string `json:"executable"`
	SHA256     string `json:"sha256,omitempty"`
	ProviderID string `json:"provider_id"`
	// Args follow the executable's path in its argv, in order, with no shell
	// and no expansion. Like Environment, they carry no secret: other users
	// of the machine can read them in the process list.
	Args        []string `json:"args,omitempty"`
	Environment []string `json:"environment,omitempty"`
	// WorkingDirectory is the absolute directory the provider starts in.
	// Empty starts it in Ptah's working directory. A provider that does not
	// resolve a relative address against the address base the host sends
	// (provider.AddressBaseFeature) is refused one.
	WorkingDirectory string `json:"working_directory,omitempty"`
	// ObservedSHA256 binds plans to the file observed at startup when an
	// explicit manifest omits its pin. It does not authorize or verify bytes
	// at the process boundary.
	ObservedSHA256 string `json:"-"`
}

// Host owns one provider process and its frozen target declarations. Close it
// after all application commands and their sessions have finished.
type Host struct {
	removeExecutable func()
	client           *providerruntime.Client
	description      *protocol.Description
	artifact         string
	targets          map[string]*target
	models           map[modelKey]*modelContract
	modelCodecs      []schemaext.Codec
	goSource         *goSource
	selections       *scopeSelections
	// splits keeps the provider's split of each migration body it was asked
	// for; see session.SplitMigration.
	splits migrationSplits
	// releases end the registrations the host made for its engines, such as
	// their lexical rules and scanners; see declareLexicalRules and
	// provideScanners.
	releases []func()
}

type target struct {
	host   *Host
	engine *protocol.Engine
}

// hostFeatures are the two-way features of the contract
// (provider.TwoWayFeatures) this host acts on, which it lists when it starts a
// provider. A feature joins the list in the change that adds the adapter
// acting on it: an addition the list does not name stays out of every
// exchange with the provider.
var hostFeatures = []string{
	// A server scan reads the provider's reviewed snapshot rather than a copy
	// maintained in the host; see session.ServerAdvisorySnapshot.
	provider.SecurityAdvisorySnapshotFeature,
	// Rendered units retain approved input references; execution discovers the
	// same references again and binds values only for the dispatch RPC.
	provider.SensitiveInputsFeature,
	// The migrator hands a migration's statement timeout to the provider with
	// each unit; see session.BoundsStatements.
	provider.StatementTimeoutFeature,
	// A dev URL of an engine whose provider creates dev realms enters a
	// realm; see DevDatabaseOwner.EnterRealm.
	provider.DevRealmsFeature,
	// The operator's trust in the SQL a run executes on its dev database
	// reaches the provider's replay guard and the dev session; see
	// target.Open and replayGuard.Validate.
	provider.ReplayTrustFeature,
	// `ptah sql lint` reads a provider's statement facts; see
	// sqllint.Options.Owner.
	provider.LintStatementFactsFeature,
	// A provider's lint rules learn who opens each file's transaction, as the
	// bundled owners do; see lintService.CheckMigrations.
	provider.LintTransactionOwnerFeature,
	// The query builder renders an engine from the spelling its provider
	// declares; see registerQueryDialects.
	provider.QueryDialectFeature,
	// The shared SQL lexer reads an engine's text by the lexical rules its
	// provider states in the query dialect; see declareLexicalRules.
	provider.QueryLexicalFeature,
	// The lexical rules include how a dollar sign opens text: a heredoc tag
	// and a positional parameter. Without the feature the provider leaves
	// both out, and a ClickHouse-family engine's $1abc$ is read by the
	// PostgreSQL family's tag rule; see lexicalRules.
	provider.QueryLexicalDollarsFeature,
	// The lexical rules include whether a backslash escapes the next
	// character inside a quoted name. Without the feature the provider leaves
	// the rule out, and a name holding a backslash reaches a ClickHouse-family
	// engine as another name; see querySpelling and lexicalRules.
	provider.QueryLexicalIdentifierEscapesFeature,
	// The lexical rules include the engine's comment markers, its quotes,
	// white space and escapes, and the characters of its names. Without the
	// feature the provider leaves them out, and a file that a MySQL-compatible
	// engine accepts, such as one that creates 1other, is refused; see
	// lexicalRules.
	provider.QueryLexicalTextFeature,
	// ptah db capabilities names where an engine's connection read refined
	// capabilities in the line its provider states; see
	// declareCapabilitySources.
	provider.ConnectionCapabilitySourceFeature,
	// A plan reads the rows before a column type change that rounds or cuts a
	// value, and a generated migration file carries the check that reads
	// them, with the conditions an engine's provider states; see
	// declareRounding.
	provider.RoundingFeature,
	// The conditions include what the engine's type names hold, which the
	// plan reads a change of a type the host spells otherwise by: YDB's Float
	// is a 32-bit float. Without the feature the provider leaves them out, and
	// such a change is read by the name as the host spells it; see
	// roundingConditions.
	provider.RoundingReadingsFeature,
	// The note that counts the roles a read leaves out names the reason the
	// provider gives; see rolescope.ReportUndescribed.
	provider.RoleScopeReasonsFeature,
	// A provider's Go directive of the document stands in the group its
	// encoded part names; see goEncoding.fragment.
	provider.GoPlacementsFeature,
	// `ptah inference` keeps a generation's run state and vectors in a
	// provider's embedding store; see EmbeddingSession.
	provider.EmbeddingStoreFeature,
	// A provider's planner receives the operator's planning policy, and its
	// comparisons resolve the requests the operator spells, such as
	// --rotate-secret; see target.planningPolicy and writtenRequests.
	provider.PlanningPolicyFeature,
	provider.PlanningStatementStyleFeature,
	// The migrator keeps the record of repeatable migrations, and the
	// identity a log entry about one carries, in a provider's store; see
	// session.RepeatableStore.
	provider.RepeatableRecordFeature,
	// Lifecycle operations may surround common changes; see commonPlanner.schedule.
	provider.PlanningLifecycleFeature,
	// A planning service that owns the tables of its engine without a table
	// setting receives every table the plan creates, alters, rebuilds or
	// drops and answers a receipt of kind "table" for each; see
	// target.registerPlanning and target.assessesParents.
	provider.TableOwnershipFeature,
	provider.PlanningObjectContextFeature,
	// A filtered read carries the provider's planning context outside its
	// scope, which the planner receives as context and nothing compares; see
	// reader.planningContext.
	provider.PlanningContextInventoryFeature,
	// The reverse plan of a provider's change is the provider's reversal of
	// it, which the engine runtime dispatches as it dispatches a built-in
	// owner's; see modelReverser.
	provider.ReverseChangesFeature,
	// A read's coverage region may cover a schema and every schema below it,
	// under the separator the engine's identifier rules declare; see
	// namespaceScopes and comparisonNamespace (ADR 0064).
	provider.SchemaSubtreeCoverageFeature,
	// A migration file, a printed diff and a rendered schema ask for SQL
	// text units, and a provider refuses a change it can make only natively;
	// see target.Render and rowWriter.RenderWrites.
	provider.TextUnitsFeature,
	// Views, materialized views, sequences, roles, grants and comments reach
	// a provider on the common-object wire: read, validated, spelled for the
	// comparison and rendered by it; see target.declaredCommonObjects and
	// target.commonObjectChange.
	provider.CommonObjectsFeature,
	provider.CommonAccessFeature,
	// A provider's read lists the namespaces of its scope, which the catalog
	// keeps as its schemas, and a plan creates a declared schema the read
	// does not hold, and the schema of a created object, through the
	// provider; see reader.commonObjects and commonPlanner.namespaceSteps.
	provider.CommonNamespacesFeature,
	// A declared role password reaches a provider as an execution input it
	// renders a reference to, and its value only as an execution binding; see
	// target.passwordInput and session.bindExecutionInputs.
	provider.PasswordInputsFeature,
	// A provider's YAML keys of column and index entries, and the common
	// keys and attributes of an entry its claim reads with its own; see
	// Host.yamlExtension and claimedExtension.
	provider.EntryKeysFeature,
	// A provider's HCL blocks and the attributes it adds to the frontend's
	// blocks, read by the frontend and decoded by the provider; see
	// Host.hclExtensions.
	provider.HCLSourceFeature,
	// An attribute a provider's HCL claim reads as a number reaches it as the
	// exact decimal text of the evaluated number, and a value of any other
	// kind is refused at the attribute; see atlashcl's optionalNumber and
	// providersource.HCL.
	provider.HCLNumbersFeature,
	// A provider's claim of a table's platform group of its engine, whose
	// models an HCL document describes only for a table that writes the
	// group, and the loss of a value such a group writes in part; see
	// Host.hclExtensions and hclEncoding.fragment.
	provider.HCLPlatformFeature,
	// A provider's claim of the index types it reads in place of the
	// frontend's common index: the Go, YAML and HCL frontends build no index
	// for such a declaration and send it whole, and export writes the
	// provider's index back as the same declaration; see withIndexKinds,
	// Host.yamlExtension, Host.hclExtensions and the encoders.
	provider.IndexKindsFeature,
	// A claim a document captured under an identity a provider's model had
	// before, such as an HCL export's header written by a former built-in
	// engine, or by a release of the provider before a definition text
	// changed, is read as the same claim of the provider's model; see
	// Host.headerCodecs.
	provider.ModelPredecessorsFeature,
	provider.OwnPredecessorsFeature,
	// Source groups retain exact value accounting across ordered syntax parts;
	// claimed headers retain the owner's narrowed source coverage.
	provider.EncodeGroupsFeature,
	provider.SourceLimitsFeature,
	provider.ColumnsFeature,
	provider.ObservedColumnsFeature,
	// Inspection reports a provider table's common indexes, and the planner
	// hands their changes to the table's owner; see reader.ReadSchemaContext
	// and commonPlanner.indexChanges.
	provider.ObservedIndexesFeature,
	// Inspection reports a provider table's primary key in key order, which
	// the catalog keeps as the table's PRIMARY KEY constraint, and the
	// planner hands a change of it to the table's owner as an alteration of
	// the table; see reader.tables and commonPlanner.constraintChanges.
	provider.ObservedPrimaryKeysFeature,
	provider.PrimaryKeyChangesFeature,
	// Inspection reports the foreign keys and CHECKs a provider table holds,
	// which the catalog keeps as the table's constraints, and the planner
	// hands a change of one to the table's owner as an alteration of the
	// table; see reader.constraints and commonPlanner.constraintChanges.
	provider.ObservedConstraintsFeature,
	provider.ConstraintChangesFeature,
	// Inspection reports the UNIQUE constraints a provider table holds apart
	// from its indexes, which the catalog keeps beside its foreign keys and
	// CHECKs, and the planner hands a change of one to the table's owner as
	// it hands theirs; see reader.constraints and commonPlanner.readConstraintType.
	provider.ObservedUniqueConstraintsFeature,
	// An engine's enum column reaches its provider as the column the engine
	// builds, a type that lists the values or a column under a CHECK, or is
	// refused by table and column; see target.enumColumns.
	provider.EnumColumnsFeature,
	// An engine's object comparisons receive every table the desired schema
	// declares beside its views and materialized views, so an owner whose
	// objects reference a table can tell a declared one; see
	// modelComparer.declaredRelations.
	provider.DeclaredRelationsFeature,
	// A comparison that names the models of another comparison it reads, such
	// as the topics a transfer reads, receives the identity of every declared
	// object of those models; see engine.ObjectComparison.DeclaredKinds and
	// modelComparer.declaredObjects.
	provider.DeclaredObjectsFeature,
	// A comparison that names facet models of another comparison it reads,
	// such as the changefeeds of a table a transfer reads, receives every
	// declared facet of those models with its value; see
	// engine.ObjectComparison.DeclaredFacetKinds and
	// modelComparer.declaredFacets.
	provider.DeclaredFacetsFeature,
	// Such a comparison also receives the current objects and facets of those
	// models and their coverage, so a transfer of a topic or a changefeed the
	// read holds without describing it is told apart from one of a topic the
	// plan leaves absent; see engine.ObjectComparison.CurrentContext and
	// modelComparer.currentContext.
	provider.CurrentContextFeature,
	// A view query comparison receives the columns of every declared table,
	// and may leave a pair to the host's reading of the two texts; see
	// viewQueryService.EquivalentViewQueries.
	provider.ViewQueryContextFeature,
	// A SQL schema reading names a statement that changes an object no
	// document of its load declares, which the host reads as its own reader's
	// refusal of such a statement (sqlext.ErrUndeclared), so a load beside a
	// source in another format says why; see sqlSchemaRefusal.
	provider.SQLUndeclaredFeature,
	// A planning service receives the grants the read found on each held
	// table, so a plan that replaces the table can give them back, even in
	// the text of a migration file; see planningTableGrants.
	provider.TableGrantsFeature,
	// A column comparison answers the collation apart from the type, and
	// the comparison records a changed collation as a change of its own;
	// see columnAspects and Rules.ColumnCollations.
	provider.ColumnCollationsFeature,
	// A declared view states the level of its check option, LOCAL or
	// CASCADED, as the host model holds it, and a view a SQL reading reports
	// keeps the level it states; see target.declaredCheckOption,
	// target.createdCheckOption and localCheckOption.
	provider.ViewCheckOptionsFeature,
	// A complete render reports the declarations it left out, which the host
	// carries into the render's result as a built-in engine's omissions; see
	// target.renderedOmissions.
	provider.RenderOmissionsFeature,
	// A read reports the ledger the engine's seed service keeps as reserved
	// storage, which every comparison leaves out, so a plan never drops it;
	// see reader.reservedNames.
	provider.ReservedSeedsFeature,
	// A read reports the record of repeatable migrations as reserved
	// storage, which every comparison leaves out, so a plan never drops it;
	// see reader.reservedNames.
	provider.ReservedRepeatableRecordFeature,
	// A clause of CREATE TABLE an engine that reads the shared SQL grammar
	// claims reaches the provider whole, and the facets it decodes are the
	// table's; see Host.tableClauseExtension.
	provider.SQLTableClausesFeature,
	// A provider decodes the top-level SQL declarations it claims.
	provider.SQLStatementsFeature,
	// An engine that reads the shared SQL grammar states how its server
	// treats a statement servers treat differently, such as DROP VIEW IF
	// EXISTS of a table's name, and the SQL reader follows it; see
	// statementFacts.
	provider.SQLStatementFactsFeature,
	// A release line of an engine linked into its provider names the version
	// it links as its evidence, which `ptah providers check` reports; see
	// Host.ReleaseLines.
	provider.LinkedReleaseLinesFeature,
	// Table preparation states the kind of each declared index, and the
	// index rules compare it with the held index's method; see
	// observedIndexRules.
	provider.IndexMethodsFeature,
	// Inspection states the NULLS order of every key part of a held index,
	// and table preparation states it for every key part of a declared one,
	// which the index rules compare exactly; see observedIndexRules.
	provider.IndexNullsOrderFeature,
	// Table preparation states the predicate of each declared partial index
	// as the engine holds it, and inspection states a held one in the same
	// spelling, which the index comparison compares exactly; see
	// preparedIndexConditions.
	provider.IndexPredicatesFeature,
	provider.IndexStorageParametersFeature,
	provider.DatabaseContextFeature,
	provider.ValueContextFeature,
	// A command's scope names a provider's objects by the selector types its
	// engines declare, and a grant rides the object it names; see
	// newScopeSelections.
	provider.ScopeSelectionsFeature,
	// Offline schema rendering plans authored objects without an observed
	// catalog; see target.renderDeclarations.
	provider.SchemaDeclarationsFeature,
	// The migrator runs a migration body as the units its provider splits
	// it into, and runs a unit again that the engine aborted for a
	// conflict; see session.SplitMigration and session.BeginUnitTransaction.
	provider.MigrationSplitFeature,
	// A versioned migration file may be written in a native format the
	// engine declares: discovery reads files of the declared extensions, the
	// migrator runs the native units their split returns, and
	// `migrations generate` writes them through EncodeMigration; see
	// session.MigrationFormats, session.ExecuteNative and
	// session.EncodeMigration.
	provider.MigrationFormatFeature,
	// `migrations generate` renders the units of a native migration file in
	// the FILE form, which binds no identity of the planned database, and
	// encodes those units; see target.Render.
	provider.RenderFileUnitsFeature,
	// An operator statement's arguments reach the provider with the types
	// their caller bound them at; see statementConn.CheckNamedValue.
	provider.TypedArgumentsFeature,
	// A failed provider call, and a lock outcome other than the one asked
	// for, read with the reason the provider wrote after the code. The SDK
	// client writes the text; the status message is never shown.
	provider.ErrorReasonsFeature,
	// An index the comparison pairs with one declared under another name
	// reaches the table's owner as one rename step; see
	// commonPlanner.indexChanges.
	provider.IndexRenamesFeature,
	// A read names the tables it found and does not describe, and the
	// comparison refuses a declaration at one in the provider's words; see
	// reader.unreadTables.
	provider.UnreadTablesFeature,
	// A read names the objects outside the model that block a table's
	// removal, such as a Spanner change stream, and the planning service of
	// the table's engine receives them with the held table, so it refuses a
	// drop they block before a statement runs; see removalBlockers and
	// planningCapture.removalBlockers.
	provider.RemovalBlockersFeature,
	// An engine declares the kinds of object its reads leave out, such as a
	// Spanner change stream, and a read records them; the kinds join the
	// vocabulary documents may name, and the records join the read's
	// not-described records; see Host.Provider and reader.notDescribed.
	provider.NotDescribedFeature,
	// An offline command plans an engine with the capabilities its provider
	// states for it; see registerDefaultCapabilities.
	provider.DefaultCapabilitiesFeature,
	// Inspection reads the facets of a provider table's indexes, which the
	// comparison compares with the facets a source declares on the index;
	// see reader.tables and observedIndexRules.
	provider.ObservedIndexFacetsFeature,
	// A filtered read reports the objects of the kinds an engine names
	// database kinds, such as resource pools, beside its scope, and the
	// comparison reads them as it reads an unfiltered read's.
	provider.DatabaseKindsFeature,
	// Every request that carries an address names the directory Ptah resolves
	// its own relative paths against, fixed when the provider starts, so a
	// provider that runs in the working directory of its manifest entry still
	// opens the file a relative address names here; see Spec.WorkingDirectory.
	provider.AddressBaseFeature,
	// A SQL schema reading carries the facets of its tables, columns and
	// indexes, which the host places where a YAML source places them; see
	// target.sqlFacets.
	provider.SQLFacetsFeature,
	// A SQL schema reading carries the password a document gives a role,
	// which the host holds as it holds one a Go, YAML or HCL source
	// declares, so a plan binds it and no output prints it; see
	// sqlSchemaCommon.
	provider.SQLRolePasswordsFeature,
	// A provider model's count metrics join the reporting runtime, and the
	// provider counts the model's values; see modelReporter.
	provider.ReportCountsFeature,
	// Export diagnostics use a provider's omission label and count metric to
	// name and count the native objects a captured value holds.
	provider.OmissionCountsFeature,
	// A comparison counts the objects it compares, and the drift inventory
	// reports them under their change kinds; see boundCounts.
	provider.ComparisonCountsFeature,
	// A described model travels by reference in every message but the
	// description, so a request's coverage of each table grows by a few
	// names rather than by every model's definition, and a message may be
	// 64 MiB rather than 4: a schema of a few thousand tables reaches the
	// provider in one request. The SDK client sends and resolves the
	// references, and no adapter here sees one.
	provider.ModelReferencesFeature,
	provider.LargeMessagesFeature,
	// A planning service that plans no table-attached model receives each
	// table by its subject, its action and the names of its states, not its
	// whole capture; see tableOutline.
	provider.TableOutlinesFeature,
	// A list of coverage kinds that every table of a request repeats travels
	// once per message. The SDK client shares and resolves the lists, and no
	// adapter here sees a shared one.
	provider.SharedCoverageFeature,
}

// StartupTimeout is how long a provider has to finish its handshake: from the
// launch of the executable to the end of contract negotiation. It only decides
// how soon a provider that hangs is reported, so it leaves room for the first
// start of a new executable, which on macOS waits for a code signature scan and
// can take longer than 10 seconds under load.
const StartupTimeout = 30 * time.Second

type startupLimitKey struct{}

// WithStartupTimeout lets an in-process caller shorten the handshake limit
// without canceling the command or changing what a provider manifest accepts.
func WithStartupTimeout(ctx context.Context, limit time.Duration) context.Context {
	if limit <= 0 || limit >= startupLimit(ctx) {
		return ctx
	}
	return context.WithValue(ctx, startupLimitKey{}, limit)
}

func startupLimit(ctx context.Context) time.Duration {
	if limit, ok := ctx.Value(startupLimitKey{}).(time.Duration); ok {
		return limit
	}
	return StartupTimeout
}

// ErrStartupTimeout reports a provider that did not finish its handshake
// within [StartupTimeout]. The error also matches [context.DeadlineExceeded].
var ErrStartupTimeout = errors.New("provider startup timed out")

// Start verifies the selected artifact and negotiates experimental services.
// A failure releases the subprocess and returns no host. A provider that does
// not finish its handshake within [StartupTimeout] is refused with
// [ErrStartupTimeout], naming the provider, its executable and how long it ran.
// An identity the engine runtime would refuse to register starts nothing.
func Start(ctx context.Context, spec Spec) (*Host, error) {
	// The engine runtime registers the provider under this identity, and the
	// executable has to describe the same one.
	if !schemaext.Kind(spec.ProviderID).Valid() {
		return nil, fmt.Errorf("%w: provider identity %q is not a namespaced path such as example.com/provider", provider.ErrProtocol, spec.ProviderID)
	}
	executable, remove, err := launchExecutable(spec)
	if err != nil {
		return nil, err
	}
	host, err := startExecutable(ctx, spec, executable)
	if err != nil {
		remove()
		return nil, err
	}
	host.removeExecutable = remove
	return host, nil
}

func startExecutable(ctx context.Context, spec Spec, executable string) (*Host, error) {
	started := time.Now()
	client, err := providerruntime.Start(ctx, providerruntime.Options{
		Executable: executable, SHA256: spec.SHA256, ProviderID: spec.ProviderID,
		AllowUnpinned:    spec.SHA256 == "" && spec.ObservedSHA256 != "",
		Args:             slices.Clone(spec.Args),
		WorkingDirectory: spec.WorkingDirectory,
		Environment:      slices.Clone(spec.Environment),
		RequiredFeatures: []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature},
		HostFeatures:     slices.Clone(hostFeatures),
		StartupTimeout:   startupLimit(ctx),
	})
	if err != nil {
		return nil, startupFailure(ctx, spec, time.Since(started), err)
	}
	artifact := spec.SHA256
	if artifact == "" {
		artifact = spec.ObservedSHA256
	}
	host := &Host{client: client, description: client.Description(), artifact: strings.ToLower(artifact), targets: make(map[string]*target)}
	for _, engine := range host.description.GetEngines() {
		if err := providercatalog.CheckOwnership(spec.ProviderID, engine.GetId(), engine.GetAliases()); err != nil {
			client.Close()
			return nil, fmt.Errorf("%w: %s", provider.ErrProtocol, err)
		}
		host.targets[engine.GetId()] = &target{host: host, engine: engine}
	}
	if err := host.initializeModels(); err != nil {
		client.Close()
		return nil, err
	}
	if err = providersource.CheckYAMLKeys(host.description.GetEngines()); err != nil {
		client.Close()
		return nil, fmt.Errorf("%w: %w", provider.ErrProtocol, err)
	}
	if err = checkSQLHeaderKinds(host.description); err != nil {
		client.Close()
		return nil, err
	}
	if err = checkSQLStatementClaims(host.description); err != nil {
		client.Close()
		return nil, err
	}
	if err = checkHCLSource(host.description); err != nil {
		client.Close()
		return nil, err
	}
	if host.goSource, err = goDirectiveClaims(host.description); err != nil {
		client.Close()
		return nil, err
	}
	if err = registerQueryDialects(host.description.GetEngines()); err != nil {
		client.Close()
		return nil, err
	}
	if err = registerDefaultCapabilities(host.description.GetEngines()); err != nil {
		client.Close()
		return nil, err
	}
	if host.selections, err = newScopeSelections(host.description); err != nil {
		client.Close()
		return nil, err
	}
	if host.releases, err = declareLexicalRules(host.description.GetEngines()); err != nil {
		client.Close()
		return nil, err
	}
	sources, err := declareCapabilitySources(host.description.GetEngines())
	if err != nil {
		for _, release := range host.releases {
			release()
		}
		client.Close()
		return nil, err
	}
	host.releases = append(host.releases, sources...)
	rounding, err := declareRounding(spec.ProviderID, host.description.GetEngines())
	if err != nil {
		for _, release := range host.releases {
			release()
		}
		client.Close()
		return nil, err
	}
	host.releases = append(host.releases, rounding...)
	host.releases = append(host.releases, host.provideScanners(ctx)...)
	return host, nil
}

// Close ends the registrations the host made for its engines and terminates
// the process. Repeated calls are harmless and never imply that an
// interrupted database operation rolled back.
func (h *Host) Close() {
	for _, release := range h.releases {
		release()
	}
	h.client.Close()
	if h.removeExecutable != nil {
		h.removeExecutable()
	}
}

// Connections returns private scheme bindings for every declared target and
// alias. The application combines these with its selected engine runtime.
func (h *Host) Connections() map[string]dbschema.NativeRegistration {
	result := make(map[string]dbschema.NativeRegistration)
	for name, target := range h.targets {
		binding := dbschema.NativeRegistration{Target: name, Connector: target}
		result[name] = binding
		for _, alias := range target.engine.GetAliases() {
			result[alias] = binding
		}
	}
	return result
}

func identifierRules(rules *protocol.IdentifierRules, defaultSchema string) (identifier.Semantics, error) {
	if err := provider.ValidateIdentifierRules(rules); err != nil {
		return identifier.Semantics{}, err
	}
	comparisons := map[protocol.IdentifierRules_Comparison]identifier.Comparison{
		protocol.IdentifierRules_EXACT:                  identifier.ComparisonExact,
		protocol.IdentifierRules_ASCII_CASE_INSENSITIVE: identifier.ComparisonASCIIInsensitive,
	}
	namespaces := map[protocol.IdentifierRules_IndexNamespace]identifier.IndexNamespace{
		protocol.IdentifierRules_TABLE:  identifier.IndexNamespaceTable,
		protocol.IdentifierRules_SCHEMA: identifier.IndexNamespaceSchema,
	}
	return identifier.Semantics{DefaultSchema: defaultSchema, TableNames: comparisons[rules.GetTableNames()],
		ColumnNames: comparisons[rules.GetColumnNames()], IndexNames: comparisons[rules.GetIndexNames()], IndexNamespace: namespaces[rules.GetIndexNamespace()],
		SchemaSeparator: rules.GetSchemaSeparator()}, nil
}

func (t *target) identity(session *protocol.Session) (catalog.ProviderIdentity, error) {
	rules, err := identifierRules(t.engine.GetIdentifiers(), t.engine.GetDefaultSchema())
	if err != nil {
		return catalog.ProviderIdentity{}, err
	}
	// Version 8 binds session capability capture and owner transaction enforcement
	// to the host-owned JSON projection. Repeated protocol fields
	// are sets here; their wire order is not semantic identity. Session IDs and
	// database addresses are deliberately absent. An engine that reads its SQL
	// documents whole adds how it reads them, and one that declares scope
	// selections adds them; one that declares neither keeps the digest it has
	// without the fields.
	projection := struct {
		Version            int                          `json:"version"`
		Engine             string                       `json:"engine"`
		ProviderFeatures   []string                     `json:"provider_features"`
		EngineFeatures     []string                     `json:"engine_features"`
		SessionFeatures    []string                     `json:"session_features"`
		OfflineIdentifiers identifier.Semantics         `json:"offline_identifiers"`
		Models             []modelIdentity              `json:"models"`
		YAMLKeys           []yamlKeyIdentity            `json:"yaml_keys"`
		GoDirectives       []goDirectiveIdentity        `json:"go_directives,omitempty"`
		Comparisons        []comparisonIdentityContract `json:"comparisons"`
		Planning           []planningIdentityContract   `json:"planning"`
		SQLSchema          *sqlSchemaIdentity           `json:"sql_schema,omitempty"`
		ScopeSelections    []scopeSelectionIdentity     `json:"scope_selections,omitempty"`
	}{8,
		t.engine.GetId(),
		featureSet(t.host.description.GetFeatures()),
		featureSet(t.engine.GetFeatures()),
		featureSet(session.GetFeatures()),
		rules,
		modelIdentities(t.engine.GetValueModels()),
		yamlKeyIdentities(t.engine.GetYamlSourceKeys()),
		goDirectiveIdentities(t.engine.GetGoSourceDirectives()),
		comparisonContracts(t.engine.GetComparisons()), planningContracts(t.engine.GetPlanning()),
		sqlSchemaIdentityOf(t.engine.GetSqlSchema()), scopeSelectionIdentities(t.engine.GetScopeSelections())}
	encoded, err := json.Marshal(projection)
	if err != nil {
		return catalog.ProviderIdentity{}, fmt.Errorf("encode negotiated provider contract: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return catalog.ProviderIdentity{
		ID: t.host.description.GetProviderId(), Version: t.host.description.GetVersion(),
		SemanticIdentity: t.host.description.GetSemanticIdentity(), ArtifactSHA256: t.host.artifact,
		ProtocolRevision: t.host.description.GetRevision(), ContractSHA256: hex.EncodeToString(sum[:]),
	}, nil
}

func featureSet(features []string) []string {
	result := make([]string, len(features))
	copy(result, features)
	slices.Sort(result)
	return slices.Compact(result)
}
