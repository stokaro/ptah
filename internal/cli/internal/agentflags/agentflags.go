// Package agentflags is the one place `ptah mcp` and `ptah assist` resolve what
// an AI-driven session may reach.
//
// Both surfaces answer the same questions -- which project, which artifact
// directories, which target dialect, what may be written, and where the audit
// record goes -- and #1483 requires them to answer identically. Two copies of
// this resolution would agree the day the second was written and stop agreeing
// the first time one grew a flag, which is the failure AGENTS.md describes as
// recognition that spans two functions.
package agentflags

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/agentapi"
	"ptah.run/internal/agentaudit"
	"ptah.run/internal/agentgate"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agenttarget"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/buildinfo"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/embedprovider"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/mcpserver"
	"ptah.run/internal/servertarget"
)

// Flag names, in one place because two commands, their help text, and the
// documentation all quote them.
const (
	WorkspaceFlag            = "workspace"
	MigrationsDirFlag        = "migrations-dir"
	SchemaDirFlag            = "schema-dir"
	TestsDirFlag             = "tests-dir"
	DialectFlag              = "dialect"
	AllowWriteFlag           = "allow-write"
	AllowDeleteFlag          = "allow-delete"
	DatabaseURLFlag          = "database-url"
	DatabaseNameFlag         = "database-name"
	DatabaseClassFlag        = "database-class"
	AllowDatabaseInspectFlag = "allow-database-inspect"
	SchemaSourceRootFlag     = "schema-source-root"
	AutoApproveFlag          = "auto-approve"
	AuditLogFlag             = "audit-log"
)

// projectPolicyFile is the repository-carried policy this server reads.
//
// It may only narrow. The file lives in the tree the model is reading and
// proposing patches to, so treating it as a grant would let repository content
// decide what the next tool call is allowed to do -- which is the loop the
// layering in internal/agentpolicy exists to break.
const projectPolicyFile = ".ptah/agent-policy"

// Options is everything the flags collect.
type Options struct {
	Workspace     string
	MigrationsDir string
	SchemaDir     string
	TestsDir      string
	Dialect       string
	ServerVersion string
	AllowWrite    []string
	AllowDelete   []string
	AutoApprove   bool
	AuditLog      string
	// DatabaseURL is the live database an agent may be permitted to inspect.
	// It never reaches the model. A build replaces a reference to the address,
	// env:NAME or file:PATH, with the address it names at startup.
	DatabaseURL string
	// DatabaseName is the identity a caller names the target by. It is a label
	// and carries no authority.
	DatabaseName string
	// DatabaseClass is the operator's trust classification. Nothing infers it
	// from the URL, the host or the name.
	DatabaseClass string
	// AllowDatabaseInspect sets the effective verdict for inspecting the
	// configured target's class: "ask" or "allow".
	//
	// It is its own flag rather than a use of --auto-approve. --auto-approve
	// is named for patch approval, and letting it double as a database grant
	// would make an operator who wanted unattended patching also grant
	// unattended database access without ever reading a word about it.
	AllowDatabaseInspect string
	// SchemaSourceRoots are the directories a declared schema may be read from.
	SchemaSourceRoots []string

	// ServesScheme reports whether an engine other than the built-in ones serves
	// a URL scheme, for a command that can select a provider. Nil serves none.
	ServesScheme func(scheme string) bool

	// resolveDatabaseURL reads the referenced address again, and is nil when
	// the operator gave the address itself.
	resolveDatabaseURL func() (string, error)
}

// Build turns flags into an agent session, refusing anything ambiguous before a
// client can connect.
//
// Every refusal happens before the transport opens, which is deliberate: a
// misconfiguration discovered at the first tool call is one the operator reads
// as an agent failure rather than as their own typo.
//
// A nil session with a nil error is the read-only case: no workspace was named,
// so there are no artifact operations and nothing to configure for them.
func Build(cmd *cobra.Command, opts *Options, surface agentaudit.Surface) (*agentapi.Session, func(), error) {
	return build(cmd, opts, func(root, version string) (agentaudit.Recorder, func(), error) {
		return openAudit(cmd, opts, root, version, surface)
	})
}

// BuildInert builds a session for a command that runs no tool and makes no
// decision, so nothing is recorded and no audit file is left behind.
//
// `assist context` reports what a question would send and sends nothing. A
// command making that claim while dropping an empty file into the project it
// is describing would be contradicting itself in the directory a person was
// just told to go and look at.
func BuildInert(cmd *cobra.Command, opts *Options) (*agentapi.Session, func(), error) {
	return build(cmd, opts, func(string, string) (agentaudit.Recorder, func(), error) {
		return agentaudit.Discard{}, func() {}, nil
	})
}

// auditOpener supplies the recorder a session writes its decisions to.
type auditOpener func(root, version string) (agentaudit.Recorder, func(), error)

func build(cmd *cobra.Command, opts *Options, openRecorder auditOpener) (*agentapi.Session, func(), error) {
	version := buildinfo.Resolve().Version
	noop := func() {}
	if err := refuseDatabaseFlagsWithoutADatabase(cmd, opts); err != nil {
		return nil, noop, err
	}
	if err := resolveDatabaseReference(opts); err != nil {
		return nil, noop, cmdflags.WithEnvSource(cmd.Flags(), err, DatabaseURLFlag)
	}
	if opts.Workspace == "" {
		if err := refuseWorkspaceFlagsWithoutAWorkspace(cmd, opts); err != nil {
			return nil, noop, err
		}
		// Still a session, and still a policy. Only the artifact half needs a
		// workspace; the reading operations need a broker, and a surface that
		// skipped building one would be a surface where a capability resolves
		// to a verdict nothing consults.
		return buildWithoutWorkspace(opts)
	}

	classes, err := resolveClasses(opts)
	if err != nil {
		return nil, noop, err
	}
	dialect, err := resolveDialect(opts.Dialect)
	if err != nil {
		return nil, noop, err
	}

	workspace, err := agentworkspace.Open(agentworkspace.Config{
		Root:    opts.Workspace,
		Classes: classes,
		Dialect: dialect,
	})
	if err != nil {
		return nil, noop, nameOverlappingFlags(opts, err)
	}
	closeWorkspace := func() { _ = workspace.Close() }

	policy, err := resolvePolicy(opts, workspace.Root())
	if err != nil {
		closeWorkspace()
		return nil, noop, err
	}
	target, err := servertarget.Resolve(dialect, opts.ServerVersion)
	if err != nil {
		closeWorkspace()
		return nil, noop, fmt.Errorf("invalid --%s: %w", serverversion.FlagName, err)
	}
	if target.Note != "" {
		// The note says the run resolved to something other than the version
		// named. Silence there is how a session against an unmodeled server
		// reads as a session against the server the operator asked for.
		fmt.Fprintf(cmd.ErrOrStderr(), "ptah: %s\n", target.Note)
	}
	runtime, err := builtin.New()
	if err != nil {
		closeWorkspace()
		return nil, noop, err
	}
	gates, err := agentgate.New(agentgate.Options{
		Owners:        runtime,
		RoutineBodies: runtime,
		Validation:    runtime,
		Rendering:     runtime,
		Dialect:       dialect,
		Version:       opts.ServerVersion,
		Capabilities:  target.Capabilities,
	})
	if err != nil {
		closeWorkspace()
		return nil, noop, err
	}
	if err := workspace.CheckAuditPath(auditPath(opts, workspace.Root())); err != nil {
		closeWorkspace()
		return nil, noop, err
	}
	audit, closeAudit, err := openRecorder(workspace.Root(), version)
	if err != nil {
		closeWorkspace()
		return nil, noop, err
	}

	targets, err := resolveTargets(opts)
	if err != nil {
		closeAudit()
		closeWorkspace()
		return nil, noop, err
	}
	session, err := agentapi.NewSession(agentapi.SessionConfig{
		Workspace:   workspace,
		Targets:     targets,
		SourceRoots: resolveSourceRoots(opts, workspace.Root()),
		Broker:      agentpolicy.NewBroker(policy, brokerOptions(opts)...),
		Gates:       gates,
		Audit:       audit,
	})
	if err != nil {
		closeAudit()
		closeWorkspace()
		return nil, noop, err
	}
	return session, func() {
		closeAudit()
		closeWorkspace()
	}, nil
}

// brokerOptions wires the approver. The audit record of a decision is written by
// the session, which knows the operation the decision was for.
//
// Without --auto-approve the approver is the protocol's elicitation, so a
// policy that says ask reaches the person driving the client. With it, no
// approver is installed and the policy resolves those capabilities to allow
// instead -- the flag changes the policy rather than silencing the question,
// because a broker that asked nobody and proceeded would be the promotion this
// design refuses to have.
func brokerOptions(opts *Options) []agentpolicy.BrokerOption {
	if opts.AutoApprove {
		return nil
	}
	return []agentpolicy.BrokerOption{agentpolicy.WithApprover(mcpserver.Approver{})}
}

// dependentFlag is a flag that does nothing without another one.
type dependentFlag struct {
	name  string
	given bool
}

// refuseWorkspaceFlagsWithoutAWorkspace names the flag that does nothing.
//
// Silently ignoring --allow-write because --workspace was forgotten is how an
// operator concludes the write surface is broken, and how one concludes it is
// enabled when it is not.
func refuseWorkspaceFlagsWithoutAWorkspace(cmd *cobra.Command, opts *Options) error {
	return refuseDependent(cmd, []dependentFlag{
		{MigrationsDirFlag, opts.MigrationsDir != ""},
		{SchemaDirFlag, opts.SchemaDir != ""},
		{TestsDirFlag, opts.TestsDir != ""},
		{DialectFlag, opts.Dialect != ""},
		{serverversion.FlagName, opts.ServerVersion != ""},
		{AllowWriteFlag, len(opts.AllowWrite) > 0},
		{AllowDeleteFlag, len(opts.AllowDelete) > 0},
		{AutoApproveFlag, opts.AutoApprove},
		{AuditLogFlag, opts.AuditLog != ""},
	}, WorkspaceFlag, "without a workspace only the reading tools are served")
}

// refuseDatabaseFlagsWithoutADatabase is the same rule for the flags that are
// about the configured database.
func refuseDatabaseFlagsWithoutADatabase(cmd *cobra.Command, opts *Options) error {
	if opts.DatabaseURL != "" {
		return nil
	}
	return refuseDependent(cmd, []dependentFlag{
		{DatabaseNameFlag, opts.DatabaseName != ""},
		{DatabaseClassFlag, opts.DatabaseClass != ""},
		{AllowDatabaseInspectFlag, opts.AllowDatabaseInspect != ""},
	}, DatabaseURLFlag, "there is no database for it to be about")
}

// refuseDependent refuses the first given flag, and names the variable that set
// it where the command line did not.
func refuseDependent(cmd *cobra.Command, flags []dependentFlag, needs, reason string) error {
	for _, flag := range flags {
		if flag.given {
			return cmdflags.WithEnvSource(cmd.Flags(),
				fmt.Errorf("--%s needs --%s: %s", flag.name, needs, reason), flag.name)
		}
	}
	return nil
}

// resolveClasses maps the directory flags onto artifact classes.
func resolveClasses(opts *Options) (map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig, error) {
	writable, err := artifactClasses(AllowWriteFlag, opts.AllowWrite)
	if err != nil {
		return nil, err
	}
	configured := map[agentpolicy.ArtifactClass]string{
		agentpolicy.ClassMigrations: opts.MigrationsDir,
		agentpolicy.ClassSchema:     opts.SchemaDir,
		agentpolicy.ClassTests:      opts.TestsDir,
	}
	classes := make(map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig)
	for class, dir := range configured {
		if dir == "" {
			continue
		}
		classes[class] = agentworkspace.ClassConfig{
			Dir:      dir,
			Writable: slices.Contains(writable, class),
		}
	}
	if len(classes) == 0 {
		return nil, fmt.Errorf(
			"--%s needs at least one of --%s, --%s or --%s: a workspace with no artifact directory has nothing to serve",
			WorkspaceFlag, MigrationsDirFlag, SchemaDirFlag, TestsDirFlag)
	}
	for _, class := range writable {
		if _, configured := classes[class]; !configured {
			return nil, fmt.Errorf(
				"--%s names %q and no directory was given for it",
				AllowWriteFlag, class)
		}
	}
	return classes, nil
}

// nameOverlappingFlags names the two directory flags whose directories
// overlap, and returns any other error unchanged.
func nameOverlappingFlags(opts *Options, err error) error {
	var overlap *agentworkspace.OverlapError
	if !errors.As(err, &overlap) {
		return err
	}
	flags := map[agentpolicy.ArtifactClass]struct{ name, dir string }{
		agentpolicy.ClassMigrations: {MigrationsDirFlag, opts.MigrationsDir},
		agentpolicy.ClassSchema:     {SchemaDirFlag, opts.SchemaDir},
		agentpolicy.ClassTests:      {TestsDirFlag, opts.TestsDir},
	}
	outer, inner := flags[overlap.Outer], flags[overlap.Inner]
	return fmt.Errorf("--%s %q and --%s %q overlap: %w; give each a directory outside the other",
		outer.name, outer.dir, inner.name, inner.dir, err)
}

// artifactClasses parses a flag that lists artifact classes, refusing a class
// this build does not know rather than ignoring it.
func artifactClasses(flag string, values []string) ([]agentpolicy.ArtifactClass, error) {
	classes := make([]agentpolicy.ArtifactClass, 0, len(values))
	for _, value := range values {
		class, err := flagvalue.OneOf(flag, value, agentpolicy.ArtifactClasses()...)
		if err != nil {
			return nil, err
		}
		classes = append(classes, class)
	}
	return classes, nil
}

// resolveDialect refuses a workspace without a target.
//
// The gates run for one dialect. A workspace without one would either guess or
// check nothing, and a gate that checks nothing reports the same "ok" as one
// that checked everything.
func resolveDialect(requested string) (string, error) {
	if requested == "" {
		return "", fmt.Errorf("--%s is required with --%s: the validation gates run for one target",
			DialectFlag, WorkspaceFlag)
	}
	resolved := platform.NormalizeDialect(requested)
	if resolved == "" {
		return "", fmt.Errorf("--%s: unknown dialect %q", DialectFlag, requested)
	}
	return resolved, nil
}

// buildWithoutWorkspace makes the session `ptah mcp` with no workspace flags
// gets: a policy and an audit recorder, and no artifact directories.
//
// The project policy layer is not read, because there is no project to read it
// from. That only ever narrows, so its absence cannot widen anything.
func buildWithoutWorkspace(opts *Options) (*agentapi.Session, func(), error) {
	noop := func() {}
	policy, err := resolvePolicy(opts, "")
	if err != nil {
		return nil, noop, err
	}
	// Nothing is written. The audit record belongs beside the project it
	// describes, --audit-log is refused without a workspace, and a default path
	// resolved against an empty root would drop a file into whatever directory
	// the client started the server in.
	audit := agentaudit.Recorder(agentaudit.Discard{})
	targets, err := resolveTargets(opts)
	if err != nil {
		return nil, noop, err
	}
	session, err := agentapi.NewSession(agentapi.SessionConfig{
		Broker:      agentpolicy.NewBroker(policy, brokerOptions(opts)...),
		Targets:     targets,
		SourceRoots: resolveSourceRoots(opts, ""),
		Audit:       audit,
	})
	if err != nil {
		return nil, noop, err
	}
	return session, noop, nil
}

// resolvePolicy assembles the invocation layer from the flags and the project
// layer from the repository, in that order of authority.
func resolvePolicy(opts *Options, root string) (*agentpolicy.Policy, error) {
	writable, err := artifactClasses(AllowWriteFlag, opts.AllowWrite)
	if err != nil {
		return nil, err
	}
	deletes, err := artifactClasses(AllowDeleteFlag, opts.AllowDelete)
	if err != nil {
		return nil, err
	}
	deletable := make(map[agentpolicy.ArtifactClass]bool)
	for _, class := range deletes {
		if !slices.Contains(writable, class) {
			return nil, fmt.Errorf("--%s requires --%s for %q", AllowDeleteFlag, AllowWriteFlag, class)
		}
		deletable[class] = true
	}
	granted := agentpolicy.VerdictAsk
	if opts.AutoApprove {
		granted = agentpolicy.VerdictAllow
	}

	rules := make([]agentpolicy.Rule, 0, len(agentpolicy.ArtifactClasses()))
	for _, class := range agentpolicy.ArtifactClasses() {
		verdict := agentpolicy.VerdictDeny
		if slices.Contains(writable, class) {
			verdict = granted
		}
		rules = append(rules, agentpolicy.Rule{
			Capability: agentpolicy.ArtifactWrite,
			Artifact:   class,
			Verdict:    verdict,
		})
		if deletable[class] {
			rules = append(rules, agentpolicy.Rule{
				Capability: agentpolicy.ArtifactDelete,
				Artifact:   class,
				Verdict:    granted,
			})
		}
	}

	// The inspection rule is scoped to the configured target's class and to
	// nothing else. There is no rule at all when the operator did not ask for
	// one, so the builtin table decides -- and its answer for an unclassified
	// or production database is deny.
	inspect, err := inspectionRule(opts)
	if err != nil {
		return nil, err
	}
	if inspect != nil {
		rules = append(rules, *inspect)
	}

	layers := []agentpolicy.LayerRules{{
		Layer:  agentpolicy.LayerInvocation,
		Source: "ptah agent flags",
		Rules:  rules,
	}}
	// No workspace means no project, and no project policy to read. Joining an
	// empty root would resolve the name against the working directory, which is
	// whatever directory a client happened to start the server in.
	if root != "" {
		project, err := readProjectPolicy(root)
		if err != nil {
			return nil, err
		}
		if project != nil {
			layers = append(layers, *project)
		}
	}
	return agentpolicy.Assemble(layers...)
}

// resolveTargets builds the live databases this process was configured with.
//
// One target, because approval semantics for several of them are a decision
// this phase has not made and a wrong guess would be an approval bound to the
// wrong database.
func resolveTargets(opts *Options) (*agenttarget.Set, error) {
	if opts.DatabaseURL == "" {
		return agenttarget.NewSet()
	}
	class, err := databaseClass(opts.DatabaseClass)
	if err != nil {
		return nil, err
	}
	target, err := agenttarget.New(agenttarget.Config{
		Name:    defaultTargetName(opts),
		URL:     opts.DatabaseURL,
		Resolve: opts.resolveDatabaseURL,
		Class:   class,
	})
	if err != nil {
		return nil, err
	}
	return agenttarget.NewSet(target)
}

// resolveDatabaseReference reads the address a --database-url reference names.
//
// env:NAME and file:PATH are the references the provider profiles of Ptah Assist
// take for a credential. The address is read here so that a mistyped reference
// stops the command before a client connects, and again for each connection, so
// a credential that is rotated in the file is used without a restart. No
// database URL starts with either word.
//
// The value is refused when it is not the URL of an engine the command serves. A
// reference to a bare password is the likely mistake, so the refusal names the
// reference and no part of the value.
func resolveDatabaseReference(opts *Options) error {
	scheme, _, found := strings.Cut(strings.TrimSpace(opts.DatabaseURL), ":")
	if !found || !flagvalue.Is(scheme, "env") && !flagvalue.Is(scheme, "file") {
		return nil
	}
	reference, err := embedprovider.ParseCredentialRef(opts.DatabaseURL)
	if err != nil {
		return fmt.Errorf("--%s: %w", DatabaseURLFlag, err)
	}
	address, err := reference.Resolve()
	if err != nil {
		return fmt.Errorf("--%s: %w", DatabaseURLFlag, err)
	}
	if !opts.servesAddress(address) {
		return fmt.Errorf("--%s: the value %s names does not start with the scheme of an engine this command serves, "+
			"as in postgres://; it is not repeated here, because it can hold a password", DatabaseURLFlag, reference)
	}
	opts.DatabaseURL, opts.resolveDatabaseURL = address, reference.Resolve
	return nil
}

// servesAddress reports whether address is written as the URL of an engine the
// command serves. Only the URL of a database file can leave out the "//", so
// postgres:secret is no URL.
func (o *Options) servesAddress(address string) bool {
	scheme, rest, found := strings.Cut(address, ":")
	scheme = strings.ToLower(scheme)
	described, builtIn := platform.Lookup(scheme)
	switch {
	case !found:
		return false
	case builtIn && slices.Contains(described.URLs.FileSchemes, scheme):
		return true
	case !strings.HasPrefix(rest, "//"):
		return false
	default:
		return builtIn || o.ServesScheme != nil && o.ServesScheme(scheme)
	}
}

// defaultTargetName is what a caller names the database by: the operator's
// name, or the label agenttarget.DefaultName derives from the URL.
func defaultTargetName(opts *Options) string {
	if opts.DatabaseName != "" {
		return opts.DatabaseName
	}
	return agenttarget.DefaultName(opts.DatabaseURL)
}

// resolveSourceRoots is where declared schemas may be read from.
//
// The workspace is a root when there is one, because an operator who named a
// project has said which tree an agent is working in. Without a workspace the
// operator names the directories, and naming none permits none.
func resolveSourceRoots(opts *Options, workspaceRoot string) []string {
	roots := make([]string, 0, len(opts.SchemaSourceRoots)+1)
	if workspaceRoot != "" {
		roots = append(roots, workspaceRoot)
	}
	return append(roots, opts.SchemaSourceRoots...)
}

// inspectionRule is the operator's decision about reading the configured
// database, or nil when they made none.
//
// It can be scoped no wider than the class of the target this process was
// given: an operator granting inspection of their dev database is not thereby
// granting inspection of a production one, and there is no spelling here that
// would let them do it by accident.
func inspectionRule(opts *Options) (*agentpolicy.Rule, error) {
	if opts.AllowDatabaseInspect == "" {
		return nil, nil //nolint:nilnil // "the operator said nothing" is not a rule and not a failure
	}
	requested, err := flagvalue.OneOf(AllowDatabaseInspectFlag, opts.AllowDatabaseInspect, "ask", "allow")
	if err != nil {
		return nil, err
	}
	class, err := databaseClass(opts.DatabaseClass)
	if err != nil {
		return nil, err
	}
	if class == agentpolicy.ClassProduction || class == agentpolicy.ClassUnclassified {
		return nil, fmt.Errorf("--%s cannot grant inspection of %s databases", AllowDatabaseInspectFlag, class)
	}
	return &agentpolicy.Rule{
		Capability: agentpolicy.DatabaseInspect,
		Database:   class,
		Verdict:    inspectionVerdicts[requested],
	}, nil
}

// inspectionVerdicts is what --allow-database-inspect accepts.
//
// Deny is absent: a rule is how an operator widens the builtin table, and the
// builtin answer for every class this flag can name is already at least as
// narrow. Narrowing is the project layer's job.
var inspectionVerdicts = map[string]agentpolicy.Verdict{
	"ask":   agentpolicy.VerdictAsk,
	"allow": agentpolicy.VerdictAllow,
}

// databaseClass resolves the operator's classification, defaulting to the one
// that grants nothing.
func databaseClass(requested string) (agentpolicy.DatabaseClass, error) {
	return flagvalue.Optional(DatabaseClassFlag, requested, agentpolicy.ClassUnclassified, agentpolicy.DatabaseClasses()...)
}

// readProjectPolicy reads the repository's own policy file, if it has one.
//
// A missing file is not an error: most projects will not carry one, and the
// file's only power is to take permissions away.
func readProjectPolicy(root string) (*agentpolicy.LayerRules, error) {
	path := filepath.Join(root, filepath.FromSlash(projectPolicyFile))
	// #nosec G304 -- the path is this process's own workspace root, resolved by
	// pathguard before the server started, plus a fixed relative name.
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil //nolint:nilnil // "no file" is not a layer, and it is not a failure either
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", projectPolicyFile, err)
	}

	rules := make([]agentpolicy.Rule, 0)
	for number, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		rule, parseErr := agentpolicy.ParseRule(trimmed)
		if parseErr != nil {
			return nil, fmt.Errorf("%s line %d: %w", projectPolicyFile, number+1, parseErr)
		}
		rules = append(rules, rule)
	}
	return &agentpolicy.LayerRules{
		Layer:  agentpolicy.LayerProject,
		Source: projectPolicyFile,
		Rules:  rules,
	}, nil
}

// openAudit starts the provenance record.
func openAudit(
	cmd *cobra.Command,
	opts *Options,
	root, version string,
	surface agentaudit.Surface,
) (agentaudit.Recorder, func(), error) {
	path := auditPath(opts, root)
	writer, err := agentaudit.OpenFile(path, agentaudit.Options{
		SessionID:   newSessionID(),
		Surface:     surface,
		PtahVersion: version,
	})
	if err != nil {
		return nil, nil, err
	}
	// The audit notice is also a log line. Keep it plain and off stdout,
	// which carries protocol messages on the MCP surface.
	fmt.Fprintf(cmd.ErrOrStderr(), "ptah: recording agent decisions to %s\n", path)
	return writer, func() { _ = writer.Close() }, nil
}

// newSessionID groups one server run's records.
func newSessionID() string {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		// A session identifier that cannot be random is still better than none:
		// the records of one run have to be groupable, and the identifier is not
		// a secret.
		return "session-unavailable"
	}
	return hex.EncodeToString(raw)
}

// Register declares what the operator decides at startup and returns the values
// the flags fill in.
//
// Everything an agent may reach is here rather than in a tool argument, and
// that is the design rather than a convenience: ADR 0003 records that the model
// chooses the arguments, so a server taking its root or its permissions from a
// tool call would let the untrusted party choose its own confinement.
func Register(cmd *cobra.Command) *Options {
	opts := &Options{}
	flags := cmd.Flags()
	flags.StringVar(&opts.Workspace, WorkspaceFlag, "",
		"Project root the artifact tools work within; without it only the reading tools are served")
	flags.StringVar(&opts.MigrationsDir, MigrationsDirFlag, "",
		"Migration directory, inside the workspace")
	flags.StringVar(&opts.SchemaDir, SchemaDirFlag, "",
		"Declared-schema directory, inside the workspace")
	flags.StringVar(&opts.TestsDir, TestsDirFlag, "",
		"Ptah test directory, inside the workspace")
	flags.StringVar(&opts.Dialect, DialectFlag, "",
		"Target dialect the validation and lint gates run for; required with --workspace")
	serverversion.Register(flags, &opts.ServerVersion)
	flags.StringSliceVar(&opts.AllowWrite, AllowWriteFlag, nil,
		"Artifact classes an agent may propose writes to: migrations, schema, tests")
	flags.StringSliceVar(&opts.AllowDelete, AllowDeleteFlag, nil,
		"Allow deleting or emptying files in these writable artifact classes")
	flags.BoolVar(&opts.AutoApprove, AutoApproveFlag, false,
		"Apply patches without asking for approval through the client")
	flags.StringVar(&opts.DatabaseURL, DatabaseURLFlag, "",
		"Live database an agent may be permitted to inspect; never sent to the model. "+
			"env:NAME or file:PATH reads the URL from there, again for each connection")
	flags.StringVar(&opts.DatabaseName, DatabaseNameFlag, "",
		"Name a caller selects the database by; defaults to the database in the URL")
	flags.StringVar(&opts.DatabaseClass, DatabaseClassFlag, "",
		"Trust classification of the database: ephemeral, dev, target, production or unclassified")
	flags.StringVar(&opts.AllowDatabaseInspect, AllowDatabaseInspectFlag, "",
		"Inspection of ephemeral, dev or target databases only: ask or allow")
	flags.StringSliceVar(&opts.SchemaSourceRoots, SchemaSourceRootFlag, nil,
		"Directories a declared schema may be read from; the workspace when one is configured")
	flags.StringVar(&opts.AuditLog, AuditLogFlag, "",
		"Where to append the agent audit record (default <workspace>/.ptah/agent-audit.jsonl)")

	// --auto-approve carries no environment binding, for the reason
	// `db drop-all --auto-approve` carries none: a variable exported once in a
	// shell profile is not a decision somebody made about this session.
	_ = cmdflags.DisableEnvBinding(flags, AutoApproveFlag)
	_ = cmdflags.DisableEnvBinding(flags, AllowDeleteFlag)
	_ = cmdflags.DisableEnvBinding(flags, AllowDatabaseInspectFlag)
	return opts
}

func auditPath(opts *Options, root string) string {
	if opts.AuditLog != "" {
		return opts.AuditLog
	}
	return agentaudit.DefaultPath(root)
}
