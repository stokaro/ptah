package atlas

import (
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/migrator"
)

// verifiedAtlasSchemaPlan is a plan file that has been read and checked against
// the transition it claims to describe.
type verifiedAtlasSchemaPlan struct {
	// plan is the plan document exactly as read.
	plan atlasschema.PlanFile
	// dialect is the --from target's dialect, established while the plan was
	// being checked against that database. A caller that needs to split or
	// analyze the plan's SQL needs it and must not re-derive it from the URL:
	// what the connection reports is what the checks above ran under.
	dialect string
	// runtime is the runtime the plan was read, planned and replayed with: the
	// bundled one, extended with the provider of every engine the transition
	// names. A caller analyzing the plan's SQL uses it, so a provider that
	// serves the target's engine splits and judges that SQL too.
	runtime *engine.Runtime
}

// verifyAtlasSchemaPlanFile reads the plan file named by file and runs the two
// checks `schema apply --plan` runs before it touches the target:
//
//  1. the plan's recorded from-fingerprint must match the live --from database,
//     for the plans whose fingerprints Ptah can recompute; and
//  2. the plan's statements, replayed on a dev database seeded from the
//     target's current schema, must reach the --to desired state.
//
// It is one function rather than one per verb because every verb that reads a
// plan file has to answer the same question before it may say anything about
// that plan. `schema plan validate` exists to answer it; `schema plan lint`
// reports on statements whose meaning depends on it, and a lint report about a
// plan that does not describe this transition would describe a change nobody
// is about to make. A second copy of these checks would be free to be weaker
// than this one, which is the failure mode worth designing out.
//
// The target database is never written: the replay happens on the dev database,
// and the simulation refuses a dev URL that resolves to the target or to a
// --to source.
//
// Call it after [validateAtlasSchemaPlanTransition] has accepted the same
// transition. It reads transition.fromURLs[0] directly, because "exactly one
// --from database URL" is that validator's answer and re-deriving it here would
// be a second sentence with the same job.
//
// devServerDisposable is the operator's declaration that the dev server is the
// run's own, which the verb resolves before its first early return.
func verifyAtlasSchemaPlanFile(
	cmd *cobra.Command,
	verb,
	file string,
	transition atlasSchemaPlanTransitionFlags,
	devServerDisposable bool,
	policy atlasschema.DiffPolicy,
) (verifiedAtlasSchemaPlan, error) {
	runtime, err := atlasRuntime(cmd.Context(), append(slices.Clone(transition.fromURLs), transition.toURLs...), transition.devURL)
	if err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}
	planPath, err := atlasSchemaPlanFilePath(verb, file)
	if err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}
	plan, planFormat, err := atlasschema.ReadPlanDocument(cmd.Context(), runtime, planPath)
	if err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToServer(connectCtx, transition.fromURLs[0])
	if err != nil {
		return verifiedAtlasSchemaPlan{}, fmt.Errorf("connect to --from: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)
	plan, err = plan.ForPlanSession(cmd.Context(), runtime, conn.Info())
	if err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}

	desiredSet := classifiedAtlasApplyTo(cmd.Context(), atlasSchemaApplyOptions{toURLs: transition.toURLs}, atlassource.ProjectEnv{})
	if err := atlasschema.RefuseServerDevDatabase(cmd.Context(), conn.Info(), transition.devURL, desiredSet, runtime.HCL()); err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}
	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}
	schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(transition.devURL, transition.fromURLs[0], "from")
	// The sources rather than the URLs: a desired state the env selected
	// through `data "hcl_schema"` carries that block's vars, and the plan verbs
	// load local files directly instead of classifying them.
	desired, err := schemafile.LoadSources(cmd.Context(), atlasSchemaPlanSources(transition), schemafile.Options{
		Contexts: runtime, DatabaseURL: conn.Info().URL,
		YAML:                  runtime.YAML(),
		SQL:                   runtime.SQL(),
		HCL:                   runtime.HCL(),
		CoverageVocabulary:    runtime.CoverageVocabulary(),
		Relations:             featureselect.RelationsOf(runtime),
		Dialect:               conn.Info().Dialect,
		NameFolding:           conn.Info().NameFolding,
		IgnoreUnknownHCLNames: true,
		SQLTypeNames:          sqlschema.EngineTypeNames,
		SchemaScope:           schemaScope,
		SchemaScopeFlag:       schemaScopeFlag,
		Vars:                  schemaVars,
	})
	if err != nil {
		return verifiedAtlasSchemaPlan{}, fmt.Errorf("load --to schema: %w", err)
	}

	// The from-state gate, on the same terms as `schema apply --plan`: the
	// fingerprint SHAPE never decides whether a check runs, because the
	// `sha256:<hex>` derivation is public and forgeable. A JSON plan is always
	// checked; an HCL plan only when its recorded fingerprint is one Ptah can
	// recompute, and the replay below covers the rest either way.
	if planFormat == atlasschema.PlanFormatJSON || atlasschema.IsNativeFingerprint(plan.FromFingerprint) {
		verified, err := atlasschema.VerifyPlanTarget(cmd.Context(), conn, plan, runtime)
		if err != nil {
			return verifiedAtlasSchemaPlan{}, err
		}
		plan = verified
	}

	// Use the saved units and their owner requirements throughout rehearsal.
	statements := plan.StatementSQL()
	if err := rehearseAtlasSchemaApplyPlan(cmd, conn, rehearsePlanParams{
		schemas: plan.Schemas, diffPolicy: policy,
		runtime:      runtime,
		transactions: plan.OwnerTransactions(),
		// Never skip the replay: a matching from-fingerprint says the plan was
		// computed against this database, not that its statements reach --to,
		// and the second question is the one these verbs exist to answer.
		policy:         rehearseAlways,
		format:         planFormat,
		statements:     statements,
		desired:        desired,
		include:        plan.Include,
		supportSchemas: plan.SupportSchemas,
		exclude:        plan.Exclude,
		// The replay answers "do these statements reach --to", not "do they
		// apply under a particular transaction mode": Atlas registers no
		// --tx-mode on these sub-verbs, so there is no operator input to honor,
		// and wrapping the replay in a transaction would refuse plans that
		// apply cleanly (PostgreSQL CREATE INDEX CONCURRENTLY is the standing
		// example). A plan that needs a specific transaction mode still gets
		// that verdict, loudly, from `schema apply --plan --tx-mode`.
		txMode: migrator.MigrationTxModeNone,
		devURL: transition.devURL,
		// targetURL and desiredURLs are what let the simulation refuse a
		// --dev-url that resolves to something it must not destroy: a dev
		// database is reset before the plan is replayed on it. Dropping
		// targetURL turns these verbs into ones that silently migrate and empty
		// the target and still exit 0 — measured, so it is pinned by
		// TestSchemaPlanValidateLeavesTheTargetDatabaseUnchanged.
		//
		// desiredURLs cannot collide today, because --to is restricted to local
		// schema files here and a dev URL is a database URL. It is passed anyway
		// so the guard already holds if --to ever accepts a database URL; that
		// is why there is no mutation for it — nothing could kill one.
		targetURL:           transition.fromURLs[0],
		desiredURLs:         transition.toURLs,
		devServerDisposable: devServerDisposable,
	}); err != nil {
		return verifiedAtlasSchemaPlan{}, err
	}
	return verifiedAtlasSchemaPlan{plan: plan, dialect: conn.Info().Dialect, runtime: runtime}, nil
}

// atlasSchemaPlanFilePath resolves a --file URL to a local plan-file path.
// Registry URLs are rejected the same way `schema apply --plan` rejects them:
// Ptah has no plan registry, and the open replacement is a local file. verb
// names the invoked command so a sub-verb's diagnostic points at the command
// the operator actually ran.
func atlasSchemaPlanFilePath(verb, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if strings.Contains(trimmed, "://") && !fileurl.Is(trimmed) {
		return "", fmt.Errorf("%s accepts registry plan URLs like %q, but Ptah has no plan registry; "+
			"pass a local plan file saved by `schema plan` as --file file://<path>", verb, raw)
	}
	path, err := schemafile.LocalFilePath(trimmed)
	if err != nil {
		return "", fmt.Errorf("--file %q: %w", raw, err)
	}
	return path, nil
}

// requireAtlasSchemaPlanFile refuses a plan-file verb invoked without one.
func requireAtlasSchemaPlanFile(verb, file string) error {
	if strings.TrimSpace(file) != "" {
		return nil
	}
	return fmt.Errorf("--file is required: %s reads an existing plan file", verb)
}

// rejectAtlasSchemaPlanFileExclude refuses flag-supplied --exclude on a verb
// that reads a plan file.
//
// A JSON plan records the exclude patterns it was computed with and the Atlas
// `.plan.hcl` shape cannot record them at all, so honoring flag-supplied
// patterns would compare the plan against a state it never described. Refusing
// beats quietly answering for the wrong transition.
func rejectAtlasSchemaPlanFileExclude(cmd *cobra.Command, verb string) error {
	if !cmd.Flags().Changed("exclude") {
		return nil
	}
	return fmt.Errorf(
		"%s accepts --exclude, but a plan file records the exclude patterns it was computed with "+
			"(and the Atlas .plan.hcl format records none at all), so flag-supplied patterns would verify "+
			"a different transition than the plan describes", verb)
}
