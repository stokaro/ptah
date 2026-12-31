package atlas

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/projectpolicy"
	"ptah.run/internal/schemaclean"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemamode"
)

// atlasSchemaCleanRuntime converts the inspected catalog and scopes the
// cleanup plan with the run's owners.
type atlasSchemaCleanRuntime interface {
	dbschematogo.Runtime
	selectext.Runtime
}

type atlasSchemaCleanOptions struct {
	runtime     atlasSchemaCleanRuntime
	url         string
	dryRun      bool
	format      string
	autoApprove bool
	include     []string
	// includeSource names the project file that set include; empty for a flag.
	includeSource string
	exclude       []string
	// excludeSources names where the run read each exclude selector.
	excludeSources atlasfilter.ExcludeSources
	// schemas is the selected env's `schemas`; see [atlasSchemaCleanList].
	schemas atlasSchemaCleanList
	// undecided are the schema.mode settings the selected env leaves absent
	// that a drop needs stated; see [schemamode.RefuseCleanup].
	undecided []projectpolicy.SchemaModeSetting
}

// scoped reports whether a selector narrowed the cleanup plan. A scoped run
// executes the plan itself; an unscoped run keeps the whole-database drop.
func (o atlasSchemaCleanOptions) scoped() bool {
	return len(o.include) > 0 || len(o.exclude) > 0
}

func newAtlasSchemaCleanCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	opts := atlasSchemaCleanOptions{}
	long := `Atlas OSS ` + "`atlas schema clean`" + ` command path.

Cleans user-owned schema objects through Ptah's destructive database cleanup
runtime. The implementation supports direct database URLs, dry-run planning,
explicit auto-approval, and Atlas Go-template output over the cleanup plan.`
	if !policy.IsStrictCE() {
		long += `

--include and --exclude narrow the cleanup to part of the database, using the
same selectors as ` + "`schema apply`" + `, ` + "`schema diff`" + ` and
` + "`schema inspect`" + `: --include positively selects top-level objects and
--exclude subtracts from the result. Child objects (a table's foreign keys)
ride along with their parent. A narrowed run executes exactly the changes it
printed. PostgreSQL cleans only the connected schema (public by default).
The plan names the schema and the other user schemas it leaves alone.
PostgreSQL-family scoped drops use RESTRICT: selected known dependents run
first, and the server refuses a parent when an unselected object still depends
on it. The drops run in one transaction where the server rolls schema changes
back as a unit. CockroachDB 25 and later commit each drop as it runs, so there
a failed run names the drops that ran before the failure.`
	}
	cmd := &cobra.Command{
		Use:   "clean",
		Short: "Clean database schema objects",
		Long:  long,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if policy.IsStrictCE() && cmd.Flags().Changed("dry-run") {
				return failAtlasStrictCompatGate(cmd, "ptah-compat schema clean --dry-run")
			}
			if policy.IsStrictCE() && cmd.Flags().Changed("format") {
				return failAtlasStrictCompatGate(cmd, "ptah-compat schema clean --format")
			}
			return runAtlasSchemaClean(cmd, opts, policy)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&opts.url, "url", "u", "", "Database URL to clean")
	flags.BoolVar(&opts.dryRun, "dry-run", false, "Show planned cleanup without applying it")
	flags.StringVar(&opts.format, "format", "", "Atlas Go template output format")
	flags.BoolVar(&opts.autoApprove, "auto-approve", false, "Skip interactive approval")
	if !policy.IsStrictCE() {
		flags.StringArrayVar(&opts.include, "include", nil, "Schema objects to include in the cleanup")
		flags.StringArrayVar(&opts.exclude, "exclude", nil, "Schema objects to exclude from the cleanup")
		dbcli.RefuseEmptyListEnv(flags, "include", dbcli.OmittedInclude)
		dbcli.RefuseEmptyListEnv(flags, "exclude", dbcli.OmittedExclude)
	}
	if err := cmdflags.DisableEnvBinding(flags, "auto-approve"); err != nil {
		panic(err)
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("name the database with -u/--url"))
	return cmd
}

// errAtlasServerCleanSelectors refuses --include and --exclude on a URL naming
// no database, before anything is dropped.
var errAtlasServerCleanSelectors = errors.New(
	"--include and --exclude are not supported when the URL names no database; " +
		"schema clean drops every user database of the server, so name a database in the URL to clean part of one")

//nolint:gocognit,gocyclo // Keep scope and confirmation checks beside the destructive operation.
func runAtlasSchemaClean(
	cmd *cobra.Command,
	opts atlasSchemaCleanOptions,
	policy atlascompatpolicy.Policy,
) error {
	// Before every early return: a malformed value is refused on every run,
	// not only on one that reaches a whole server.
	serverClean, err := schemaclean.ResolveServerCleanPolicy()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	unmatchedPolicy, err := resolveUnmatchedCleanPolicy()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.runtime, err = atlasRuntime(cmd.Context(), []string{opts.url}, "")
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatOutput := cmd.Flags().Changed("format")
	projectCfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if loaded {
		opts.url = dbcli.EffectiveString(
			cmd,
			"url",
			opts.url,
			projectCfg.StringValue(projectconfig.StringDatabaseURL),
		)
		formatValue := projectCfg.StringValue(projectconfig.StringFormatSchemaClean)
		opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
		formatOutput = formatOutput || formatValue.Present
		// An atlas.hcl exclude that every other schema verb honors must reach
		// the destructive one too. Ignoring it here is the dangerous direction:
		// an operator who excluded a table from their schema workflow would
		// still watch this command drop it.
		opts.exclude, opts.excludeSources = effectiveAtlasExclude(cmd, opts.exclude, projectCfg)
		// The env's include limits the destructive verb to the objects the env
		// manages, as it limits the others.
		opts.include, opts.includeSource, err = effectiveAtlasInclude(cmd, opts.include, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		// So must the schema list: what the env limits its other schema verbs to
		// bounds what this one drops.
		names, err := effectiveAtlasSchemas(cmd, nil, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		opts.schemas = atlasSchemaCleanList{names: names, origin: atlasEnvOrigin(projectCfg), env: projectCfg.EnvName}
		opts.undecided = atlasschema.UndecidedSchemaObjects(projectCfg.Schema.Mode)
	}
	if policy.IsStrictCE() && formatOutput {
		return failAtlasStrictCompatGate(cmd, "ptah-compat schema clean --format")
	}
	if formatOutput && strings.TrimSpace(opts.format) == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--format must not be empty"))
	}
	if formatOutput {
		if err := atlasreport.ValidateSchemaCleanTemplate(opts.format); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	// Selector syntax is checked before the database is contacted, so a
	// malformed pattern cannot half-clean a database on its way to failing.
	if err := atlasfilter.ValidateResourceIncludeSelectors(opts.include, opts.runtime.Selections()); err != nil {
		return cmdutil.Fail(cmd, atlasIncludeError(opts.includeSource, err))
	}
	if err := atlasfilter.ValidateExcludeSelectors(opts.exclude, opts.runtime.Selections()); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Absent and empty are different answers on this verb. The pinned community
	// binary refuses an absent --url with the plural spelling, but lets
	// `--url ""` through to the client layer, which answers
	// `sql/sqlclient: missing driver` -- the behavior of a check that asks
	// whether the flag was given, not what it holds. The project-config value is
	// already folded into opts.url above, so a url from atlas.hcl satisfies this
	// exactly as a flag does. See internal/cli/atlas/compat_url_diagnostic.go.
	if !cmd.Flags().Changed("url") && strings.TrimSpace(opts.url) == "" {
		return cmdutil.Fail(cmd, atlasRequiredURLError(atlasRequiredURLPlural))
	}
	if err := atlasDatabaseURLDiagnostic(contextOrBackground(cmd), opts.url); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	conn, err := dbschema.ConnectToServer(connectCtx, opts.url)
	cancel()
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --url: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)
	// A whole server is cleaned database by database; a selector would have to
	// say which databases and which objects inside them it keeps, and a
	// selector this command ignored would drop what it named
	// (stokaro/ptah#3789).
	if schemaclean.IsServer(conn) && opts.scoped() {
		return cmdutil.Fail(cmd, errAtlasServerCleanSelectors)
	}
	if err := opts.schemas.refuseSchema(cmd.Context(), cmd.ErrOrStderr(), conn); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	plan, err := inspectAtlasSchemaCleanPlan(cmd.Context(), policy, conn, opts.runtime)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	plan, unmatched, err := narrowAtlasSchemaCleanPlan(cmd.Context(), opts, conn, plan)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := unmatchedPolicy.check(cmd, opts, conn, plan, unmatched); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := schemamode.RefuseCleanup(opts.undecided, atlasSchemaCleanedObjects(plan)); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A dry run is refused too: the refusal lists what the cleanup would
	// drop, so it answers what the dry run was asked.
	if err := serverClean.Refuse(conn.Info(), plan); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// So is a plan that keeps an object the server drops with one it lists:
	// the run refuses it before it drops anything, and a dry run that printed
	// the plan would promise a run that does not happen.
	if !opts.scoped() && !policy.IsStrictCE() && !schemaclean.IsServer(conn) {
		if err := schemaclean.ValidateFullCleanup(cmd.Context(), conn); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if err := schemaclean.RefuseCollateralDrops(cmd.Context(), conn, plan); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if formatOutput && !opts.dryRun {
		if err := validateAtlasSchemaCleanActualFormat(opts, conn, plan); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	scope, err := schemaclean.ScopeDescription(cmd.Context(), conn)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if scope != "" {
		output := cmd.OutOrStdout()
		if formatOutput {
			output = cmd.ErrOrStderr()
		}
		fmt.Fprintln(output, scope)
	}
	if formatOutput && opts.dryRun {
		rendered, err := renderAtlasSchemaCleanFormat(opts, conn, plan, false)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		fmt.Fprint(cmd.OutOrStdout(), rendered)
	} else if !formatOutput {
		printAtlasSchemaCleanPlan(cmd.OutOrStdout(), opts, conn, plan)
	}
	if opts.dryRun {
		return nil
	}

	ok := true
	switch {
	case len(plan.Changes) == 0:
		// Nothing to confirm. A confirmation prompt is the price of a
		// destructive act, so an empty plan skips both confirmation and apply.
		//
		// It is also the community binary's behavior, measured on an empty
		// SQLite database with no --auto-approve and no terminal: it prints
		// `Nothing to drop` and exits 0, where this binary asked for the
		// confirmation phrase and exited 1 when it could not read one. A CI
		// step cleaning an already-clean dev database is the ordinary case, and
		// it worked under one binary and failed under the other.
		if !formatOutput {
			fmt.Fprintln(cmd.OutOrStdout(), "Nothing to drop.")
		}
	case opts.autoApprove:
		if !formatOutput {
			fmt.Fprintln(cmd.OutOrStdout(), "Auto-approval enabled; skipping interactive confirmation.")
			fmt.Fprintln(cmd.OutOrStdout())
		}
	default:
		if formatOutput {
			rendered, err := renderAtlasSchemaCleanFormat(opts, conn, plan, false)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			fmt.Fprint(cmd.OutOrStdout(), rendered)
			fmt.Fprintln(cmd.OutOrStdout())
		}
		var err error
		ok, err = promptAtlasSchemaCleanConfirmation(cmd.OutOrStdout(), cmd.InOrStdin())
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if !ok {
		return nil
	}

	if len(plan.Changes) > 0 {
		if err := applyAtlasSchemaClean(cmd, opts, policy, conn, plan); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if formatOutput {
		rendered, err := renderAtlasSchemaCleanFormat(opts, conn, plan, true)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		fmt.Fprint(cmd.OutOrStdout(), rendered)
		return nil
	}
	fmt.Fprintln(cmd.OutOrStdout(), "Schema clean completed successfully.")
	if scope != "" {
		fmt.Fprintln(cmd.OutOrStdout(), scope)
	}
	return nil
}

// narrowAtlasSchemaCleanPlan keeps the part of an inspected plan this run drops:
// inside the env's schema list, and selected by --include and --exclude. It
// returns the exclude selectors that name no object of the plan.
func narrowAtlasSchemaCleanPlan(
	ctx context.Context,
	opts atlasSchemaCleanOptions,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
) (schemaclean.Plan, []string, error) {
	plan, err := opts.schemas.limit(ctx, conn, plan)
	if err != nil || !opts.scoped() {
		return plan, nil, err
	}
	return scopeAtlasSchemaCleanPlan(plan, opts.scope(conn), conn.Info().Dialect)
}

// scope is the selection of the run, as its selectors read the names conn
// reports.
func (o atlasSchemaCleanOptions) scope(conn *dbschema.DatabaseConnection) atlasfilter.Scope {
	return atlasfilter.Scope{
		Include:               o.include,
		IncludeSource:         o.includeSource,
		Exclude:               o.exclude,
		ExcludeSources:        o.excludeSources,
		DefaultSchema:         conn.Info().Schema,
		RealmRelativePatterns: schemacompare.ConnectionIsRealmScoped(conn.Info()),
		Selections:            o.runtime.Selections(),
		NameFolding:           conn.Info().NameFolding,
	}
}

// applyAtlasSchemaClean destroys what the plan describes.
//
// A full-mode unscoped run keeps the whole-database drop, which is what it has
// always been and what the writer's DropAllTables implements. Scoped and strict
// runs, and a whole server narrowed by the env's schema list, execute the
// validated plan itself: selectors and the list must not be cosmetic, and
// strict mode must not re-inventory and destroy an object that appeared while
// the operator was reading the confirmation prompt.
func applyAtlasSchemaClean(
	cmd *cobra.Command,
	opts atlasSchemaCleanOptions,
	policy atlascompatpolicy.Policy,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
) error {
	if policy.IsStrictCE() {
		return schemaclean.ApplyPlanWithOptions(
			cmd.Context(),
			conn,
			plan,
			schemaclean.ApplyPlanOptions{ValidateBeforeExecute: func(executor catalog.SchemaExecutor) error {
				validationConn := conn
				if executor != nil {
					validationConn = conn.WithExecutor(executor)
				}
				fresh, err := inspectAtlasSchemaCleanPlan(cmd.Context(), policy, validationConn, opts.runtime)
				if err != nil {
					return err
				}
				// Narrowed as the confirmed plan was, or the objects the run
				// keeps read as a change.
				fresh, _, err = narrowAtlasSchemaCleanPlan(cmd.Context(), opts, validationConn, fresh)
				if err != nil {
					return err
				}
				if !slices.Equal(plan.Objects, fresh.Objects) || !slices.Equal(plan.Changes, fresh.Changes) {
					return errors.New("schema changed after cleanup confirmation; rerun schema clean and review the new plan")
				}
				return nil
			}},
		)
	}
	if opts.scoped() || (schemaclean.IsServer(conn) && !opts.schemas.empty()) {
		return schemaclean.ApplyPlan(cmd.Context(), conn, plan)
	}
	return schemaclean.Apply(cmd.Context(), conn)
}

func inspectAtlasSchemaCleanPlan(
	ctx context.Context,
	policy atlascompatpolicy.Policy,
	conn *dbschema.DatabaseConnection,
	runtime dbschematogo.Runtime,
) (schemaclean.Plan, error) {
	inspectOpts := schemaclean.InspectOptions{}
	if policy.IsStrictCE() {
		inspectOpts.ValidateSchema = func(schema *catalog.Database) error {
			owned := schemaclean.SnapshotWithinWriterScope(
				schema,
				conn.Info().Dialect,
				conn.Info().Schema,
			)
			converted, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, owned, conn.Info().Dialect, runtime)
			if err != nil {
				return err
			}
			return policy.ValidateSchemaCleanSnapshot(converted)
		}
	}
	plan, err := schemaclean.InspectWithOptions(ctx, conn, inspectOpts)
	if err != nil {
		return schemaclean.Plan{}, err
	}
	for _, object := range plan.Objects {
		if err := policy.ValidateSchemaCleanObject(atlascompatpolicy.LiveSchemaObject{
			Kind:             object.Type,
			Name:             object.Name,
			ImplicitSequence: object.Implicit,
		}); err != nil {
			return schemaclean.Plan{}, err
		}
	}
	return plan, nil
}

func printAtlasSchemaCleanPlan(
	out io.Writer,
	opts atlasSchemaCleanOptions,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
) {
	if opts.dryRun {
		fmt.Fprintf(out, "[DRY RUN] Would clean schema objects from database %s\n", dburldisplay.Format(opts.url))
	} else {
		fmt.Fprintf(out, "Cleaning schema objects from database %s\n", dburldisplay.Format(opts.url))
	}
	fmt.Fprintf(out, "Connected to %s database successfully.\n", conn.Info().Dialect)
	fmt.Fprintf(out, "Planned cleanup changes: %d\n", len(plan.Changes))
	for _, change := range plan.Changes {
		fmt.Fprintf(out, "- %s\n", change.Summary())
	}
	if opts.dryRun {
		fmt.Fprintln(out, "[DRY RUN] No changes were applied.")
	}
}

func renderAtlasSchemaCleanFormat(
	opts atlasSchemaCleanOptions,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
	applied bool,
) (string, error) {
	report := atlasreport.NewSchemaClean(atlasreport.SchemaCleanOptions{
		Driver:  conn.Info().Dialect,
		URL:     opts.url,
		DryRun:  opts.dryRun,
		Applied: applied,
		Plan:    plan,
	})
	var out bytes.Buffer
	if err := atlasreport.WriteSchemaClean(&out, opts.format, report); err != nil {
		return "", err
	}
	return out.String(), nil
}

func validateAtlasSchemaCleanActualFormat(
	opts atlasSchemaCleanOptions,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
) error {
	if _, err := renderAtlasSchemaCleanFormat(opts, conn, plan, false); err != nil {
		return err
	}
	_, err := renderAtlasSchemaCleanFormat(opts, conn, plan, true)
	return err
}

func promptAtlasSchemaCleanConfirmation(prompt io.Writer, input io.Reader) (bool, error) {
	reader := bufio.NewReader(input)
	fmt.Fprintln(prompt, "WARNING: This operation will permanently delete all supported schema objects.")
	fmt.Fprint(prompt, "Type 'DELETE EVERYTHING' to confirm this destructive operation: ")
	confirmation, err := reader.ReadString('\n')
	if err != nil {
		return false, fmt.Errorf("read schema clean confirmation: %w", err)
	}
	if strings.TrimSpace(confirmation) != "DELETE EVERYTHING" {
		fmt.Fprintln(prompt, "Schema clean canceled.")
		return false, nil
	}
	fmt.Fprint(prompt, "Last chance. Type 'YES I AM SURE' to proceed: ")
	confirmation, err = reader.ReadString('\n')
	if err != nil {
		return false, fmt.Errorf("read schema clean confirmation: %w", err)
	}
	if strings.TrimSpace(confirmation) != "YES I AM SURE" {
		fmt.Fprintln(prompt, "Schema clean canceled.")
		return false, nil
	}
	fmt.Fprintln(prompt)
	return true, nil
}
