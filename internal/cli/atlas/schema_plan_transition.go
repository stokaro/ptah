package atlas

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/schemafile"
)

// The Atlas command names these verbs answer to. They appear verbatim in
// diagnostics, so a sub-verb's error names the command the operator ran.
const (
	atlasSchemaPlanVerb         = "atlas schema plan"
	atlasSchemaPlanNewVerb      = "atlas schema plan new"
	atlasSchemaPlanValidateVerb = "atlas schema plan validate"
	atlasSchemaPlanLintVerb     = "atlas schema plan lint"
)

// atlasSchemaPlanTransitionFlags holds the schema-state transition every
// `schema plan` verb describes: the --from database the plan applies to, the
// --to desired state, and the dev database and object filters used to compare
// them.
//
// Atlas registers the same ten transition flags on `schema plan` and on each of
// its local sub-verbs, per the published Atlas CLI reference
// (https://atlasgo.io/cli-reference, entries "atlas schema plan",
// "atlas schema plan new", "atlas schema plan validate" and
// "atlas schema plan lint", retrieved
// 2026-08-02). Registering and refusing them in one place is what stops a
// sub-verb from drifting away from the parent as flags land;
// TestAtlasSchemaPlanVerbFlagSetsMatchAtlas pins each verb's registered set
// against that published list.
type atlasSchemaPlanTransitionFlags struct {
	env           atlassource.ProjectEnv
	fromURLs      []string
	toURLs        []string
	devURL        string
	exclude       []string
	include       []string
	includeSource string
	schemas       []string
	// toSources is toURLs with the variable scope each one carries, filled only
	// when the desired state came from the project's own schema sources. The
	// plan verbs load local files directly instead of classifying, so this is
	// the only way an atlas.hcl `data "hcl_schema" { vars }` reaches them; a
	// --to the operator typed leaves it empty and keeps flag-variable
	// precedence, exactly as on `schema apply`.
	toSources []schemafile.Source
	// format is the --format Go template. Every plan verb registers the flag,
	// and rejectUnimplementedAtlasSchemaPlanFlags decides which of them acts on
	// it; see atlasPlanWriters.
	format string
	// excludeSources names the project file for the exclude selectors the
	// env supplied; see [effectiveAtlasExclude].
	excludeSources atlasfilter.ExcludeSources
	// devServerDisposable is the operator's declaration that the dev server is
	// the run's own. Each verb resolves it before its first early return.
	devServerDisposable bool
}

// registerAtlasSchemaPlanTransitionFlags registers the transition flag set
// shared by `schema plan` and its local sub-verbs. Every flag here is either
// consumed by the plan computation or declared for CLI-surface parity and
// refused by rejectUnimplementedAtlasSchemaPlanFlags.
func registerAtlasSchemaPlanTransitionFlags(flags *pflag.FlagSet, opts *atlasSchemaPlanTransitionFlags) {
	flags.StringSliceVar(&opts.fromURLs, atlasFromFlagName, nil,
		"Current state from a database, schema file or registry schema. A schema source requires --dev-url")
	flags.StringSliceVar(&opts.toURLs, "to", nil, "Desired schema state URL")
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL used by Atlas for planning")
	flags.StringArrayVar(&opts.exclude, "exclude", nil, "Schema objects to exclude from planning")
	flags.StringArrayVar(&opts.include, "include", nil, "Schema objects to include in planning")
	registerAtlasSchemaFlag(flags, &opts.schemas, "Schemas to plan when database URLs are used", atlascompatpolicy.Full())
	// Declared for CLI-surface parity and rejected loudly: see
	// rejectUnimplementedAtlasSchemaPlanFlags. --auto-approve is one exception
	// — a locally saved plan file is approved by operator review, so there is
	// no prompt for it to skip and accepting it changes nothing — and --format
	// is the other, implemented on the verbs that produce a plan document.
	flags.Bool("auto-approve", false, "Approve the plan without asking for confirmation")
	flags.String("repo", "", "URL to the schema repository")
	flags.StringVar(&opts.format, "format", "", "Atlas Go template output format")

	flags.String("lock-timeout", "", "Timeout for acquiring the database lock")
}

// resolveAtlasSchemaPlanTransitionConfig fills every transition value the
// operator did not pass explicitly from the selected atlas.hcl env, and
// returns the diff policy that env declares. verb names the invoked command
// for the one diagnostic that mentions it.
func resolveAtlasSchemaPlanTransitionConfig(
	cmd *cobra.Command,
	verb string,
	in atlasSchemaPlanTransitionFlags,
) (atlasSchemaPlanTransitionFlags, atlasschema.DiffPolicy, error) {
	policy := atlasschema.DiffPolicy{}
	projectCfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return in, policy, err
	}
	//nolint:nestif // Transition checks require a successfully loaded plan.
	if loaded {
		if atlasPlanWriters[verb] {
			in.include, in.includeSource, err = effectiveAtlasInclude(cmd, in.include, projectCfg)
			if err != nil {
				return in, policy, err
			}
		} else if err := dbcli.RefuseProjectInclude(projectCfg, verb); err != nil {
			return in, policy, err
		}
		databaseURL := projectCfg.StringValue(projectconfig.StringDatabaseURL)
		if !cmd.Flags().Changed(atlasFromFlagName) && databaseURL.Present {
			in.fromURLs = []string{databaseURL.Value}
		}
		in.toURLs = effectiveStringArray(cmd, "to", in.toURLs, projectCfg.SchemaSources)
		in.devURL = dbcli.EffectiveString(
			cmd,
			"dev-url",
			in.devURL,
			projectCfg.StringValue(projectconfig.StringDevURL),
		)
		in.exclude, in.excludeSources = effectiveAtlasExclude(cmd, in.exclude, projectCfg)
		in.schemas, err = effectiveAtlasSchemas(cmd, in.schemas, projectCfg)
		if err != nil {
			return in, policy, err
		}
		policy = atlasschema.ProjectDiffPolicy(projectCfg)
	}
	// Schema plan resolves local schema files only (LocalFilesOnly), so an env
	// whose desired state is a program's output or a composition cannot feed
	// it yet.
	if expanded := atlasExpandedDesiredState(projectCfg); loaded && !cmd.Flags().Changed("to") && expanded != "" {
		in.toURLs = []string{"env://src"}
	}
	fromProject := loaded && !cmd.Flags().Changed("to") && len(projectCfg.SchemaSources) > 0 && atlasExpandedDesiredState(projectCfg) == ""
	var scope func(string) (map[string]cty.Value, bool)
	if fromProject {
		in.toURLs, err = atlasProjectConfigSchemaURLs(cmd, in.toURLs)
		if err != nil {
			return in, policy, fmt.Errorf("atlas.hcl schema.src: %w", err)
		}
		scope = projectCfg.SchemaSourceVars
	}
	in.toSources = atlasProjectSchemaFileSources(projectCfg, in.toURLs, scope)
	if loaded {
		in.env, err = atlasSourceProjectEnv(cmd, projectCfg)
		if err != nil {
			return in, policy, err
		}
		if fromProject {
			in.env.ProjectSourceURLs = atlasProjectSourceURLs("--to", in.toURLs)
		}
	}
	return in, policy, nil
}

// validateAtlasSchemaPlanTransition checks the transition every `schema plan`
// verb needs: exactly one --from database URL and at least one local --to
// desired-state source, plus the shared refusals.
func validateAtlasSchemaPlanTransition(
	cmd *cobra.Command,
	verb string,
	transition atlasSchemaPlanTransitionFlags,
) error {
	if err := rejectUnimplementedAtlasSchemaPlanFlags(cmd, verb, transition); err != nil {
		return err
	}
	if len(transition.fromURLs) == 0 {
		return fmt.Errorf("--from is required")
	}
	if len(transition.fromURLs) > 1 {
		return fmt.Errorf("%s accepts multiple --from URLs, but Ptah plans against one target database URL", verb)
	}

	if len(transition.toURLs) == 0 {
		return errAtlasSchemaPlanMissingTo
	}
	return transition.validateSources(cmd)
}

// errAtlasSchemaPlanMissingTo reports an absent --to desired state. It is a
// sentinel rather than a fresh error so `schema plan validate` can substitute
// Atlas's own wording for exactly this case, and only this case: matching on
// "--to came back empty" instead would also swallow a missing --from, which is
// reported first and is the more useful diagnostic.
var errAtlasSchemaPlanMissingTo = errors.New("--to is required")
