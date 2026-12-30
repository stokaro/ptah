package atlas

import (
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/schema"
)

// newAtlasSchemaStatsCommand mirrors the native `schema stats` onto the
// Atlas-compatible surface, under the path Atlas spells it with.
//
// # Why a group with one sub-verb
//
// Atlas spells this `schema stats inspect`, so a script written against that
// surface types three words. Registering the body directly as `schema stats`
// would answer two of them and leave `inspect` looking like a stray argument,
// which is a worse failure than a missing verb: the script runs, the shell
// reports success, and the operator reads a usage error as output.
//
// # What the community binary does here
//
// Measured against the pinned CE oracle (v1.3.0), all three of these print the
// `atlas schema` group help at exit 0, byte-identical to each other:
//
//	atlas schema stats inspect        -> schema group help, exit 0
//	atlas schema stats                -> schema group help, exit 0
//	atlas schema frobnicate-nonsense  -> schema group help, exit 0   NONSENSE CONTROL
//
// The control is what makes the first two readable: an unknown subcommand of
// `schema` is swallowed into the group help rather than refused, so CE carries
// neither spelling. `schema --help` lists no `stats` either.
//
// That fixes the direction of the compatibility question. CE exits 0 here, so
// implementing the verb cannot violate rule (a) -- Ptah never exits 0 where CE
// exits 1 -- and this is a widening onto a spelling CE leaves empty
// (stokaro/ptah#1711).
//
// # One deliberate divergence
//
// Atlas rejects SQLite for this verb at runtime. Ptah does not, because Ptah's
// reader handles SQLite like any other dialect and refusing would copy a
// limitation this implementation does not have. A SQLite database answers with
// the same metric families as any other.
func newAtlasSchemaStatsCommand() *cobra.Command {
	group := &cobra.Command{
		Use:   "stats",
		Short: "Schema statistics",
		Long: `Atlas ` + "`atlas schema stats`" + ` command group.

` + "`inspect`" + ` reads a live database and emits a count of each schema object kind
in the OpenMetrics text format.`,
		SilenceErrors: true,
	}
	var selection atlasschema.InspectOptions
	inspect := schema.NewSchemaStatsCommandWithSelection(&selection)
	inspect.Use = "inspect"
	inspect.Short = "Count the objects in a live schema and emit them as OpenMetrics"
	var address string
	var schemas []string
	flags := inspect.Flags()
	flags.StringVarP(&address, "url", "u", "", "Database URL to inspect")
	registerAtlasSchemaFlag(flags, &schemas, "Schemas to count", atlascompatpolicy.Full())
	flags.StringArrayVar(&selection.Include, "include", nil, "Resources to count")
	flags.StringArrayVar(&selection.Exclude, "exclude", nil, "Resources to leave out")
	flags.String("format", "", "Unsupported for OpenMetrics output")
	// The flag exists only to explain an unsupported request. A template
	// for another command must not prevent a metrics scrape.
	if err := cmdflags.DisableEnvBinding(flags, "format"); err != nil {
		panic(err)
	}
	run := inspect.RunE
	inspect.RunE = func(cmd *cobra.Command, args []string) error {
		if err := resolveStatsSelection(cmd, address, schemas, &selection); err != nil {
			return failAtlasCommand(cmd, err)
		}
		return run(cmd, args)
	}
	group.AddCommand(inspect)
	return group
}

func resolveStatsSelection(cmd *cobra.Command, address string, schemas []string, selection *atlasschema.InspectOptions) error {
	flags := cmd.Flags()
	if flags.Changed("format") {
		return fmt.Errorf("schema stats inspect emits OpenMetrics and does not support --format. Use schema inspect for a JSON report")
	}
	resolveURL, err := useStatsAlias(flags, "url", "db-url")
	if err != nil {
		return err
	}
	resolveSchemas, err := useStatsAlias(flags, "schema", "schemas")
	if err != nil {
		return err
	}
	cfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return err
	}
	if loaded {
		address = dbcli.EffectiveString(cmd, "url", address, cfg.StringValue(projectconfig.StringDatabaseURL))
		if resolveSchemas {
			schemas, err = effectiveAtlasSchemas(cmd, schemas, cfg)
			if err != nil {
				return err
			}
		}
		selection.Exclude, selection.ExcludeSources = effectiveAtlasExclude(cmd, selection.Exclude, cfg)
		selection.Include, selection.IncludeSource, err = effectiveAtlasInclude(cmd, selection.Include, cfg)
		if err != nil {
			return err
		}
	}
	if resolveURL && (address != "" || flags.Changed("url")) {
		if err := flags.Set("db-url", address); err != nil {
			return err
		}
	}
	if resolveSchemas && len(schemas) > 0 {
		return flags.Set("schemas", dbcli.JoinSchemas(schemas))
	}
	return nil
}

// Each pair feeds one native option. Select its source before forwarding
// the value so the schema slice never needs to be reset from its help text.
func useStatsAlias(flags *pflag.FlagSet, alias, native string) (bool, error) {
	if err := cmdflags.MutuallyExclusiveOnCommandLine(flags, alias, native); err != nil {
		return false, err
	}
	if cmdflags.SetOnCommandLine(flags, alias) {
		return true, nil
	}
	if cmdflags.SetOnCommandLine(flags, native) {
		return false, nil
	}
	if flags.Changed(alias) && flags.Changed(native) {
		return false, cmdflags.ExclusiveValues(flags, alias, native)
	}
	return !flags.Changed(native), nil
}
