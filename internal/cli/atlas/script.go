package atlas

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasscript"
	"ptah.run/internal/builtinconnectors"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/connector"
)

type scriptOptions struct {
	url   string
	file  string
	run   string
	quiet bool
}

// newAtlasScriptCommand builds `ptah-compat script`.
//
// Registered only outside the strict CE profile, and that is the whole
// placement decision. The pinned community binary does not register `script` at
// all, so under `PTAH_ATLAS_STRICT_COMPAT=1` -- which is where the conformance
// measurement runs -- this verb must not exist, or the measurement would report
// a divergence Ptah introduced. Outside it, an Atlas Pro user's scripts keep
// working under ptah-compat, which is what stokaro/ptah#951 asks for
// (stokaro/ptah#1017).
func newAtlasScriptCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "script",
		Short: "Run a declared data operation",
		Long: `Run a data operation declared in HCL: a masked report, a transactional
mutation, or a batched loop.

A query script runs checked SELECT statements in an isolated session.
An exec script opens one transaction. A loop opens one per batch. If a
step fails, check the reported steps before retrying. MySQL and MariaDB
can commit before DDL and ClickHouse cannot undo statements.

Masks rewrite values on the way out: REDACT, PARTIAL, HASH and REPLACE, applied
in declaration order with the first match winning.

The surface is reproduced from published information. Where that material is
silent the script is refused by name rather than run on a guess, because a data
operation accepted with a meaning nobody stated is the one that changes the
wrong rows quietly.`,
		RunE: runAtlasGroupHelp,
	}

	opts := scriptOptions{}
	for _, kind := range []atlasscript.Kind{
		atlasscript.KindLoop, atlasscript.KindQuery, atlasscript.KindExec,
	} {
		cmd.AddCommand(newAtlasScriptKindCommand(kind, &opts))
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func newAtlasScriptKindCommand(kind atlasscript.Kind, opts *scriptOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   string(kind),
		Short: "Run a declared " + string(kind) + " script",
		Long:  "Run a declared " + string(kind) + " script from --file against --url.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAtlasScript(cmd, kind, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.url, "url", "", "Database URL the script runs against (required)")
	flags.StringVar(&opts.file, "file", "", "HCL file declaring the script (required)")
	flags.StringVar(&opts.run, "run", "", "Name of the script to run; required when the file declares more than one")
	flags.BoolVar(&opts.quiet, "quiet", false, "Print only the script's product, not the per-step report")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runAtlasScript(cmd *cobra.Command, kind atlasscript.Kind, opts *scriptOptions) error {
	if opts.file == "" {
		return failAtlasCommand(cmd, fmt.Errorf(`required flag(s) "file" not set`))
	}
	if opts.url == "" {
		return failAtlasCommand(cmd, fmt.Errorf(`required flag(s) "url" not set`))
	}

	data, err := os.ReadFile(opts.file) // #nosec G304 -- the operator named this file
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("read --file: %w", err))
	}
	scripts, err := atlasscript.Parse(data, opts.file)
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	script, err := selectScript(scripts, kind, opts.run)
	if err != nil {
		return failAtlasCommand(cmd, err)
	}

	conn, err := dbschema.ConnectToDatabase(cmd.Context(), opts.url)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("connect to --url: %w", err))
	}
	defer func() { _ = conn.Close() }()
	runOpts := atlasscript.RunOptions{Dialect: conn.Info().Dialect, ServerVersion: conn.Info().Version,
		Out:                 cmd.OutOrStdout(),
		RowCountsUnreported: rowCountsUnreported(conn.Info().Dialect),
		Driver:              scriptDriver(conn.Info().Dialect),
	}
	if !opts.quiet {
		runOpts.Report = cmd.ErrOrStderr()
	}
	if script.Kind == atlasscript.KindQuery {
		runOpts.ProviderReadOnly = !conn.Info().Provider.IsZero()
		// A nontransactional driver uses the script's SQL validation and a
		// disposable session. It cannot provide a read-only transaction.
		readOnly := true
		if service, ok := builtinconnectors.Registry().Lookup(platform.NormalizeDialect(conn.Info().Dialect)); ok {
			readOnly = service.Transactional()
		}
		err := conn.WithIsolatedQuerySession(cmd.Context(), &sql.TxOptions{ReadOnly: readOnly}, func(q dbschema.IsolatedQueryer) error {
			_, err := atlasscript.RunQuery(cmd.Context(), q, script, runOpts)
			return err
		})
		return reportScriptResult(cmd, err)
	}
	statements, release, err := conn.OperatorStatements()
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	defer func() { _ = release() }()
	return runSelectedScript(cmd, statements, script, runOpts)
}

// rowCountsUnreported reports whether the driver for dialect answers a write
// with a row count it did not measure, as the engine's descriptor states it
// (descriptor.Scripts.RowCountsUnmeasured). A script then reads the count as
// unreported, so expect_rows is refused rather than judged against it.
//
// An engine only an executable provider serves has no descriptor. Its
// statement handle states the fact for each statement instead: the provider
// reports a row count only when its engine measured one, and without it
// sql.Result.RowsAffected is an error, which a script reads as unreported.
func rowCountsUnreported(dialect string) bool {
	described, _ := platform.Lookup(dialect)
	return described.Scripts.RowCountsUnmeasured
}

// scriptDriver is what the connector of dialect knows about the values its
// driver scans. An engine only an executable provider serves has no connector,
// and its statement handle hands every value over as the provider reports it.
func scriptDriver(dialect string) atlasscript.Driver {
	if service, ok := builtinconnectors.Registry().Lookup(platform.NormalizeDialect(dialect)); ok {
		return service
	}
	return connector.Base{}
}

// runSelectedScript dispatches on the kind the block declared.
func runSelectedScript(
	cmd *cobra.Command, conn dbschema.OperatorStatements, script atlasscript.Script, runOpts atlasscript.RunOptions,
) error {
	ctx := cmd.Context()
	switch script.Kind {
	case atlasscript.KindExec:
		_, err := atlasscript.RunExec(ctx, conn, script, runOpts)
		return reportScriptResult(cmd, err)
	case atlasscript.KindLoop:
		outcome, err := atlasscript.RunLoop(ctx, conn, script, runOpts)
		if outcome.Batches > 0 && errors.Is(err, atlasscript.ErrConditionFalse) {
			return failAtlasCommand(cmd, err)
		}
		return reportScriptResult(cmd, err)
	default:
		return failAtlasCommand(cmd, fmt.Errorf("unsupported script kind %q", script.Kind))
	}
}

// reportScriptResult separates a guard that held from a script that failed.
//
// A condition that does not hold is the script working -- a purge guarded by
// "only if there is something to purge" and finding nothing did its job -- so
// it exits 0 with a sentence rather than as a failure. Anything else is a
// failure and exits like one.
func reportScriptResult(cmd *cobra.Command, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, atlasscript.ErrConditionFalse) {
		fmt.Fprintf(cmd.ErrOrStderr(), "%s\nNothing to do.\n", err)
		return nil
	}
	return failAtlasCommand(cmd, err)
}

// selectScript picks the script to run, and refuses rather than guessing when
// the file holds more than one of the requested kind.
//
// Guessing here would run a data operation the operator did not name. --run is
// how they name it, and the refusal lists what is available so they can.
func selectScript(scripts []atlasscript.Script, kind atlasscript.Kind, name string) (atlasscript.Script, error) {
	matching := make([]atlasscript.Script, 0, len(scripts))
	for _, script := range scripts {
		if script.Kind != kind {
			continue
		}
		if name != "" && script.Name != name {
			continue
		}
		matching = append(matching, script)
	}

	switch len(matching) {
	case 1:
		return matching[0], nil
	case 0:
		if name != "" {
			return atlasscript.Script{}, fmt.Errorf(
				"the file declares no %s script named %q (it declares: %s)",
				kind, name, describeScripts(scripts))
		}
		return atlasscript.Script{}, fmt.Errorf(
			"the file declares no %s script (it declares: %s)", kind, describeScripts(scripts))
	default:
		return atlasscript.Script{}, fmt.Errorf(
			"the file declares %d %s scripts; name one with --run (it declares: %s)",
			len(matching), kind, describeScripts(scripts))
	}
}

func describeScripts(scripts []atlasscript.Script) string {
	if len(scripts) == 0 {
		return "nothing"
	}
	described := make([]string, 0, len(scripts))
	for _, script := range scripts {
		described = append(described, fmt.Sprintf("%s %q", script.Kind, script.Name))
	}
	return strings.Join(described, ", ")
}
