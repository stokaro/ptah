// Command capmatrix is the driver for Ptah's tiered capability-matrix
// pipeline (stokaro/ptah#1341).
//
// The matrix command builds the CI matrix from the release lines in
// internal/capabilityprobe. The presets command checks that each line names
// a capability preset. For one cell, docker-args prints the server arguments
// and provision identifies the action for a server that needs one. The
// suite-env command prints the integration runner's environment. Use
// suite-skip to see why a cell has no integration target.
//
// The probe command runs one cell. The record command adds the integration
// suite result to that probe. The report command aggregates the cells and
// fails if a declared cell has no result. The markdown command prints the
// documentation matrix. The status command writes the tracked capability
// status file and its badges.
//
//	capmatrix matrix
//	capmatrix probe --cell postgres-17 --result results/postgres-17.json
//	capmatrix record --cell postgres-17 --probe-result results/postgres-17.json \
//	    --suite-exit 0 --suite-report-dir reports --result results/postgres-17.json
//	capmatrix report --tier 2 --results results
//	capmatrix markdown
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/internal/capabilityprobe"
	"ptah.run/internal/capmatrix"
)

func main() {
	if err := newCommand().Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "capmatrix: %v\n", err)
		os.Exit(1)
	}
}

func newCommand() *cobra.Command {
	root := &cobra.Command{
		Use:           "capmatrix",
		Short:         "Drive the tiered capability-matrix pipeline",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(
		newMatrixCommand(), newMarkdownCommand(), newPresetsCommand(),
		newDockerArgsCommand(), newProvisionCommand(), newSuiteEnvCommand(),
		newSuiteSkipCommand(),
		newProbeCommand(), newRecordCommand(), newReportCommand(),
		newStatusCommand(),
	)
	return root
}

// newPresetsCommand fails when a declared release line has no measured
// capability preset. It is its own job rather than part of `matrix` because
// `matrix` feeds the fan-out: a matrix step that failed on a preset gap would
// skip every cell, and a tier that produced no cells reads as a tier with no
// failures.
func newPresetsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "presets",
		Short: "Check that every declared release line names a capability preset",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			gaps := capabilityprobe.PresetGaps()
			fmt.Fprintf(cmd.OutOrStdout(), "checked %d declared release lines; %d name no capability preset\n",
				len(capabilityprobe.Cells), len(gaps))
			for _, gap := range gaps {
				fmt.Fprintf(cmd.OutOrStdout(), "  %s\n", gap)
			}
			return errors.Join(gaps...)
		},
	}
}

// newMatrixCommand prints the fan-out both tiers consume.
//
// --ids exists because of a measured refusal. The first run of this pipeline
// passed the whole cell objects through a job output, and the runner answered
// "Skip output 'cells' since it may contain secret" — the throwaway container
// credentials in each cell's URL are enough to trip it. The output was silently
// empty, the strategy produced zero jobs, and only the reporting job's census
// caught it. So what crosses a job boundary is now a list of ids, and anything
// carrying a credential is asked for by id inside the job that needs it.
func newMatrixCommand() *cobra.Command {
	var ids bool
	cmd := &cobra.Command{
		Use:   "matrix",
		Short: "Print the CI matrix derived from the declared release lines",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			matrix := capabilityprobe.CIMatrix()
			if err := matrix.Validate(); err != nil {
				return err
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			if ids {
				return encoder.Encode(matrix.IDs())
			}
			encoder.SetIndent("", "  ")
			return encoder.Encode(matrix)
		},
	}
	cmd.Flags().BoolVar(&ids, "ids", false, "print only the runnable cell ids, as the JSON array a matrix strategy consumes")
	return cmd
}

// newDockerArgsCommand prints how to start one cell's server, one argument per
// line, for a shell to read into an array.
func newDockerArgsCommand() *cobra.Command {
	var cellID string
	cmd := &cobra.Command{
		Use:   "docker-args",
		Short: "Print the docker run arguments that start one cell's server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cell, err := runnableCell(cellID)
			if err != nil {
				return err
			}
			arguments, err := capabilityprobe.ResolveDockerRun(cmd.Context(), cell)
			if err != nil {
				return fmt.Errorf("resolve container image for %s: %w", cell.ID, err)
			}
			for _, argument := range arguments {
				fmt.Fprintln(cmd.OutOrStdout(), argument)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id")
	return cmd
}

// newProvisionCommand prints the repository action that starts one cell's
// server, and nothing at all when its docker run arguments start it.
//
// A workflow asks before it starts the server, and runs the named action in
// place of docker run. The output is empty-or-name so the workflow can branch
// on it with no parsing, the way it branches on suite-skip.
func newProvisionCommand() *cobra.Command {
	var cellID string
	cmd := &cobra.Command{
		Use:   "provision",
		Short: "Print the repository action that starts one cell's server, if docker run cannot",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cell, err := runnableCell(cellID)
			if err != nil {
				return err
			}
			if cell.Provision != "" {
				fmt.Fprintln(cmd.OutOrStdout(), cell.Provision)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id")
	return cmd
}

// newSuiteEnvCommand prints the environment the integration runner needs for
// one cell, in the KEY=VALUE form GITHUB_ENV accepts.
func newSuiteEnvCommand() *cobra.Command {
	var cellID string
	cmd := &cobra.Command{
		Use:   "suite-env",
		Short: "Print the integration runner's environment for one cell",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cell, err := runnableCell(cellID)
			if err != nil {
				return err
			}
			if cell.SuiteDatabase == "" || cell.SuiteURLEnv == "" || cell.SuiteURL == "" {
				return fmt.Errorf("cell %s has no integration-runner target", cell.ID)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "CAPMATRIX_SUITE_DATABASE=%s\n", cell.SuiteDatabase)
			fmt.Fprintf(cmd.OutOrStdout(), "%s=%s\n", cell.SuiteURLEnv, cell.SuiteURL)
			if cell.SuiteCleanupURLEnv != "" {
				fmt.Fprintf(cmd.OutOrStdout(), "%s=%s\n", cell.SuiteCleanupURLEnv, cell.SuiteCleanupURL)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id")
	return cmd
}

// newSuiteSkipCommand prints the cell's reason for having no integration-runner
// target, and nothing at all when it has one.
//
// The nightly job asks before it wires the runner, so a probe-only cell is
// skipped by declaration rather than by a step failing and being tolerated. The
// output is empty-or-reason so a workflow can branch on it with no parsing.
func newSuiteSkipCommand() *cobra.Command {
	var cellID string
	cmd := &cobra.Command{
		Use:   "suite-skip",
		Short: "Print why one cell has no integration-runner target, if it has none",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cell, err := runnableCell(cellID)
			if err != nil {
				return err
			}
			if cell.SuiteSkip != "" {
				fmt.Fprintln(cmd.OutOrStdout(), cell.SuiteSkip)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id")
	return cmd
}

func newMarkdownCommand() *cobra.Command {
	var (
		compact bool
		presets bool
		keys    bool
	)
	cmd := &cobra.Command{
		Use:   "markdown",
		Short: "Print the documentation version matrix",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			chosen := 0
			for _, flag := range []bool{compact, presets, keys} {
				if flag {
					chosen++
				}
			}
			if chosen > 1 {
				return errors.New("--compact, --presets and --keys print different tables; pass one")
			}
			switch {
			case keys:
				capabilityprobe.WriteCapabilityKeyMarkdown(cmd.OutOrStdout())
			case presets:
				capabilityprobe.WritePresetMarkdown(cmd.OutOrStdout())
			case compact:
				capabilityprobe.WriteMatrixSummary(cmd.OutOrStdout())
			default:
				capabilityprobe.WriteMatrixMarkdown(cmd.OutOrStdout())
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&compact, "compact", false,
		"print the narrow rendering the documentation site uses, which has to fit a phone-width reading column")
	cmd.Flags().BoolVar(&presets, "presets", false,
		"print the capability-by-preset table instead of the release-line matrix")
	cmd.Flags().BoolVar(&keys, "keys", false,
		"print the capability-key registry and its documented meanings")
	return cmd
}

func newProbeCommand() *cobra.Command {
	var (
		cellID string
		result string
		tier   int
		wait   time.Duration
	)
	cmd := &cobra.Command{
		Use:   "probe",
		Short: "Probe one matrix cell against the server started for it",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cell, err := runnableCell(cellID)
			if err != nil {
				return err
			}
			outcome := capmatrix.RunProbe(cmd.Context(), cmd.OutOrStdout(), cell, tier, wait)
			return finish(cmd, outcome, result)
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id, as printed by `capmatrix matrix`")
	cmd.Flags().StringVar(&result, "result", "", "path to write the cell result JSON to")
	cmd.Flags().IntVar(&tier, "tier", 2, "which tier is running this cell")
	cmd.Flags().DurationVar(&wait, "wait", 5*time.Minute, "how long to wait for the server to answer")
	return cmd
}

func newRecordCommand() *cobra.Command {
	var (
		cellID       string
		probeResult  string
		result       string
		suiteExit    int
		suiteReports string
	)
	cmd := &cobra.Command{
		Use:   "record",
		Short: "Fold a tier 3 integration-suite result into a probed cell",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			probed, err := capmatrix.ReadResult(probeResult)
			if err != nil {
				return err
			}
			if probed.Cell != cellID {
				return fmt.Errorf("%s holds the result for cell %q, not %q", probeResult, probed.Cell, cellID)
			}
			probed.Tier = 3
			// A cell whose declaration says the runner has no target for it
			// produced no suite to fold. Folding one anyway would invent an
			// outcome; refusing would fail the night for a dialect doing what
			// it said it would do.
			if probed.SuiteSkip != "" {
				return finish(cmd, probed, result)
			}
			recorded, err := capmatrix.RecordSuite(probed, suiteExit, suiteReports)
			if err != nil {
				return err
			}
			return finish(cmd, recorded, result)
		},
	}
	cmd.Flags().StringVar(&cellID, "cell", "", "matrix cell id the result belongs to")
	cmd.Flags().StringVar(&probeResult, "probe-result", "", "path of the result JSON `capmatrix probe` wrote")
	cmd.Flags().StringVar(&result, "result", "", "path to write the merged cell result JSON to")
	cmd.Flags().IntVar(&suiteExit, "suite-exit", 0, "exit code the integration runner returned")
	cmd.Flags().StringVar(&suiteReports, "suite-report-dir", "", "directory the integration runner wrote its JSON report to")
	return cmd
}

// newStatusCommand writes the tracked status file and the per-engine badge
// documents from one tier's results.
//
// It is a sibling of `report` rather than a flag on it because the two have
// different jobs. `report` decides the run's exit code, so it must run whatever
// the results look like; `status` publishes what was measured, and a run that
// measured nothing must not overwrite last night's answer with an empty table.
func newStatusCommand() *cobra.Command {
	var (
		tier     int
		results  string
		expected string
		out      string
		measured string
		commit   string
		runID    string
		runURL   string
	)
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Write the tracked capability status file and its badge documents",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			cells, err := capmatrix.ReadResults(results)
			if err != nil {
				return err
			}
			matrix, err := expectedMatrix(expected)
			if err != nil {
				return err
			}
			aggregate := capmatrix.Aggregate{Tier: tier, Matrix: matrix, Results: cells}
			provenance := capmatrix.Provenance{
				Measured: measured, Commit: commit, RunID: runID, RunURL: runURL,
			}
			return writeStatus(aggregate, provenance, out)
		},
	}
	cmd.Flags().IntVar(&tier, "tier", 0, "which tier is being reported")
	cmd.Flags().StringVar(&results, "results", "", "directory holding the per-cell result JSON files")
	cmd.Flags().StringVar(&expected, "expected", "",
		"comma-separated cell ids this run asked for; empty means every runnable cell")
	cmd.Flags().StringVar(&out, "out", "", "path to write the status page to")
	cmd.Flags().StringVar(&measured, "measured", "", "RFC 3339 time the run started")
	cmd.Flags().StringVar(&commit, "commit", "", "commit the matrix probed")
	cmd.Flags().StringVar(&runID, "run-id", "", "Actions run id that produced the results")
	cmd.Flags().StringVar(&runURL, "run-url", "", "address of that run")
	return cmd
}

// writeStatus renders the status page, leaving the tracked file alone when the
// verdict is what it already records.
func writeStatus(a capmatrix.Aggregate, p capmatrix.Provenance, out string) error {
	var rendered bytes.Buffer
	capmatrix.WriteStatus(&rendered, a, p)

	// An unchanged verdict leaves the tracked file alone, stamp and all. The
	// provenance moves every run, so writing it back would restamp a verdict
	// nobody disagreed with and lose the answer to "when did this last change".
	if existing, err := os.ReadFile(out); err == nil {
		if capmatrix.VerdictOf(string(existing)) == capmatrix.VerdictOf(rendered.String()) {
			fmt.Fprintf(os.Stderr, "capmatrix status: the verdict is unchanged; %s is left as it is\n", out)
			return nil
		}
	}

	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return fmt.Errorf("create the status directory: %w", err)
	}
	// #nosec G306 -- the status page is a published document a reader opens in
	// the repository and the site renders; 0600 would make it unreadable to
	// everything but the process that wrote it.
	if err := os.WriteFile(out, rendered.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", out, err)
	}
	return nil
}

func newReportCommand() *cobra.Command {
	var (
		tier     int
		results  string
		expected string
	)
	cmd := &cobra.Command{
		Use:   "report",
		Short: "Aggregate one tier's cell results into a verdict",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cells, err := capmatrix.ReadResults(results)
			if err != nil {
				return err
			}
			matrix, err := expectedMatrix(expected)
			if err != nil {
				return err
			}
			aggregate := capmatrix.Aggregate{Tier: tier, Matrix: matrix, Results: cells}
			capmatrix.WriteAggregate(cmd.OutOrStdout(), aggregate)
			return aggregate.Err()
		},
	}
	cmd.Flags().IntVar(&tier, "tier", 0, "which tier is being reported")
	cmd.Flags().StringVar(&results, "results", "", "directory holding the per-cell result JSON files")
	cmd.Flags().StringVar(&expected, "expected", "",
		"comma-separated cell ids this run asked for; empty means every runnable cell")
	return cmd
}

// expectedMatrix narrows the declared matrix to the cells a run asked for.
//
// [capmatrix.Aggregate.Verdicts] iterates the EXPECTED cells rather than the
// received ones on purpose -- a report built from whatever arrived counts the
// cells that ran and calls the rest nothing at all. That is right, and it is why
// a PARTIAL run needs this: probing one dialect on request would otherwise leave
// every other declared cell without a result, and the report would call each of
// them MISSING and fail a run that did exactly what it was asked to do
// (stokaro/ptah#2185).
//
// So the guarantee is unchanged and only its subject narrows. MISSING still
// means "this run asked for the cell and it did not report".
//
// The census narrows with it, and must: `declared == runnable + skipped` is an
// identity about the cells this report is ABOUT, and leaving Declared at the
// full inventory while the other two halves narrow makes it unsatisfiable for
// every partial request.
//
// An empty selection means the whole matrix, which is what every caller before
// the fan-out became opt-in was doing implicitly.
func expectedMatrix(expected string) (capabilityprobe.Matrix, error) {
	return narrowMatrix(capabilityprobe.CIMatrix(), expected)
}

// narrowMatrix is expectedMatrix over a matrix the caller supplies.
//
// The declaration is the input rather than a package-level read so the
// narrowing can be driven against shapes the repository does not declare
// today. A line the tier cannot execute is one of them: every declared line is
// runnable now, and a test that read the live matrix for an unrunnable cell
// would measure nothing rather than fail.
func narrowMatrix(matrix capabilityprobe.Matrix, expected string) (capabilityprobe.Matrix, error) {
	wanted := make(map[string]bool)
	for id := range strings.SplitSeq(expected, ",") {
		if id = strings.TrimSpace(id); id != "" {
			wanted[id] = true
		}
	}
	if len(wanted) == 0 {
		return matrix, nil
	}

	kept := make([]capabilityprobe.CICell, 0, len(wanted))
	for _, cell := range matrix.Cells {
		if wanted[cell.ID] {
			kept = append(kept, cell)
			delete(wanted, cell.ID)
		}
	}
	// A declared line the tier cannot execute is still DECLARED, so naming one
	// is not a caller error. It carries its own reason and belongs in the
	// narrowed census beside the cells that ran.
	keptSkipped := make([]capabilityprobe.CICell, 0, len(wanted))
	for _, cell := range matrix.Skipped {
		if wanted[cell.ID] {
			keptSkipped = append(keptSkipped, cell)
			delete(wanted, cell.ID)
		}
	}
	// A name the matrix does not declare is a caller error, not an empty
	// report. Silently narrowing to nothing is the failure this whole tier is
	// written against.
	if len(wanted) > 0 {
		unknown := slices.Sorted(maps.Keys(wanted))
		return capabilityprobe.Matrix{}, fmt.Errorf(
			"--expected names %d cell(s) the matrix does not declare: %s",
			len(unknown), strings.Join(unknown, ", "))
	}
	matrix.Cells = kept
	matrix.Skipped = keptSkipped
	// Declared narrows with its subject. The census identity is
	// declared == runnable + skipped, and it is what stops a line leaving the
	// pipeline by being forgotten -- but it is an identity about the cells this
	// report is ABOUT. Leaving Declared at the full inventory while the other
	// two halves narrow makes the identity unsatisfiable for every partial
	// request, so `/capability-matrix postgres` reported
	// `the census does not add up: 30 declared, 6 runnable, 4 skipped`
	// and failed a run that did exactly what it was asked to do -- the same
	// failure stokaro/ptah#2185 removed from MISSING, one assertion further in.
	matrix.Declared = len(kept) + len(keptSkipped)
	return matrix, nil
}

// runnableCell resolves a cell id against the matrix and refuses anything the
// matrix does not declare runnable, naming why when the line exists but cannot
// be executed.
func runnableCell(id string) (capabilityprobe.CICell, error) {
	matrix := capabilityprobe.CIMatrix()
	if err := matrix.Validate(); err != nil {
		return capabilityprobe.CICell{}, err
	}
	if cell, found := matrix.Find(id); found {
		return cell, nil
	}
	for _, skipped := range matrix.Skipped {
		if skipped.ID == id {
			return capabilityprobe.CICell{}, fmt.Errorf("matrix cell %q is declared but cannot be run: %s", id, skipped.Skip)
		}
	}
	return capabilityprobe.CICell{}, fmt.Errorf("no matrix cell is named %q; `capmatrix matrix` lists the ids", id)
}

// finish writes the result file, if one was asked for, and turns the cell's
// verdict into this process's exit status.
func finish(cmd *cobra.Command, result capmatrix.CellResult, path string) error {
	if path != "" {
		if err := capmatrix.WriteResult(path, result); err != nil {
			return err
		}
	}
	fmt.Fprintf(cmd.OutOrStdout(), "\ncell %s: %s\n", result.Cell, result.Verdict())
	if result.Verdict() == capmatrix.Passed {
		return nil
	}
	for _, reason := range result.Reasons() {
		fmt.Fprintf(cmd.OutOrStdout(), "  %s\n", reason)
	}
	return fmt.Errorf("cell %s: %s", result.Cell, result.Verdict())
}
