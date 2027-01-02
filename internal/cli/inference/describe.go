package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/embedreport"
	"ptah.run/internal/flagvalue"
)

// newDescribeCommand returns "ptah inference describe".
func newDescribeCommand() *cobra.Command {
	var options commonOptions
	var format string

	cmd := &cobra.Command{
		Use:   "describe",
		Short: "Show what a specification says, without a database",
		Long: `Read a specification and report what it says on its own.

Use this command without a database to check a specification or compare
generation identities. Use probe to check the embedding endpoint.

Without --provider-engine, the built-in PostgreSQL engine describes vector,
halfvec and sparsevec. For a YDB float target, select --provider-engine ydb.

What it reports is the generation identity, whether that generation can be
rebuilt and why not, what running it would send out of the database, what the
consistency mode can establish, and the objects a generation would write.

Nothing here is measured. The row count is absent rather than zero, because
counting needs the database and an uncounted source rendered as zero says the
disclosure is empty.

--release reads a published release instead of a file, which is how a promotion
is checked by the environment receiving it before anything there is touched.`,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDescribe(cmd.Context(), cmd.OutOrStdout(), options, format)
		},
	}
	addSpecFlags(cmd, &options)
	outputformat.Register(cmd.Flags(), &format, "text",
		"Output format: text or json")
	return cmd
}

// readFormat reads the --format value of the verbs that print a report.
func readFormat(value string) (string, error) {
	return flagvalue.OneOf("format", value, "text", "json")
}

// runDescribe prints what the specification says.
func runDescribe(
	ctx context.Context, out io.Writer, options commonOptions, format string,
) error {
	// Before the resolution, which for a --release is a registry round trip:
	// the [specSource] contract asks argument checks to come first, and a run
	// refused for a value the operator typed should not first fetch a mutable
	// reference and print its resolution notice (stokaro/ptah#2648 finding 12).
	format, err := readFormat(format)
	if err != nil {
		return err
	}
	loaded, err := options.spec.resolve(ctx)
	if err != nil {
		return err
	}
	described, err := embedreport.DescribeSpecification(ctx, loaded)
	if err != nil {
		return err
	}
	if format == "json" {
		return writeDescribedJSON(out, described)
	}
	return writeDescribedText(out, described)
}

// writeDescribedJSON is the form a CI job diffs.
//
// Indented, because a diff of one line says a specification changed and not
// what changed in it.
func writeDescribedJSON(out io.Writer, described embedreport.Specification) error {
	body, err := json.MarshalIndent(described, "", "  ")
	if err != nil {
		return fmt.Errorf("render the specification: %w", err)
	}
	_, err = fmt.Fprintf(out, "%s\n", body)
	return err
}

// writeDescribedText is the form a person reads.
func writeDescribedText(out io.Writer, described embedreport.Specification) error {
	lines := []string{
		fmt.Sprintf("%s: generation %s", described.Name, described.Generation),
		bullet("reproducibility: " + reproducibilityText(described)),
		bullet(fmt.Sprintf("target: %s.%s %s",
			described.TargetTable, described.TargetColumn, described.TargetType)),
	}
	if described.IndexName != "" {
		lines = append(lines, bullet(fmt.Sprintf("index: %s using %s",
			described.IndexName, described.IndexMethod)))
	}
	lines = append(lines,
		section("What would leave the database:"),
		bullet(fmt.Sprintf("%s at %s, declared %s",
			described.Disclosure.Model, described.Disclosure.Endpoint,
			described.Disclosure.EndpointClass)),
		bullet("the text of "+strings.Join(described.Disclosure.Fields, ", ")),
		bullet("for a number of rows nobody counted, because this reads no database"),
		section("Consistency mode: "+described.ConsistencyMode),
		bullet(described.Consistency))
	return writeLines(out, lines...)
}

// reproducibilityText renders the answer with its reason.
//
// A reproducibility with no reason beside it reads as "yes" whatever word it
// carries, which is the one reading it must not produce.
func reproducibilityText(described embedreport.Specification) string {
	if described.Reason == "" {
		return described.Reproducibility
	}
	return described.Reproducibility + " (" + described.Reason + ")"
}
