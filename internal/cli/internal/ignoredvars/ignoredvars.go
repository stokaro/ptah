// Package ignoredvars reports the PTAH_* variables that look as if they set a
// flag and set none: those that promise an output format, which no variable
// chooses, and those named after another spelling of a flag. A job that exports
// one would otherwise run with the default and say nothing.
//
// Nothing reads the value of such a variable. Install puts the report on every
// command that has the flag in question, and a run names its variables once.
package ignoredvars

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Rule is one flag, the variables that do not set it, and what does.
type Rule struct {
	flag      string
	variables []string
	instead   string
}

var (
	// Format is the rule of --format on a native command.
	Format = Rule{
		flag: "format",
		variables: []string{
			"PTAH_FORMAT", "PTAH_JSON", "PTAH_REPORT", "PTAH_VISUALIZATION_FORMAT", "PTAH_ANNOTATION_FORMAT",
		},
		instead: "no environment variable chooses an output format; use --format",
	}
	// Output is the rule of --output.
	Output = Rule{
		flag: "output", variables: []string{"PTAH_OUT", "PTAH_OUT_DIR"},
		instead: "the variable of --output is PTAH_OUTPUT",
	}
	// SeedsDir is the rule of --seeds-dir.
	SeedsDir = Rule{
		flag: "seeds-dir", variables: []string{"PTAH_SEED_DIR"},
		instead: "the variable of --seeds-dir is PTAH_SEEDS_DIR",
	}
)

// Names returns the variables of rules, for a caller that starts a Ptah of its
// own after the report.
func Names(rules ...Rule) []string {
	var names []string
	for _, rule := range rules {
		names = append(names, rule.variables...)
	}
	return names
}

// Install makes cmd and each command below it report the variables of the rules
// whose flag it has. Call it when the tree is complete.
func Install(cmd *cobra.Command, rules ...Rule) {
	for _, child := range cmd.Commands() {
		Install(child, rules...)
	}
	run := cmd.RunE
	applies := slices.DeleteFunc(slices.Clone(rules), func(rule Rule) bool { return !rule.appliesTo(cmd.Flags()) })
	if run == nil || len(applies) == 0 {
		return
	}
	cmd.RunE = func(verb *cobra.Command, args []string) error {
		for _, rule := range applies {
			rule.report(verb.ErrOrStderr())
		}
		return run(verb, args)
	}
}

func (r Rule) appliesTo(flags *pflag.FlagSet) bool { return flags.Lookup(r.flag) != nil }

// report writes one line that names the variables the environment sets, a blank
// one included: an empty value is a setting of whoever exported it.
func (r Rule) report(out io.Writer) {
	set := slices.DeleteFunc(slices.Clone(r.variables), func(name string) bool {
		_, found := os.LookupEnv(name)
		return !found
	})
	if len(set) > 0 {
		_, _ = fmt.Fprintf(out, "note: ignored %s: %s.\n", strings.Join(set, ", "), r.instead)
	}
}
