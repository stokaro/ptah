// Package outputformat declares --format, the one flag that chooses the form of
// a native command's output. Every command that prints a JSON document prints it
// for --format json.
//
// The flag reads no environment variable. An exported one reaches every command
// of a job, so a value meant for a linter would change what an inspect prints
// and fail a command whose formats are other words. [ReportIgnoredVariables]
// says so to a run that finds such a variable.
package outputformat

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/pflag"

	"ptah.run/internal/envbinding"
	"ptah.run/internal/flagvalue"
)

// FlagName is the name of the flag.
const FlagName = "format"

// The formats of a command that prints for a person or for a program.
const (
	Text = "text"
	JSON = "json"
)

// Variables are the variables whose names promise an output format. Nothing but
// the notice of [ReportIgnoredVariables] reads them on the native command line.
var Variables = []string{
	"PTAH_FORMAT", "PTAH_JSON", "PTAH_REPORT", "PTAH_VISUALIZATION_FORMAT", "PTAH_ANNOTATION_FORMAT",
}

// JSONSpelling is how a message names the request for a JSON document.
const JSONSpelling = "--" + FlagName + " " + JSON

// Register registers --format with value as its default. The command checks the
// value it gets.
func Register(flags *pflag.FlagSet, target *string, value, usage string) {
	flags.StringVar(target, FlagName, value, usage)
	envbinding.Disable(flags.Lookup(FlagName))
}

// RegisterDocument registers --format for a command that prints text, or one
// JSON document where document is set. holds says what the document holds. Any
// other value is refused as the command line is read.
func RegisterDocument(flags *pflag.FlagSet, document *bool, holds string) {
	flags.Var((*documentFormat)(document), FlagName, "Output format: text, or json for one document that holds "+holds)
	envbinding.Disable(flags.Lookup(FlagName))
}

// TestReport returns the format of a test report that value names. An empty
// value selects text. flag is the name the surface gives the flag, which a
// refusal repeats: the test commands of ptah-compat call it --report.
func TestReport(flag, value string) (string, error) {
	return flagvalue.Optional(flag, value, Text, Text, JSON, "html")
}

// Requested reports whether flags ask for a JSON document. It is for code that
// runs before the command reads its flags, or after the command refused them.
func Requested(flags *pflag.FlagSet) bool {
	flag := flags.Lookup(FlagName)
	return flag != nil && flagvalue.Is(flag.Value.String(), JSON)
}

// ReportIgnoredVariables writes one line to out when the environment sets a
// variable that looks as if it chose the output format.
func ReportIgnoredVariables(out io.Writer) {
	var set []string
	for _, name := range Variables {
		if _, found := os.LookupEnv(name); found {
			set = append(set, name)
		}
	}
	if len(set) > 0 {
		_, _ = fmt.Fprintf(out, "note: ignored %s: no environment variable chooses an output format; use --%s.\n",
			strings.Join(set, ", "), FlagName)
	}
}

// documentFormat is the value of --format where it has two words. It is true
// for the JSON document.
type documentFormat bool

func (f *documentFormat) String() string {
	if f != nil && bool(*f) {
		return JSON
	}
	return Text
}

func (f *documentFormat) Set(value string) error {
	format, err := flagvalue.OneOf(FlagName, value, Text, JSON)
	*f = format == JSON
	return err
}

// Type is the type of a string flag, so a reader of the command line gets the
// word as it gets the word of every other format flag.
func (f *documentFormat) Type() string { return "string" }
