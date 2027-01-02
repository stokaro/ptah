package outputformat_test

import (
	"io"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/pflag"

	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/flagvalue"
)

func documentFlags() (flags *pflag.FlagSet, document *bool) {
	flags = pflag.NewFlagSet("run", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	document = new(bool)
	outputformat.RegisterDocument(flags, document, "the result")
	return flags, document
}

func TestRegisterDocument_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want bool
	}{
		{"no flag", nil, false},
		{"text", []string{"--format", "text"}, false},
		{"json", []string{"--format", "json"}, true},
		{"another letter case", []string{"--format= JSON "}, true},
		{"the last one counts", []string{"--format=json", "--format=text"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			flags, document := documentFlags()

			c.Assert(flags.Parse(test.args), qt.IsNil)

			c.Assert(*document, qt.Equals, test.want)
			c.Assert(outputformat.Requested(flags), qt.Equals, test.want)
		})
	}
}

func TestRegisterDocument_FailurePath(t *testing.T) {
	c := qt.New(t)
	flags, document := documentFlags()

	err := flags.Parse([]string{"--format=yaml"})

	var refusal *flagvalue.Refusal
	c.Assert(err, qt.ErrorAs, &refusal)
	c.Assert(refusal, qt.ErrorMatches, `invalid --format value "yaml": expected text or json`)
	c.Assert(*document, qt.IsFalse)
}

func TestRegisterReadsNoVariable(t *testing.T) {
	c := qt.New(t)
	flags := pflag.NewFlagSet("run", pflag.ContinueOnError)
	var format string

	outputformat.Register(flags, &format, "table", "Output format: table or json")

	c.Assert(format, qt.Equals, "table")
	c.Assert(envbinding.Disabled(flags.Lookup("format")), qt.IsTrue)
	document, _ := documentFlags()
	c.Assert(envbinding.Disabled(document.Lookup("format")), qt.IsTrue)
}

func TestRequestedWithoutTheFlag(t *testing.T) {
	c := qt.New(t)
	c.Assert(outputformat.Requested(pflag.NewFlagSet("run", pflag.ContinueOnError)), qt.IsFalse)
}
