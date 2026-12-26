package envbinding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/pflag"

	"ptah.run/internal/envbinding"
)

func TestSplitList_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  []string
	}{
		{name: "one value", value: "prod", want: []string{"prod"}},
		{name: "two values", value: "prod,staging", want: []string{"prod", "staging"}},
		{name: "spaces around values", value: " prod , staging ", want: []string{"prod", "staging"}},
		{name: "a trailing line break", value: "prod,staging\n", want: []string{"prod", "staging"}},
		{name: "blank values", value: ",prod,, ,", want: []string{"prod"}},
		{name: "no value", value: " , "},
		{name: "a quoted comma", value: `"a,b",c`, want: []string{"a,b", "c"}},
		{name: "a quoted value keeps its space", value: `" a",b`, want: []string{" a", "b"}},
		{name: "a doubled quote", value: `"a""b"`, want: []string{`a"b`}},
		{name: "a quoted part of a table", value: `public."a,b",users`, want: []string{`public."a,b"`, "users"}},
		{name: "a quoted schema", value: `"tenant.one".extra,x`, want: []string{`"tenant.one".extra`, "x"}},
		{name: "two quoted parts", value: `"public"."a,b"`, want: []string{`"public"."a,b"`}},
		{name: "backticks", value: "app.`a,b`,c", want: []string{"app.`a,b`", "c"}},
		{name: "brackets", value: "[dbo].[a,b]]c],d", want: []string{"[dbo].[a,b]]c]", "d"}},
		{name: "a type selector", value: "*[type=view|table],t", want: []string{"*[type=view|table]", "t"}},
		{name: "a quote inside a name", value: `6" ruler,x`, want: []string{`6" ruler`, "x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := envbinding.SplitList("PTAH_PROTECTED_TABLE", tt.value)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}

func TestSplitList_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr string
	}{
		{name: "a line break between values", value: "prod\nstaging", wantErr: `.*it holds a line break.*`},
		{name: "a quote that does not close", value: `public."a,b`, wantErr: `.*a quoted part does not close.*`},
		{name: "a bracket that does not close", value: "[a,b", wantErr: `.*a quoted part does not close.*`},
		{name: "a blank quoted value", value: `prod,""`, wantErr: `.*a quoted value is blank.*`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := envbinding.SplitList("PTAH_PROTECTED_ENV", tt.value)

			c.Assert(err, qt.ErrorMatches, `invalid list .* in PTAH_PROTECTED_ENV: `+tt.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

func TestList(t *testing.T) {
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.StringArray("protected-env", nil, "")
	flags.StringArray("root-dir", nil, "")
	flags.StringSlice("include-tables", nil, "")
	flags.String("env", "", "")
	flags.StringArray("ignore", nil, "")
	envbinding.ReadWhole(flags.Lookup("ignore"))
	tests := []struct {
		flag string
		want bool
	}{
		{flag: "protected-env", want: true},
		{flag: "root-dir"},
		{flag: "include-tables"},
		{flag: "env"},
		{flag: "ignore"},
	}
	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(envbinding.List(flags.Lookup(tt.flag)), qt.Equals, tt.want)
		})
	}
}
