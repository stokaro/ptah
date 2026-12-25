package atlasargs_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasargs"
)

// forwardEach is a repeatable flag forwarded one occurrence per value, as one
// whose native flag is a stringArray is.
func forwardEach(name string) atlasargs.Flag {
	flag := atlasargs.NativeStringArray(name, "", "", name)
	flag.ForwardEach = true
	return flag
}

// The variable of a flag forwarded one value at a time is a list, unless a value
// of the flag can hold a comma (stokaro/ptah#8405).
func TestMap_ForwardEachReadsAListVariable_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		flag     string
		variable string
		value    string
		want     []string
	}{
		{
			name:     "a list flag",
			flag:     "dialect",
			variable: "PTAH_DIALECT",
			value:    "postgres, mysql",
			want:     []string{"--dialect=postgres", "--dialect=mysql"},
		},
		{
			name:     "a URL",
			flag:     "url",
			variable: "PTAH_URL",
			value:    "postgres://h/db?options=a,b",
			want:     []string{"--url=postgres://h/db?options=a,b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(tt.variable, tt.value)

			got, err := atlasargs.Map("schema", "validate", []atlasargs.Flag{forwardEach(tt.flag)}, nil)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}

func TestMap_ForwardEachRefusesAMalformedList_FailurePath(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_DIALECT", `postgres,"mysql`)

	got, err := atlasargs.Map("schema", "validate", []atlasargs.Flag{forwardEach("dialect")}, nil)

	c.Assert(err, qt.ErrorMatches, `invalid list .* in PTAH_DIALECT: a quoted part does not close.*`)
	c.Assert(got, qt.IsNil)
}
