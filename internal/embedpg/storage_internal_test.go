package embedpg

// White-box testing required: a statement timeout can be provoked through the
// retirement, but a table that is renamed between the listing and its read
// cannot be timed from outside.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestReadableLater(t *testing.T) {
	for _, test := range []struct {
		name  string
		state string
		want  bool
	}{
		{name: "deadlock", state: "40P01", want: true},
		{name: "statement timeout or canceled query", state: "57014", want: true},
		{name: "lock timeout", state: "55P03", want: true},
		{name: "table renamed since it was listed", state: "42P01", want: true},
		{name: "column renamed since it was listed", state: "42703", want: true},
		{name: "no right to read", state: "42501", want: false},
		{name: "foreign server does not answer", state: "08001", want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readableLater(test.state), qt.Equals, test.want)
		})
	}
}
