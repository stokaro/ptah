package historyflag_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/historyflag"
)

// TestFrom reads the spelling a context carries, and the native one from a
// context that carries none or carries an empty one.
func TestFrom(t *testing.T) {
	tests := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{name: "no spelling", ctx: context.Background(), want: "--migrations-schema"},
		{name: "the compat spelling", ctx: historyflag.With(context.Background(), historyflag.Compat), want: "--revisions-schema"},
		{name: "an empty spelling", ctx: historyflag.With(context.Background(), ""), want: "--migrations-schema"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(historyflag.From(test.ctx), qt.Equals, test.want)
		})
	}
}
