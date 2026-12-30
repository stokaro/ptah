package atlashcl_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlashcl"
)

func TestDocumentLimits(t *testing.T) {
	for _, tc := range []struct{ name, value, reason string }{
		{"brackets", strings.Repeat("(", 301) + "0" + strings.Repeat(")", 301), "nesting"},
		{"locals", `"` + strings.Repeat("a", 8192) + `"` + repeatedLocalValues(), "locals"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			local := "locals {\n v0 = " + tc.value + "\n}\n"
			_, err := atlashcl.Parse(t.Context(), []byte(local+`schema "x" {}`), "source.hcl")
			c.Assert(err, qt.ErrorMatches, `.*source.hcl:[0-9]+,[0-9]+.*`+tc.reason+`.*limit.*`)
			_, err = projectconfig.ParseAtlas([]byte(local+`env "dev" { url = local.v9 }`), "project.hcl", "dev")
			c.Assert(err, qt.ErrorMatches, `.*project.hcl:[0-9]+,[0-9]+.*`+tc.reason+`.*limit.*`)
		})
	}
}

func repeatedLocalValues() string {
	var b strings.Builder
	for i := 1; i <= 9; i++ {
		fmt.Fprintf(&b, "\n v%d = \"$%s$%s\"", i, fmt.Sprintf("{local.v%d}", i-1), fmt.Sprintf("{local.v%d}", i-1))
	}
	return b.String()
}
