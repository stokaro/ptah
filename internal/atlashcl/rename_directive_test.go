package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
)

func TestCompatibilityReadRefusesRenameAttribute(t *testing.T) {
	tests := []struct{ name, source string }{
		{"table", "table \"people\" {\n  renamed_from = \"users\"\n  column \"id\" { type = int }\n}"},
		{"column", "table \"people\" {\n  column \"email\" {\n    type = text\n    renamed_from = \"legacy_email\"\n  }\n}"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.ParseWithOptions(c.Context(), []byte(tt.source), "schema.hcl",
				atlashcl.Options{HCL: hclext.None(), IgnoreUnknownNames: true})
			c.Assert(err, qt.ErrorMatches, "(?s).*"+tt.name+" renamed_from requires an explicit rename migration.*")
		})
	}
}
