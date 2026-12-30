//go:build integration

package render_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/atlasreference"
	"ptah.run/internal/builtintest"
)

// TestReferenceReadsTheIdentityPtahRenders puts the identity block
// `ptah-compat schema inspect` writes for a PostgreSQL identity column that
// starts at 100 and steps by 5 to the pinned community binary. The reader
// reports the start and the increment, so the block carries both, and the
// binary reads them as numbers only. The unreadable row quotes the start, the
// one change from the rendered document, and asserts the binary's message, so
// a refusal for another reason does not pass for this one.
func TestReferenceReadsTheIdentityPtahRenders(t *testing.T) {
	reference := atlasreference.Require(t)
	c := qt.New(t)
	devURL := requireDevURL(t, platform.Postgres)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{{
			StructName: "T", Name: "id", Type: "bigint", Primary: true,
			IdentityGeneration: "BY DEFAULT", IdentityStart: "100", IdentityIncrement: "5",
		}},
	}

	result, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{
		HCL: builtintest.Runtime().HCL(), Dialect: platform.Postgres,
	})

	c.Assert(err, qt.IsNil)
	rendered := string(result.Data)
	c.Assert(rendered, qt.Contains, "      start = 100\n")
	c.Assert(rendered, qt.Contains, "      increment = 5\n")
	out, code := runReference(c, reference, devURL, rendered)
	c.Assert(code, qt.Equals, 0, qt.Commentf("the binary refuses the document ptah-compat renders: %s\n%s", out, rendered))
	quoted := strings.Replace(rendered, "start = 100", `start = "100"`, 1)
	out, code = runReference(c, reference, devURL, quoted)
	c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("the binary now reads a quoted start: %s", out))
	c.Assert(out, qt.Contains, `value of attr "start" cannot be read as integer`)
}
