package annotationmeta_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/pgobjects"
)

func TestPostgresCollationMetadataBelongsToTheSelectedOwner(t *testing.T) {
	c := qt.New(t)
	const name = "ptah:schema:collation"
	_, common := annotationmeta.Common().Lookup(name)
	c.Assert(common, qt.IsFalse)
	set, err := annotation.NewSet(pgobjects.Annotations())
	c.Assert(err, qt.IsNil)
	metadata, err := annotationmeta.NewCatalog(set)
	c.Assert(err, qt.IsNil)
	directive, found := metadata.Lookup(name)
	c.Assert(found, qt.IsTrue)
	c.Assert(directive.Scopes, qt.DeepEquals, []annotation.Scope{annotation.ScopeStruct})
	expected := []string{"name", "schema", "locale", "lc_collate", "lc_ctype", "provider", "rules", "deterministic", "dialects"}
	c.Assert(directive.Attributes, qt.HasLen, len(expected))
	for _, key := range expected {
		attr, ok := metadata.Attribute(name, key)
		c.Assert(ok, qt.IsTrue, qt.Commentf("attribute %s", key))
		c.Assert(attr.Required, qt.Equals, key == "name")
		c.Assert(attr.Boolean, qt.Equals, key == "deterministic")
	}
}
