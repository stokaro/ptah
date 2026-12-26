package providerhost

// White-box testing required: the projection of an index onto the provider
// protocol is an internal step of planning. Through the exported planner its
// refusal is the refusal of a whole plan, which needs a running provider.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

// TestDeclaredPlanningIndex_FromEverySource projects an index as each source
// declares one. Go, YAML, HCL and DBML mark what they have no place for, which
// is the comparison's to read: a provider is sent the index without it.
func TestDeclaredPlanningIndex_FromEverySource(t *testing.T) {
	for _, test := range []struct {
		name     string
		unstated schemamodel.IndexUnstated
	}{
		{name: "a SQL file"},
		{name: "Go, YAML, HCL and DBML", unstated: schemamodel.UnstatedIndexClauses()},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			index, err := declaredPlanningIndex(schemamodel.Index{
				Name: "docs_body", TableName: "docs", Fields: []string{"body"}, Unstated: test.unstated,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(index.GetName(), qt.Equals, "docs_body")
			c.Assert(index.GetFields(), qt.DeepEquals, []string{"body"})
		})
	}
}

// TestPlanningIndexParts_FailurePath refuses a key whose clause the protocol
// has no field for, in place of sending the key without it.
func TestPlanningIndexParts_FailurePath(t *testing.T) {
	t.Run("a declared collation", func(t *testing.T) {
		c := qt.New(t)
		_, err := declaredPlanningIndex(schemamodel.Index{Name: "i", Parts: []schemamodel.IndexPart{{Name: "a", Collation: "C"}}})
		c.Assert(err, qt.ErrorMatches, `.*does not support IndexPart\.Collation.*`)
	})
	t.Run("a declared sharding", func(t *testing.T) {
		c := qt.New(t)
		_, err := declaredPlanningIndex(schemamodel.Index{Name: "i", Parts: []schemamodel.IndexPart{{Name: "a", Sharding: "HASH"}}})
		c.Assert(err, qt.ErrorMatches, `.*does not support IndexPart\.Sharding.*`)
	})
	t.Run("an observed collation", func(t *testing.T) {
		c := qt.New(t)
		_, err := observedPlanningIndex(catalog.Index{Name: "i", Parts: []catalog.IndexPart{{Name: "a", Collation: "C"}}})
		c.Assert(err, qt.ErrorMatches, `.*does not support IndexPart\.Collation.*`)
	})
}
