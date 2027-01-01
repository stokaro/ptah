package catalog_test

import (
	"encoding/json"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
)

// The type's comment says that it is not a storage format. A JSON copy of a
// read would lose the concrete types of its feature data and the limits of the
// read without a sign, so both directions refuse.
func TestDatabaseIsNotAStorageFormat(t *testing.T) {
	t.Run("encode", func(t *testing.T) {
		c := qt.New(t)
		model := schemaext.CodecIdentity{
			Owner: "example.org/widget", Kind: "example.org/widget/part", Representation: schemaext.Observed,
			Version: 1, Definition: "sha256:" + strings.Repeat("0", 64),
		}
		coverage, err := schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{
			Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete}),
		}}, nil)
		c.Assert(err, qt.IsNil)

		_, err = json.Marshal(&catalog.Database{FeatureCoverage: coverage})

		c.Assert(err, qt.ErrorIs, schemaext.ErrExplicitCodec)
	})

	t.Run("decode", func(t *testing.T) {
		c := qt.New(t)
		var database catalog.Database

		err := json.Unmarshal([]byte(`{"feature_objects": {}}`), &database)

		c.Assert(err, qt.ErrorIs, schemaext.ErrExplicitCodec)
	})
}
