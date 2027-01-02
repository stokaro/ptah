//go:build integration

package providercli_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/yamlschema"
)

func TestProviderYAMLNativeObjectNamespaces(t *testing.T) {
	c := qt.New(t)
	host, runtime := yamlProviderCommand(c, "namespaced-yaml")
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), []byte("tables:\n  records:\n    columns:\n      id: {type: INTEGER}\n    retention: {seconds: 60}\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureObjects.Len(), qt.Equals, 3)
	refs := db.FeatureObjects.Refs()
	c.Assert(refs[0].Database.Source, qt.Equals, "other")
	c.Assert(refs[1].Namespace.Values()[0].Source, qt.Equals, "a")
	c.Assert(refs[2].Namespace.Values()[0].Source, qt.Equals, "a/b")
	for _, ref := range refs {
		c.Assert(db.FeatureCoverage.Lookup(schemaext.Kind(ref.Kind), ref).State, qt.Equals, schemaext.Complete)
	}
	envelopes, err := runtime.Codecs().EncodeObjects(c.Context(), schemaext.Desired, db.FeatureObjects)
	c.Assert(err, qt.IsNil)
	encoded, err := json.Marshal(envelopes)
	c.Assert(err, qt.IsNil)
	c.Assert(json.Unmarshal(encoded, &envelopes), qt.IsNil)
	restored, err := runtime.Codecs().DecodeObjects(c.Context(), schemaext.Desired, envelopes)
	c.Assert(err, qt.IsNil)
	c.Assert(restored.Refs(), qt.DeepEquals, refs)
	host.Close()
	offline, err := runtime.Codecs().EncodeObjects(c.Context(), schemaext.Desired, restored)
	c.Assert(err, qt.IsNil)
	c.Assert(offline, qt.DeepEquals, envelopes)
}

func TestProviderYAMLRefusesUnrepresentableNamespacePlacement(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "namespaced-yaml")
	const qualified = ".*native YAML table facet with database, catalog, path, or overload qualification"
	for _, test := range []struct{ name, wantErr string }{
		{"facet", qualified},
		{"reshape", ".*normalization changing path component count in native YAML placement"},
		{"overload-reshape", ".*normalization changing overload component count in native YAML placement"},
		{"overload-facet", qualified},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source := []byte("tables:\n  " + test.name + ":\n    columns:\n      id: {type: INTEGER}\n    retention: {seconds: 60}\n")
			db, err := yamlschema.Parse(c.Context(), runtime.YAML(), source)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestProviderYAMLNativeObjectOverloads(t *testing.T) {
	c := qt.New(t)
	host, runtime := yamlProviderCommand(c, "namespaced-yaml")
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), []byte("tables:\n  overload:\n    columns:\n      id: {type: INTEGER}\n    retention: {seconds: 60}\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureObjects.Len(), qt.Equals, 3)
	refs := db.FeatureObjects.Refs()
	c.Assert(refs[0].Signature.IsZero(), qt.IsTrue)
	c.Assert(refs[1].Signature.Values(), qt.DeepEquals, []objectidentity.Part{
		{Source: "INTEGER", Normalized: "integer"}, {Source: "TEXT", Normalized: "text"},
	})
	c.Assert(refs[2].Signature.Values(), qt.DeepEquals, []objectidentity.Part{{Source: "INTEGER, TEXT", Normalized: "integer, text"}})
	for _, ref := range refs {
		c.Assert(ref.SameNamespace(refs[0]), qt.IsTrue)
		c.Assert(ref.Name, qt.Equals, refs[0].Name)
		c.Assert(db.FeatureCoverage.Lookup(schemaext.Kind(ref.Kind), ref).State, qt.Equals, schemaext.Complete)
	}
	envelopes, err := runtime.Codecs().EncodeObjects(c.Context(), schemaext.Desired, db.FeatureObjects)
	c.Assert(err, qt.IsNil)
	encoded, err := json.Marshal(envelopes)
	c.Assert(err, qt.IsNil)
	c.Assert(json.Unmarshal(encoded, &envelopes), qt.IsNil)
	restored, err := runtime.Codecs().DecodeObjects(c.Context(), schemaext.Desired, envelopes)
	c.Assert(err, qt.IsNil)
	c.Assert(restored.Refs(), qt.DeepEquals, refs)
	host.Close()
	offline, err := runtime.Codecs().EncodeObjects(c.Context(), schemaext.Desired, restored)
	c.Assert(err, qt.IsNil)
	c.Assert(offline, qt.DeepEquals, envelopes)
}
