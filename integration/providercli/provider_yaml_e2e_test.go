//go:build integration

package providercli_test

import (
	"context"
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/yamlschema"
	"ptah.run/engine"
	"ptah.run/internal/providerhost"
)

func TestProviderInterpretsNativeYAML(t *testing.T) {
	c := qt.New(t)
	host, runtime := yamlProvider(c)
	source := []byte("retention: {on: future, seconds: 9007199254740993}\ntables:\n  future:\n    name: records\n    columns:\n      id: {type: INTEGER}\n")
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), source)
	c.Assert(err, qt.IsNil)
	registry := runtime.Codecs()
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Facets.DeclaredKinds(), qt.DeepEquals, []schemaext.Kind{"example.org/fixture/retention"})
	c.Assert(db.FeatureCoverage.KindRecords(), qt.HasLen, 1)
	identity, ok := registry.Identity("example.org/fixture/retention", schemaext.Desired)
	c.Assert(ok, qt.IsTrue)
	c.Assert(db.FeatureCoverage.KindRecords()[0].Model, qt.DeepEquals, identity)
	c.Assert(db.FeatureCoverage.SubjectRecords()[0].Knowledge.State, qt.Equals, schemaext.Complete)
	host.Close()
	envelopes, err := registry.EncodeFacets(c.Context(), schemaext.Desired, db.Tables[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(envelopes, qt.HasLen, 1)
	var wire struct {
		Payload []byte `json:"payload"`
	}
	c.Assert(json.Unmarshal(envelopes[0].Value.Payload, &wire), qt.IsNil)
	c.Assert(string(wire.Payload), qt.Equals, `{"seconds":9007199254740993}`)
}

func yamlProvider(c *qt.C) (*providerhost.Host, *engine.Runtime) {
	c.Helper()
	return yamlProviderCommand(c, "provider")
}

func yamlProviderCommand(c *qt.C, name string) (*providerhost.Host, *engine.Runtime) {
	return yamlProviderEnvironment(c, name, nil)
}

func yamlProviderEnvironment(c *qt.C, name string, environment []string) (*providerhost.Host, *engine.Runtime) {
	c.Helper()
	host, err := providerhost.Start(c.Context(), fixtureSpec(c, name, environment...))
	c.Assert(err, qt.IsNil)
	c.Cleanup(host.Close)
	runtime, err := engine.New(host.Provider())
	c.Assert(err, qt.IsNil)
	return host, runtime
}

func TestProviderYAMLTableFacetAndEmptyCoverage(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProvider(c)
	source := []byte("tables:\n  records:\n    columns:\n      id: {type: INTEGER}\n    retention: {}\n")
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), source)
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureCoverage.SubjectRecords()[0].Knowledge.State, qt.Equals, schemaext.Defaulted)
	encoded, err := runtime.Codecs().EncodeFacets(c.Context(), schemaext.Desired, db.Tables[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(encoded[0].Targets, qt.DeepEquals, []string{"fixture"})
	empty, err := yamlschema.Parse(c.Context(), runtime.YAML(), []byte("tables: {}\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(empty.FeatureCoverage.KindRecords(), qt.HasLen, 1)
	c.Assert(empty.FeatureCoverage.KindRecords()[0].Knowledge.Unscoped().State, qt.Equals, schemaext.Complete)
	c.Assert(empty.FeatureCoverage.SubjectRecords(), qt.HasLen, 0)
}

func TestProviderYAMLRefusalDiscardsSchema(t *testing.T) {
	c := qt.New(t)
	host, runtime := yamlProvider(c)
	const refused = `.*provider decode source failed \(Unknown\)`
	for _, row := range []struct{ name, value, wantErr string }{
		{"unknown field", "{typo: 12}", refused},
		{"explicit null", "null", refused},
		{"number too large", "{seconds: 1e1000}", refused},
		{"missing binding", "{on: missing, seconds: 60}", refused},
		{"unknown tag", "!custom 12", `.*unsupported YAML scalar tag "!custom"`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			source := []byte("retention: " + row.value + "\ntables:\n  records:\n    columns:\n      id: {type: INTEGER}\n    retention: {seconds: 60}\n")
			db, err := yamlschema.Parse(c.Context(), runtime.YAML(), source)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
	host.Close()
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), []byte("tables: {}\n"))
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(db, qt.IsNil)
}

func TestProviderYAMLDoesNotClaimAbsenceForOtherFormats(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "mixed-yaml")
	db, err := yamlschema.Parse(c.Context(), runtime.YAML(), []byte("tables: {}\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureCoverage.KindRecords(), qt.HasLen, 1)
	c.Assert(db.FeatureCoverage.KindRecords()[0].Knowledge.Unscoped().State, qt.Equals, schemaext.Uninspected)
	c.Assert(db.FeatureCoverage.KindRecords()[0].Knowledge.Unscoped().Reason, qt.Contains, "every registered engine")
	source := []byte("tables:\n  records:\n    columns:\n      id: {type: INTEGER}\n    retention: {seconds: 60}\n")
	db, err = yamlschema.Parse(c.Context(), runtime.YAML(), source)
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureCoverage.KindRecords()[0].Knowledge.Unscoped().State, qt.Equals, schemaext.Uninspected)
	c.Assert(db.FeatureCoverage.SubjectRecords()[0].Knowledge.State, qt.Equals, schemaext.Complete)
	c.Assert(db.FeatureCoverage.SubjectRecords()[0].Targets, qt.DeepEquals, []string{"fixture"})
}
