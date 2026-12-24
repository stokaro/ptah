package chast_test

import (
	"encoding/json"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

// The operation travels through the registry without the bundled runtime.
func TestModifyViewSecurityCodec_HappyPath(t *testing.T) {
	registry := must.Must(engine.New(engine.Provider{ID: "example.org/view-security", Codecs: chast.Codecs()})).Codecs()
	for _, security := range []chschema.ViewSecurity{
		{Mode: chschema.SecurityDefiner, Definer: "bob"},
		{Mode: chschema.SecurityNone},
	} {
		t.Run(security.Clause(), func(t *testing.T) {
			c := qt.New(t)
			op := &chast.ModifyViewSecurity{Security: security}

			data, err := registry.Marshal(t.Context(), schemaext.Operation, []schemaext.Payload{op})
			c.Assert(err, qt.IsNil)
			decoded, err := registry.Unmarshal(t.Context(), data)

			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, []schemaext.Payload{op})
			c.Assert(op.Effect().Impact, qt.Equals, schemaext.Behavioral)
		})
	}
}

func operationCodec(kind schemaext.Kind) schemaext.Codec {
	codecs := chast.Codecs()
	return codecs[slices.IndexFunc(codecs, func(candidate schemaext.Codec) bool { return candidate.Prototype.Kind() == kind })]
}

func TestProbeViewSecurityCodec_HappyPath(t *testing.T) {
	registry := must.Must(engine.New(engine.Provider{ID: "example.org/view-security", Codecs: chast.Codecs()})).Codecs()
	bob := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	tests := []struct {
		name string
		op   chast.ProbeViewSecurity
	}{
		{"the clause", chast.ProbeViewSecurity{Security: bob}},
		{"a database", chast.ProbeViewSecurity{Database: "analytics", Security: chschema.ViewSecurity{Mode: chschema.SecurityNone}}},
		{"the rights of a refreshable view", chast.ProbeViewSecurity{Security: bob, RefreshEngine: "ReplicatedMergeTree"}},
		{"a refreshable view without a clause", chast.ProbeViewSecurity{RefreshEngine: "MergeTree"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			data, err := registry.Marshal(t.Context(), schemaext.Operation, []schemaext.Payload{&test.op})
			c.Assert(err, qt.IsNil)
			decoded, err := registry.Unmarshal(t.Context(), data)

			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, []schemaext.Payload{&test.op})
			c.Assert(test.op.Effect().Impact, qt.Equals, schemaext.Additive)
		})
	}
}

func TestProbeViewSecurityCodec_FailurePath(t *testing.T) {
	codec := operationCodec(chast.ProbeViewSecurityKind)
	for _, data := range []string{
		`null`, `{}`, `{"security":{"mode":"OWNER"}}`, `{"security":{"mode":"NONE"},"extra":true}`,
		`{"database":"","security":{"mode":"NONE"}}`,
		`{"security":null,"refresh_engine":"MergeTree"}`, `{"security":{},"refresh_engine":"MergeTree"}`,
		`{"security":{"mode":"","definer":"bob"},"refresh_engine":"MergeTree"}`,
		`{"security":{"mode":"DEFINER"},"refresh_engine":""}`,
		`{"security":{"mode":"DEFINER"},"refresh_engine":"Memory"}`,
		`{"security":{"mode":"INVOKER"},"refresh_engine":"MergeTree"}`,
	} {
		t.Run(data, func(t *testing.T) {
			c := qt.New(t)
			decoded, err := codec.Decode(json.RawMessage(data))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
	for _, payload := range []schemaext.Payload{(*chast.ProbeViewSecurity)(nil), &chast.ProbeViewSecurity{}, modifyRefresh()} {
		c := qt.New(t)
		encoded, err := codec.Encode(payload)
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(encoded, qt.IsNil)
	}
}

func TestModifyViewSecurityCodec_FailurePath(t *testing.T) {
	codec := operationCodec(chast.ModifyViewSecurityKind)
	for _, data := range []string{
		`null`, `{}`, `{"security":null}`, `{"security":{}}`,
		`{"security":{"mode":"OWNER"}}`,
		`{"security":{"mode":"DEFINER","own_account":true}}`,
		`{"security":{"mode":"NONE"},"extra":true}`,
	} {
		t.Run(data, func(t *testing.T) {
			c := qt.New(t)
			decoded, err := codec.Decode(json.RawMessage(data))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
	for _, payload := range []schemaext.Payload{(*chast.ModifyViewSecurity)(nil), &chast.ModifyViewSecurity{}, modifyRefresh()} {
		c := qt.New(t)
		encoded, err := codec.Encode(payload)
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(encoded, qt.IsNil)
	}
}
