package chdiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

func heldSecurity(mode, definer string) *chschema.ObservedViewSecurity {
	return &chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

func statedSecurity(mode, definer string) *chschema.DesiredViewSecurity {
	return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

// A plain view without a clause runs as INVOKER does. A materialized view
// without one runs with the rights of whoever inserts, which no mode states, so
// a transition from it is unknown.
func TestViewSecurityAccess(t *testing.T) {
	tests := []struct {
		name   string
		view   objectidentity.Kind
		before *chschema.ObservedViewSecurity
		after  *chschema.DesiredViewSecurity
		want   schemaext.Access
	}{
		{"checks stop", objectidentity.KindView, heldSecurity("DEFINER", "bob"), statedSecurity("NONE", ""), schemaext.AccessWidens},
		{"checks start", objectidentity.KindView, heldSecurity("NONE", ""), statedSecurity("DEFINER", "bob"), schemaext.AccessNarrows},
		{"readers get the definer's rights", objectidentity.KindView, heldSecurity("INVOKER", ""), statedSecurity("DEFINER", "bob"), schemaext.AccessWidens},
		{"readers lose the definer's rights", objectidentity.KindView, heldSecurity("DEFINER", "bob"), statedSecurity("INVOKER", ""), schemaext.AccessNarrows},
		{"a plain view gains a definer", objectidentity.KindView, nil, statedSecurity("DEFINER", "bob"), schemaext.AccessWidens},
		{"a plain view loses its clause", objectidentity.KindView, heldSecurity("DEFINER", "bob"), nil, schemaext.AccessNarrows},
		{"an account beside NONE", objectidentity.KindView, heldSecurity("NONE", "bob"), statedSecurity("NONE", ""), schemaext.AccessUnchanged},
		{"another definer", objectidentity.KindView, heldSecurity("DEFINER", "bob"), statedSecurity("DEFINER", "carl"), schemaext.AccessUnknown},
		{"a materialized view gains a definer", objectidentity.KindMatView, nil, statedSecurity("DEFINER", "bob"), schemaext.AccessUnknown},
		{"a materialized view stops the checks", objectidentity.KindMatView, nil, statedSecurity("NONE", ""), schemaext.AccessWidens},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			change := chdiff.NewViewSecurity(test.view, test.before, test.after)
			c.Assert(chdiff.ValidateViewSecurity(change), qt.IsNil)
			c.Assert(change.AccessEffect().Access, qt.Equals, test.want)
			c.Assert(change.AccessEffect().Reason, qt.Not(qt.Equals), "")
			c.Assert(change.Effect().Impact, qt.Equals, schemaext.Behavioral)
			c.Assert(schemaext.ReplacesOwner(change), qt.IsFalse)
		})
	}
}

func TestViewSecurityString(t *testing.T) {
	tests := []struct {
		name   string
		change *chdiff.ViewSecurity
		want   string
	}{
		{"changed", chdiff.NewViewSecurity(objectidentity.KindView, heldSecurity("INVOKER", ""), statedSecurity("DEFINER", "bob")), "SQL SECURITY INVOKER -> DEFINER = `bob` SQL SECURITY DEFINER"},
		{"gained", chdiff.NewViewSecurity(objectidentity.KindView, nil, statedSecurity("NONE", "")), "none -> SQL SECURITY NONE"},
		{"lost", chdiff.NewViewSecurity(objectidentity.KindView, heldSecurity("NONE", ""), nil), "SQL SECURITY NONE -> none"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.change.String(), qt.Equals, test.want)
		})
	}
}

func TestViewSecurityCodec_HappyPath(t *testing.T) {
	codec := chdiff.ViewSecurityCodecs()[0]
	tests := []struct {
		name   string
		change *chdiff.ViewSecurity
	}{
		{"both sides", chdiff.NewViewSecurity(objectidentity.KindView, heldSecurity("DEFINER", "bob"), statedSecurity("NONE", ""))},
		{"gained", chdiff.NewViewSecurity(objectidentity.KindMatView, nil, statedSecurity("DEFINER", "bob"))},
		{"lost", chdiff.NewViewSecurity(objectidentity.KindView, heldSecurity("DEFINER", "bob"), nil)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			encoded, err := codec.Encode(test.change)
			c.Assert(err, qt.IsNil)
			decoded, err := codec.Decode(encoded)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, test.change)
			copied := test.change.Copy()
			c.Assert(copied, qt.DeepEquals, test.change)
			c.Assert(copied, qt.Not(qt.Equals), test.change)
		})
	}
}

func TestViewSecurityCodec_FailurePath(t *testing.T) {
	const access = `"access":{"access":"widens","reason":"r"}`
	codec := chdiff.ViewSecurityCodecs()[0]
	for _, data := range []string{
		`{"before":null,"after":null,` + access + `}`,
		`{"after":{"mode":"NONE"},` + access + `}`,
		`{"before":null,"after":{"mode":"NONE"}}`,
		`{"before":null,"after":{"mode":"OWNER"},` + access + `}`,
		`{"before":null,"after":{"mode":"NONE"},"extra":1,` + access + `}`,
		`{"before":null,"after":{"mode":"NONE"},"access":{"access":"maybe","reason":"r"}}`,
	} {
		t.Run(data, func(t *testing.T) {
			c := qt.New(t)
			decoded, err := codec.Decode([]byte(data))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
	c := qt.New(t)
	encoded, err := codec.Encode(&chdiff.ViewSecurity{})
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(encoded, qt.IsNil)
}
