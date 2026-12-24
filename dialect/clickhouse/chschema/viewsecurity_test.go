package chschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// The account is one quoted identifier whatever it contains, so a name can
// neither end the clause nor be read as the CURRENT_USER keyword.
func TestViewSecurity_Clause(t *testing.T) {
	tests := []struct {
		name     string
		security chschema.ViewSecurity
		want     string
	}{
		{"a mode alone", chschema.ViewSecurity{Mode: chschema.SecurityNone}, "SQL SECURITY NONE"},
		{"an account", chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}, "DEFINER = `bob` SQL SECURITY DEFINER"},
		{"an account with a host", chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "mira@127.0.0.1"}, "DEFINER = `mira@127.0.0.1` SQL SECURITY DEFINER"},
		{"the keyword as a name", chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "CURRENT_USER"}, "DEFINER = `CURRENT_USER` SQL SECURITY DEFINER"},
		{"quotes and a backslash", chschema.ViewSecurity{Mode: chschema.SecurityInvoker, Definer: "a`b\\c"}, "DEFINER = `a``b\\\\c` SQL SECURITY INVOKER"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.security.Clause(), qt.Equals, test.want)
		})
	}
}

// A declaration made from an observation names the account the source named,
// and none where the name is that of the account that replayed the source.
func TestObservedViewSecurity_Desired(t *testing.T) {
	definer := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	tests := []struct {
		name     string
		observed *chschema.ObservedViewSecurity
		want     *chschema.DesiredViewSecurity
	}{
		{"an account of the source", &chschema.ObservedViewSecurity{ViewSecurity: definer}, &chschema.DesiredViewSecurity{ViewSecurity: definer}},
		{
			"the account of the read", &chschema.ObservedViewSecurity{ViewSecurity: definer, OwnAccount: true},
			&chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner}},
		},
		{"no clause", nil, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.observed.Desired(), qt.DeepEquals, test.want)
		})
	}
}

func TestDesiredViewSecurity_Observed(t *testing.T) {
	c := qt.New(t)
	security := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}

	observed, err := (&chschema.DesiredViewSecurity{ViewSecurity: security}).Observed()

	c.Assert(err, qt.IsNil)
	c.Assert(observed, qt.DeepEquals, &chschema.ObservedViewSecurity{ViewSecurity: security})
	invalid, err := (&chschema.DesiredViewSecurity{}).Observed()
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(invalid, qt.IsNil)
}

func TestViewSecurityEqual(t *testing.T) {
	desired := func(mode, definer string) *chschema.DesiredViewSecurity {
		return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
	}
	observed := func(definer string, own bool) *chschema.ObservedViewSecurity {
		return &chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: definer}, OwnAccount: own}
	}
	tests := []struct {
		name        string
		left, right schemaext.Value
		want        bool
	}{
		{"the same declaration", desired("DEFINER", "bob"), desired("DEFINER", "bob"), true},
		{"another mode", desired("DEFINER", "bob"), desired("NONE", "bob"), false},
		{"another account", desired("DEFINER", "bob"), desired("DEFINER", "carl"), false},
		{"a declaration and an observation", desired("DEFINER", "bob"), observed("bob", false), false},
		{"a nil declaration", desired("DEFINER", "bob"), (*chschema.DesiredViewSecurity)(nil), false},
		{"two nil declarations", (*chschema.DesiredViewSecurity)(nil), (*chschema.DesiredViewSecurity)(nil), true},
		{"the same observation", observed("bob", true), observed("bob", true), true},
		{"another owner of the name", observed("bob", true), observed("bob", false), false},
		{"two nil observations", (*chschema.ObservedViewSecurity)(nil), (*chschema.ObservedViewSecurity)(nil), true},
		{"a nil observation", (*chschema.ObservedViewSecurity)(nil), observed("bob", false), false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.left.Equal(test.right), qt.Equals, test.want)
		})
	}
}

// A clause that names no account takes any definer. A comparison may name one
// in it, and nothing else.
func TestDesiredViewSecurity_CompletesDeclaration(t *testing.T) {
	open, bob := chschema.ViewSecurity{Mode: chschema.SecurityDefiner}, chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	carl, none := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "carl"}, chschema.ViewSecurity{Mode: chschema.SecurityNone}
	tests := []struct {
		name            string
		value, declared chschema.ViewSecurity
		want            bool
	}{
		{name: "a name for an open clause", value: bob, declared: open, want: true},
		{name: "another name", value: carl, declared: bob},
		{name: "no name for a named clause", value: open, declared: bob},
		{name: "another mode", value: none, declared: open},
		{name: "a definer in place of another mode", value: bob, declared: none},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			value, declared := &chschema.DesiredViewSecurity{ViewSecurity: test.value}, &chschema.DesiredViewSecurity{ViewSecurity: test.declared}

			c.Assert(value.CompletesDeclaration(declared), qt.Equals, test.want)
			c.Assert(value.CompletesDeclaration(nil), qt.IsFalse)
			c.Assert(value.CompletesDeclaration((*chschema.DesiredViewSecurity)(nil)), qt.IsFalse)
		})
	}
	c := qt.New(t)
	c.Assert((*chschema.DesiredViewSecurity)(nil).CompletesDeclaration(&chschema.DesiredViewSecurity{ViewSecurity: open}), qt.IsFalse)
}

func TestViewSecurityCodecs_HappyPath(t *testing.T) {
	desired, observed := chschema.ViewSecurityCodecs()[0], chschema.ViewSecurityCodecs()[1]
	tests := []struct {
		name  string
		codec schemaext.Codec
		value schemaext.Payload
		want  string
	}{
		{
			"a declaration", desired, &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}},
			`{"mode":"DEFINER","definer":"bob"}`,
		},
		{
			"a declaration without an account", desired, &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityInvoker}},
			`{"mode":"INVOKER"}`,
		},
		{
			"an observation of the read's own account", observed,
			&chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "ptah"}, OwnAccount: true},
			`{"mode":"DEFINER","definer":"ptah","own_account":true}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			encoded, err := test.codec.Encode(test.value)
			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want)
			decoded, err := test.codec.Decode(encoded)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, test.value)
		})
	}
}

func TestViewSecurityCodecs_FailurePath(t *testing.T) {
	desired, observed := chschema.ViewSecurityCodecs()[0], chschema.ViewSecurityCodecs()[1]
	tests := []struct {
		name  string
		codec schemaext.Codec
		data  string
	}{
		{"null", desired, `null`},
		{"no mode", desired, `{"definer":"bob"}`},
		{"an unknown mode", desired, `{"mode":"OWNER"}`},
		{"a lower-case mode", desired, `{"mode":"definer"}`},
		{"an empty account", desired, `{"mode":"DEFINER","definer":""}`},
		{"a blank account", desired, `{"mode":"DEFINER","definer":" "}`},
		{"a NUL byte", desired, `{"mode":"DEFINER","definer":"a\u0000"}`},
		{"a property of the observation", desired, `{"mode":"DEFINER","definer":"bob","own_account":true}`},
		{"an own account without a name", observed, `{"mode":"DEFINER","own_account":true}`},
		{"an unknown property", observed, `{"mode":"DEFINER","host":"h"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			decoded, err := test.codec.Decode([]byte(test.data))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
}
