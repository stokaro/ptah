package crdbast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbast"
	"ptah.run/dialect/cockroachdb/crdbdiff"
	"ptah.run/dialect/cockroachdb/crdbschema"
)

func TestAlterRowTTL_CodecRoundTripsAndClonesIndependently(t *testing.T) {
	c := qt.New(t)

	op := &crdbast.AlterRowTTL{Change: crdbdiff.RowTTL{
		Before: &crdbschema.ObservedRowTTL{Policy: crdbschema.Policy{ExpirationExpression: "a", Pause: true}},
		After:  &crdbschema.DesiredRowTTL{Policy: crdbschema.Policy{ExpirationExpression: "b"}},
	}}
	codec := crdbast.Codecs()[0]
	encoded, err := codec.Encode(op)
	c.Assert(err, qt.IsNil)
	c.Assert(string(encoded), qt.Equals, `{"change":{"after":{"ttl_expiration_expression":"b"},"before":{"ttl_expiration_expression":"a","ttl_pause":true}}}`)
	decoded, err := codec.Decode(encoded)
	c.Assert(err, qt.IsNil)
	c.Assert(decoded, qt.DeepEquals, op)

	cloned := op.CloneExtension().(*crdbast.AlterRowTTL)
	cloned.Change.After.Policy.ExpirationExpression = "mutated"
	c.Assert(op.Change.After.Policy.ExpirationExpression, qt.Equals, "b")
}

func TestAlterRowTTL_CodecFailurePath(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{name: "no change", data: `{}`},
		{name: "an extra property", data: `{"change":{"after":{"ttl_expire_after":"1 day"}},"table":"t"}`},
		{name: "a change that changes nothing", data: `{"change":{"after":{"ttl_expire_after":"72 hours"},"before":{"ttl_expire_after":"72:00:00"}}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			decoded, err := crdbast.Codecs()[0].Decode([]byte(test.data))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(decoded, qt.IsNil)
		})
	}
}

// A change that puts rows past their time is destructive: an expression set
// or changed, and an expression removed while ttl_expire_after stays, since
// the hidden column it fills then decides and can hold times already past. A
// ttl_expire_after set or changed puts no row past its time, and the other
// parameters set when and how the job deletes, so those changes are
// behavioral, as a removed policy is.
func TestAlterRowTTL_Effect(t *testing.T) {
	const (
		expiresRows = "the TTL job deletes the rows already past their time under the new expiry on its next run, and restoring a prior policy does not recover them"
		removedTTL  = "without a row-level TTL every row is kept, including the rows already past their time, and no job deletes them"
		keepsExpiry = "the change puts no row past its time: ttl_expire_after applies to rows as they are written, a new one gives the rows the table holds its full interval, and the other parameters set when and how the job deletes"
	)
	observed := func(p crdbschema.Policy) *crdbschema.ObservedRowTTL { return &crdbschema.ObservedRowTTL{Policy: p} }
	desired := func(p crdbschema.Policy) *crdbschema.DesiredRowTTL { return &crdbschema.DesiredRowTTL{Policy: p} }
	tests := []struct {
		name   string
		change crdbdiff.RowTTL
		impact schemaext.Impact
		reason string
	}{
		{
			name:   "an expression set",
			change: crdbdiff.RowTTL{After: desired(crdbschema.Policy{ExpirationExpression: "expires_at"})},
			impact: schemaext.Destructive, reason: expiresRows,
		},
		{
			name: "an expression changed",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpirationExpression: "ts + INTERVAL '90 days'"}),
				After:  desired(crdbschema.Policy{ExpirationExpression: "ts + INTERVAL '30 days'"}),
			},
			impact: schemaext.Destructive, reason: expiresRows,
		},
		{
			name: "an expression set beside ttl_expire_after",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpireAfter: "72:00:00"}),
				After:  desired(crdbschema.Policy{ExpireAfter: "72 hours", ExpirationExpression: "expires_at"}),
			},
			impact: schemaext.Destructive, reason: expiresRows,
		},
		{
			name: "an expression removed while ttl_expire_after stays",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpireAfter: "72:00:00", ExpirationExpression: "expires_at"}),
				After:  desired(crdbschema.Policy{ExpireAfter: "72 hours"}),
			},
			impact: schemaext.Destructive, reason: expiresRows,
		},
		{
			name: "an expression replaced by ttl_expire_after",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpirationExpression: "expires_at"}),
				After:  desired(crdbschema.Policy{ExpireAfter: "72 hours"}),
			},
			impact: schemaext.Behavioral, reason: keepsExpiry,
		},
		{
			name:   "ttl_expire_after set",
			change: crdbdiff.RowTTL{After: desired(crdbschema.Policy{ExpireAfter: "30 days"})},
			impact: schemaext.Behavioral, reason: keepsExpiry,
		},
		{
			name: "ttl_expire_after shortened",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpireAfter: "90 days"}),
				After:  desired(crdbschema.Policy{ExpireAfter: "30 days"}),
			},
			impact: schemaext.Behavioral, reason: keepsExpiry,
		},
		{
			name: "the job's schedule changed",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpirationExpression: "expires_at", JobCron: "@daily"}),
				After:  desired(crdbschema.Policy{ExpirationExpression: "expires_at", JobCron: "@hourly"}),
			},
			impact: schemaext.Behavioral, reason: keepsExpiry,
		},
		{
			name: "the job resumed",
			change: crdbdiff.RowTTL{
				Before: observed(crdbschema.Policy{ExpirationExpression: "expires_at", Pause: true}),
				After:  desired(crdbschema.Policy{ExpirationExpression: "expires_at"}),
			},
			impact: schemaext.Behavioral, reason: keepsExpiry,
		},
		{
			name:   "the policy removed",
			change: crdbdiff.RowTTL{Before: observed(crdbschema.Policy{ExpirationExpression: "expires_at"})},
			impact: schemaext.Behavioral, reason: removedTTL,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			effect := (&crdbast.AlterRowTTL{Change: test.change}).Effect()

			c.Assert(effect, qt.DeepEquals, schemaext.Effect{Impact: test.impact, Reason: test.reason})
		})
	}
}

// An operation whose change has no operand, or no operation at all, reports
// no effect, which the safety classifier reads as unknown.
func TestAlterRowTTL_EffectOfAnInvalidChangeIsUnknown(t *testing.T) {
	for _, op := range []*crdbast.AlterRowTTL{nil, {}} {
		c := qt.New(t)
		c.Assert(op.Effect(), qt.DeepEquals, schemaext.Effect{})
	}
}
