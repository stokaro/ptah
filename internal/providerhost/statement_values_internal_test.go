package providerhost

// White-box testing required: a provider process that runs on SQLite returns
// no unsigned, decimal, date, interval or native value, so the conversion of a
// result's values is read here for every kind the contract carries. A read-only
// handle reaches callers only as a query session, which offers no transaction,
// so its refusal is read on the driver's connection.

import (
	"database/sql/driver"
	"strconv"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/providerpage"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func TestDriverValueOf_HappyPath(t *testing.T) {
	decimal := func(digits string, scale uint32) *protocol.DataValue {
		return &protocol.DataValue{Value: &protocol.DataValue_DecimalValue{DecimalValue: &protocol.DecimalValue{Digits: digits, Scale: scale}}}
	}
	for _, test := range []struct {
		name  string
		value *protocol.DataValue
		want  driver.Value
	}{
		{name: "a null", value: &protocol.DataValue{Value: &protocol.DataValue_Null{Null: &protocol.Empty{}}}, want: nil},
		{name: "a boolean", value: &protocol.DataValue{Value: &protocol.DataValue_BoolValue{BoolValue: true}}, want: true},
		{name: "an integer", value: &protocol.DataValue{Value: &protocol.DataValue_Int64Value{Int64Value: -7}}, want: int64(-7)},
		{name: "the largest unsigned value of int64", value: &protocol.DataValue{Value: &protocol.DataValue_Uint64Value{Uint64Value: 9223372036854775807}},
			want: int64(9223372036854775807)},
		{name: "an unsigned value above int64", value: &protocol.DataValue{Value: &protocol.DataValue_Uint64Value{Uint64Value: 9223372036854775808}},
			want: "9223372036854775808"},
		{name: "a double", value: &protocol.DataValue{Value: &protocol.DataValue_DoubleValue{DoubleValue: 1.5}}, want: 1.5},
		{name: "a string", value: &protocol.DataValue{Value: &protocol.DataValue_StringValue{StringValue: "CZ"}}, want: "CZ"},
		{name: "bytes", value: &protocol.DataValue{Value: &protocol.DataValue_BytesValue{BytesValue: []byte{0, 1}}}, want: []byte{0, 1}},
		{name: "a decimal", value: decimal("12345", 2), want: "123.45"},
		{name: "a decimal below one", value: decimal("-5", 2), want: "-0.05"},
		{name: "a decimal without a scale", value: decimal("12345", 0), want: "12345"},
		{name: "a timestamp", value: &protocol.DataValue{Value: &protocol.DataValue_TimestampValue{TimestampValue: &protocol.TimestampValue{Seconds: 1767312000, Nanos: 5}}},
			want: time.Date(2026, 1, 2, 0, 0, 0, 5, time.UTC)},
		{name: "a date", value: &protocol.DataValue{Value: &protocol.DataValue_DateValue{DateValue: 20455}}, want: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		{name: "a date before the epoch", value: &protocol.DataValue{Value: &protocol.DataValue_DateValue{DateValue: -1}},
			want: time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)},
		{name: "an interval", value: &protocol.DataValue{Value: &protocol.DataValue_IntervalValue{IntervalValue: &protocol.IntervalValue{Months: 1, Days: 2, Nanoseconds: 3}}},
			want: "1 months 2 days 3 nanoseconds"},
		{name: "a JSON document", value: &protocol.DataValue{Value: &protocol.DataValue_JsonValue{JsonValue: `{"a":1}`}}, want: `{"a":1}`},
		{name: "a native value", value: &protocol.DataValue{Value: &protocol.DataValue_NativeValue{NativeValue: &protocol.NativeValue{Type: "uuid", Payload: []byte{9}}}},
			want: []byte{9}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := driverValueOf(test.value)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestDriverValueOf_FailurePath(t *testing.T) {
	c := qt.New(t)
	got, err := driverValueOf(&protocol.DataValue{})
	c.Assert(err, qt.ErrorMatches, "a statement result holds an unset value")
	c.Assert(got, qt.IsNil)
}

func TestStatementConnReadOnlyBeginsNoTransaction_FailurePath(t *testing.T) {
	c := qt.New(t)
	tx, err := (&statementConn{readOnly: true}).BeginTx(c.Context(), driver.TxOptions{})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(tx, qt.IsNil)
}

// A result whose pages never end is refused: one that repeats a token, and one
// that goes on without a row.
func TestStatementRowsAdvance_FailurePath(t *testing.T) {
	t.Run("a repeated token", func(t *testing.T) {
		c := qt.New(t)
		rows := &statementRows{next: "a"}
		c.Assert(rows.advance(1), qt.IsNil)
		c.Assert(rows.advance(1), qt.ErrorIs, provider.ErrProtocol)
	})
	t.Run("no row", func(t *testing.T) {
		c := qt.New(t)
		rows := &statementRows{}
		for page := range providerpage.MaxEmptyPages {
			rows.next = strconv.Itoa(page)
			c.Assert(rows.advance(0), qt.IsNil)
		}
		rows.next = "last"
		c.Assert(rows.advance(0), qt.ErrorIs, provider.ErrProtocol)
	})
}
