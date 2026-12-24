package chsql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/internal/chsql"
)

// A quoted name and its bare spelling are one name, since the server prints a
// sorting key written (`id`, `a b`) back as (id, `a b`); a string literal
// with the same text is a value and stays apart from the name.
func TestSameKey_QuotedNames(t *testing.T) {
	for _, test := range []struct {
		name, a, b string
		want       bool
	}{
		{name: "a backquoted name", a: "(`id`, `a b`)", b: "(id, `a b`)", want: true},
		{name: "a double-quoted name", a: `"id"`, b: "id", want: true},
		{name: "a doubled backtick", a: "`a``b`", b: "`a\\`b`", want: true},
		{name: "a string literal", a: "concat(id, 'id')", b: "concat(id, id)", want: false},
		{name: "another name", a: "(`id`, `a b`)", b: "(id, `a c`)", want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameKey(test.a, test.b), qt.Equals, test.want)
			c.Assert(chsql.SameExpression(test.a, test.b), qt.Equals, test.want)
		})
	}
}

// TestSameKey_StoredSpelling pins key elements ClickHouse 24.10, 26.3 and
// 26.11 store in another spelling than the one written: CASE as multiIf, ::
// and CAST AS as CAST(x, 'T'), and IS NOT DISTINCT FROM as <=>. Each stored
// side is what system.tables reports for the written one on 26.3.
func TestSameKey_StoredSpelling(t *testing.T) {
	for _, test := range []struct {
		name, written, stored string
		want                  bool
	}{
		{name: "a CASE element", written: "(id, CASE WHEN d > toDate('2000-01-01') THEN 1 ELSE 0 END)", stored: "id, multiIf(d > toDate('2000-01-01'), 1, 0)", want: true},
		{name: "a cast written with ::", written: "(id, d::Date)", stored: "id, CAST(d, 'Date')", want: true},
		{name: "a cast written with AS", written: "CAST(d AS Date)", stored: "CAST(d, 'Date')", want: true},
		{name: "IS NOT DISTINCT FROM", written: "(id, d IS NOT DISTINCT FROM toDate(0))", stored: "id, d <=> toDate(0)", want: true},
		{name: "a direction, stored as a call of tuple", written: "(id DESC, name)", stored: "tuple(id DESC, name)", want: true},
		{name: "one element, stored in parentheses", written: "a[1]", stored: "(a[1])", want: true},
		{name: "a call of tuple beside another element", written: "(tuple(id, name), d)", stored: "id, name, d", want: false},
		{name: "a cast to another type", written: "(id, d::Date)", stored: "id, CAST(d, 'Date32')", want: false},
		{name: "a CASE with another ELSE", written: "(id, CASE WHEN a THEN 1 END)", stored: "id, multiIf(a, 1, 0)", want: false},
		{name: "an element fewer", written: "(id, d::Date)", stored: "CAST(d, 'Date')", want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameKey(test.written, test.stored), qt.Equals, test.want)
		})
	}
}
