package clickhouselimits_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clickhouselimits"
)

// Every name is a limit, allowed or refused, and a name outside the list is
// none, whatever it resembles.
func TestIsLimit(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{name: "max_rows_to_read", want: true},
		{name: "max_expanded_ast_elements", want: true},
		{name: "max_memory_usage_for_user", want: true},
		{name: "max_rows_to_read_leaf", want: true},
		{name: "log_comment", want: false},
		{name: "MAX_ROWS_TO_READ", want: false},
		{name: "max_bytes_before_external_sort", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(clickhouselimits.IsLimit(test.name), qt.Equals, test.want)
		})
	}
}

// A refused limit is listed with no bound it may add, and an allowed one with
// the overflow mode that cuts it.
func TestLookup(t *testing.T) {
	tests := []struct {
		name    string
		want    clickhouselimits.Limit
		allowed bool
	}{
		{
			name:    "max_rows_to_read",
			want:    clickhouselimits.Limit{Name: "max_rows_to_read", Kind: clickhouselimits.MaximumLiftedByZero, CutBy: "read_overflow_mode"},
			allowed: true,
		},
		{
			name:    "min_execution_speed",
			want:    clickhouselimits.Limit{Name: "min_execution_speed", Kind: clickhouselimits.MinimumLiftedByZero},
			allowed: true,
		},
		{
			name: "max_rows_in_join",
			want: clickhouselimits.Limit{Name: "max_rows_in_join", Kind: clickhouselimits.Refused},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := clickhouselimits.Lookup(test.name)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(got.Allowed(), qt.Equals, test.allowed)
		})
	}
}

// A name outside the list has no entry.
func TestLookup_Missing(t *testing.T) {
	c := qt.New(t)
	got, ok := clickhouselimits.Lookup("log_comment")
	c.Assert(ok, qt.IsFalse)
	c.Assert(got, qt.Equals, clickhouselimits.Limit{})
}

// A value adds a bound by its limit's kind: above 0 and no looser than a
// default bound for a maximum or a minimum 0 lifts, from 0 up to the default
// for a maximum strictest at 0, and never for a refused limit or a value that
// is not a non-negative number.
func TestLimitAddsABound(t *testing.T) {
	tests := []struct {
		name         string
		limit        string
		value        string
		defaultValue string
		want         bool
	}{
		{name: "a maximum where the default is none", limit: "max_rows_to_read", value: "5", defaultValue: "0", want: true},
		{name: "a maximum lifted by 0", limit: "max_rows_to_read", value: "0", defaultValue: "0", want: false},
		{name: "a maximum above a default bound", limit: "max_query_size", value: "300000", defaultValue: "262144", want: false},
		{name: "a maximum at a default bound", limit: "max_query_size", value: "262144", defaultValue: "262144", want: true},
		{name: "a maximum strictest at 0", limit: "max_expanded_ast_elements", value: "0", defaultValue: "500000", want: true},
		{name: "a maximum strictest at 0, above the default", limit: "max_expanded_ast_elements", value: "500001", defaultValue: "500000", want: false},
		{name: "a minimum below a default bound", limit: "min_execution_speed", value: "1", defaultValue: "10", want: false},
		{name: "a minimum where the default is none", limit: "min_execution_speed", value: "1", defaultValue: "0", want: true},
		{name: "a refused limit", limit: "max_memory_usage_for_user", value: "150000000", defaultValue: "0", want: false},
		{name: "a negative value", limit: "max_rows_to_read", value: "-1", defaultValue: "0", want: false},
		{name: "a value that is not a number", limit: "max_rows_to_read", value: "abc", defaultValue: "0", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			l, ok := clickhouselimits.Lookup(test.limit)
			c.Assert(ok, qt.IsTrue)
			c.Assert(l.AddsABound(test.value, test.defaultValue), qt.Equals, test.want)
		})
	}
}

// All returns a copy: changing it leaves the list the guard reads alone.
func TestAll_ReturnsACopy(t *testing.T) {
	c := qt.New(t)
	first := clickhouselimits.All()
	first[0].Name = "changed"
	c.Assert(clickhouselimits.All()[0].Name, qt.Not(qt.Equals), "changed")
}
