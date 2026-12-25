package pgconnect_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/connector/pgconnect"
)

// pgx refuses a time, a number and a boolean for a text placeholder, and the
// server reads the text of each as the placeholder's type.
func TestBindScanned(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  any
	}{
		{name: "a time", value: time.Date(2024, 1, 1, 1, 0, 0, 1000, time.UTC), want: "2024-01-01T01:00:00.000001Z"},
		{name: "a narrow integer", value: int32(5), want: int64(5)},
		{name: "text", value: "05", want: "05"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := pgconnect.Service{}.BindScanned("", test.value)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestBindText(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  any
	}{
		{name: "a whole number", value: int64(-5), want: "-5"},
		{name: "an unsigned number", value: uint64(18446744073709551615), want: "18446744073709551615"},
		{name: "a float", value: float64(0.1), want: "0.1"},
		{name: "a boolean", value: true, want: "true"},
		{name: "text", value: "05", want: "05"},
		{name: "a NULL", value: nil, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgconnect.Service{}.BindText("", test.value), qt.Equals, test.want)
		})
	}
}

// A CALL or a DO can commit, which PostgreSQL refuses inside a transaction.
func TestRunsOutsideTransaction(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  bool
	}{
		{name: "a CALL after a comment", query: "-- claim\n call next_batch($1)", want: true},
		{name: "a DO block", query: "DO $$ BEGIN COMMIT; END $$", want: true},
		{name: "a query", query: "SELECT id FROM calls ORDER BY id", want: false},
		{name: "a delete", query: "DELETE FROM q RETURNING id", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgconnect.Service{}.RunsOutsideTransaction(test.query), qt.Equals, test.want)
		})
	}
}
