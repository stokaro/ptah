package datadiff_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/datadiff"
)

func TestComputeWithOptionsMatchesDriverRepresentations(t *testing.T) {
	tests := []struct {
		name, dialect, columnType string
		desired, live             any
	}{
		{name: "decimal key scale", dialect: "postgres", columnType: "DECIMAL(10,2)", desired: 12.5, live: "12.50"},
		{name: "decimal key rounds to storage scale", dialect: "postgres", columnType: "DECIMAL(10,2)", desired: 12.504, live: "12.50"},
		{name: "negative decimal halfway rounds away from zero", dialect: "postgres", columnType: "DECIMAL(10,2)", desired: -9.995, live: "-10.00"},
		{name: "exact integer", dialect: "oracle", columnType: "NUMBER(20)", desired: uint64(9007199254740993), live: "9007199254740993"},
		{name: "date key", dialect: "postgres", columnType: "DATE", desired: "2026-01-02", live: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		{name: "fixed width key", dialect: "postgres", columnType: "CHAR(5)", desired: "US", live: "US   "},
		{name: "UUID key", dialect: "postgres", columnType: "UUID", desired: "AAAAAAAA-2222-3333-4444-555555555555", live: "aaaaaaaa-2222-3333-4444-555555555555"},
		{name: "UUID key with an alternative spelling", dialect: "postgres", columnType: "UUID", desired: "{AAAAAAAA222233334444555555555555}", live: "aaaaaaaa-2222-3333-4444-555555555555"},
		{name: "SQLite boolean", dialect: "sqlite", columnType: "BOOLEAN", desired: true, live: int64(1)},
		{name: "SQLite numeric literal rounds to stored real", dialect: "sqlite", columnType: "DECIMAL", desired: "18446744073709551615", live: 1.8446744073709552e19},
		{name: "SQLite floating spelling rounds to stored integer", dialect: "sqlite", columnType: "DECIMAL", desired: "9007199254740993.0", live: int64(9007199254740992)},
		{name: "SQLite integer spelling keeps full precision", dialect: "sqlite", columnType: "DECIMAL", desired: "9007199254740993", live: int64(9007199254740993)},
		{name: "MySQL boolean", dialect: "mysql", columnType: "TINYINT(1)", desired: false, live: int64(0)},
		{name: "double", dialect: "mysql", columnType: "DOUBLE PRECISION", desired: 1000000, live: float64(1e6)},
		{name: "real", dialect: "postgres", columnType: "REAL", desired: 0.1, live: float64(float32(0.1))},
		{name: "JSONB", dialect: "postgres", columnType: "JSONB", desired: `{"b":2,"a":1.0}`, live: []byte(`{"a": 1, "b": 2}`)},
		{name: "MySQL JSON", dialect: "mysql", columnType: "JSON", desired: `{"a":[1e1]}`, live: `{"a": [10]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			diff, err := datadiff.ComputeWithOptions("", "reference", []string{"id"},
				[]datadiff.Row{{"id": tt.desired, "value": tt.desired}}, []datadiff.Row{{"id": tt.live, "value": tt.live, "note": "keep"}},
				datadiff.ComputeOptions{Dialect: tt.dialect, ColumnTypes: map[string]string{"id": tt.columnType, "value": tt.columnType}})
			c.Assert(err, qt.IsNil)
			c.Assert(diff.Inserts, qt.HasLen, 0)
			c.Assert(diff.Updates, qt.HasLen, 0)
			c.Assert(diff.Deletes, qt.HasLen, 0)
		})
	}
}

func TestComputeWithOptionsReportsDistinctValues(t *testing.T) {
	c := qt.New(t)
	diff, err := datadiff.ComputeWithOptions("", "reference", []string{"id"},
		[]datadiff.Row{{"id": 1, "amount": "9007199254740993", "text": "US"}},
		[]datadiff.Row{{"id": 1, "amount": "9007199254740992", "text": "US "}},
		datadiff.ComputeOptions{Dialect: "postgres", ColumnTypes: map[string]string{"amount": "NUMERIC", "text": "VARCHAR(5)"}})
	c.Assert(err, qt.IsNil)
	c.Assert(diff.Updates, qt.HasLen, 1)
}

func TestComputeWithOptionsKeepsSQLiteTextDistinct(t *testing.T) {
	tests := []struct {
		name, columnType, live string
		desired                any
	}{
		{name: "stored boolean text", columnType: "BOOLEAN", desired: true, live: "true"},
		{name: "numeric text with Unicode whitespace", columnType: "DECIMAL", desired: 1, live: "\u00a01"},
		{name: "different stored date text", columnType: "DATE", desired: "2026-01-02", live: "2026-01-02T18:00:00Z"},
		{name: "UUID text case", columnType: "UUID", desired: "AAAAAAAA-2222-3333-4444-555555555555", live: "aaaaaaaa-2222-3333-4444-555555555555"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			diff, err := datadiff.ComputeWithOptions("", "reference", []string{"id"},
				[]datadiff.Row{{"id": 1, "value": tt.desired}},
				[]datadiff.Row{{"id": 1, "value": tt.live}},
				datadiff.ComputeOptions{Dialect: "sqlite", ColumnTypes: map[string]string{"value": tt.columnType}})
			c.Assert(err, qt.IsNil)
			c.Assert(diff.Updates, qt.HasLen, 1)
		})
	}
}
