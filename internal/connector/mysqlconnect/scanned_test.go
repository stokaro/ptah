package mysqlconnect_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/connector/mysqlconnect"
)

// A number declared as text binds as its text, so that a string column is
// compared as a string. A BIT does not: a string compared with one is read as
// bytes.
func TestBindText(t *testing.T) {
	tests := []struct {
		name         string
		databaseType string
		value        any
		want         any
	}{
		{name: "a whole number", databaseType: "INT", value: int64(5), want: "5"},
		{name: "a large unsigned number", databaseType: "UNSIGNED BIGINT", value: uint64(18446744073709551001), want: "18446744073709551001"},
		{name: "a float", databaseType: "FLOAT", value: float64(1.5), want: "1.5"},
		{name: "a BIT", databaseType: "BIT", value: uint64(341), want: uint64(341)},
		{name: "text", databaseType: "VARCHAR", value: "05", want: "05"},
		{name: "a NULL", databaseType: "INT", value: nil, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(mysqlconnect.Service{}.BindText(test.databaseType, test.value), qt.Equals, test.want)
		})
	}
}

func TestRowValuePreservesPackedData(t *testing.T) {
	c := qt.New(t)
	service := mysqlconnect.Service{}
	zero, err := service.RowValue("BIT", []byte{0})
	c.Assert(err, qt.IsNil)
	c.Assert(zero, qt.Equals, uint64(0))
	value, err := service.RowValue("BIT(12)", []byte{1, 2})
	c.Assert(err, qt.IsNil)
	c.Assert(value, qt.Equals, uint64(258))
	c.Assert(service.HoldsBytes("GEOMETRY"), qt.IsTrue)
	c.Assert(service.HoldsBytes("POINT"), qt.IsTrue)
	c.Assert(service.HoldsBytes("VARCHAR"), qt.IsFalse)
}
