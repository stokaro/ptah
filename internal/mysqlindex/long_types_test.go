package mysqlindex_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlindex"
)

func TestHoldsNoWhole_HappyPath(t *testing.T) {
	tests := []struct {
		columnType string
		want       bool
	}{
		{columnType: "text", want: true},
		{columnType: "TEXT CHARACTER SET utf8mb4", want: true},
		{columnType: "text(100)", want: true},
		{columnType: "longblob", want: true},
		{columnType: "json", want: true},
		{columnType: "varchar(20)"},
		{columnType: "int"},
		{columnType: ""},
	}
	for _, test := range tests {
		t.Run(test.columnType, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(mysqlindex.HoldsNoWhole(test.columnType), qt.Equals, test.want)
		})
	}
}
