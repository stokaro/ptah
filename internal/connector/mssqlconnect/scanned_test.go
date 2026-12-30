package mssqlconnect_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/connector/mssqlconnect"
)

func TestRowValueGUID(t *testing.T) {
	c := qt.New(t)
	service := mssqlconnect.Service{}
	value, err := service.RowValue("UNIQUEIDENTIFIER", []byte{0x33, 0x22, 0x11, 0, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff})
	c.Assert(err, qt.IsNil)
	c.Assert(value, qt.Equals, "00112233-4455-6677-8899-aabbccddeeff")
	_, err = service.RowValue("UNIQUEIDENTIFIER", []byte{1, 2})
	c.Assert(err, qt.ErrorMatches, "uniqueidentifier contains 2 bytes, expected 16")
}
