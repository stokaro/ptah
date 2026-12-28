package pgidentity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgidentity"
)

func TestIdentityStartAtOne(t *testing.T) {
	tests := []struct {
		name, held, desired string
		want                []string
	}{
		{name: "ascending repeat", held: "START WITH 1 MINVALUE 0", desired: "MINVALUE 0 START WITH 1"},
		{name: "ascending implicit start", held: "START WITH 1 MINVALUE 0", desired: "MINVALUE 0", want: []string{"SET START WITH 0"}},
		{name: "descending repeat", held: "START WITH 1 INCREMENT BY -1 MAXVALUE 5", desired: "MAXVALUE 5 INCREMENT BY -1 START WITH 1"},
		{name: "descending implicit start", held: "START WITH 1 INCREMENT BY -1 MAXVALUE 5", desired: "INCREMENT BY -1 MAXVALUE 5", want: []string{"SET START WITH 5"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held, err := pgidentity.Parse("integer", test.held, "", "")
			c.Assert(err, qt.IsNil)
			desired, err := pgidentity.Parse("integer", test.desired, "", "")
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Changes(held), qt.DeepEquals, test.want)
		})
	}
}
