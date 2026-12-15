package fileurl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/fileurl"
)

// TestCut_HappyPath matches the scheme in any case, as a URL scheme matches,
// and leaves the rest of the value as written.
func TestCut_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		value string
		rest  string
	}{
		{name: "lower case", value: "file://atlas.hcl", rest: "atlas.hcl"},
		{name: "upper case", value: "FILE://atlas.hcl", rest: "atlas.hcl"},
		{name: "mixed case", value: "File://Dir/x.sql?format=atlas", rest: "Dir/x.sql?format=atlas"},
		{name: "the scheme alone", value: "FILE://", rest: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			rest, found := fileurl.Cut(test.value)

			c.Assert(found, qt.IsTrue)
			c.Assert(rest, qt.Equals, test.rest)
			c.Assert(fileurl.Is(test.value), qt.IsTrue)
			c.Assert(fileurl.Trim(test.value), qt.Equals, test.rest)
		})
	}
}

// TestCut_FailurePath leaves a value with no file:// scheme as it is: a bare
// path, another scheme, a scheme missing a slash, and a value shorter than the
// scheme.
func TestCut_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "a bare path", value: "atlas.hcl"},
		{name: "another scheme", value: "env://dev"},
		{name: "one slash", value: "file:/atlas.hcl"},
		{name: "shorter than the scheme", value: "file"},
		{name: "a leading space", value: " file://atlas.hcl"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			rest, found := fileurl.Cut(test.value)

			c.Assert(found, qt.IsFalse)
			c.Assert(rest, qt.Equals, test.value)
			c.Assert(fileurl.Is(test.value), qt.IsFalse)
			c.Assert(fileurl.Trim(test.value), qt.Equals, test.value)
		})
	}
}
