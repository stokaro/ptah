package mssqlstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/annotation"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlstorage"
)

// encodedStorage writes object as a Go annotation.
func encodedStorage(c *qt.C, object schemaext.Object) (annotation.EncodeResult, error) {
	c.Helper()
	return mssqlstorage.Annotations().Encoder.EncodeAnnotations(c.Context(), annotation.EncodeRequest{Objects: []schemaext.Object{object}})
}

func filegroupWith(files ...mssqlstorage.File) schemaext.Object {
	return mssqlstorage.DeclaredFilegroup(mssqlstorage.DesiredFilegroup{Name: "fg", Files: files})
}

func schemeOn(filegroups ...string) schemaext.Object {
	return mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "ps", Function: "pf", Filegroups: filegroups})
}

// TestEncodeAnnotations_HappyPath writes each kind of storage object and reads
// the directive back as the same object.
func TestEncodeAnnotations_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		object schemaext.Object
	}{
		{name: "a filegroup with no files", object: filegroupWith()},
		{name: "files with and without a path", object: filegroupWith(mssqlstorage.File{Name: "a"}, mssqlstorage.File{Name: "b c", Path: `D:\data\b.ndf`})},
		{name: "a path with an equals sign", object: filegroupWith(mssqlstorage.File{Name: "f", Path: `D:\a=b\f.ndf`})},
		{name: "a path with two quotes and a comma between them", object: filegroupWith(mssqlstorage.File{Name: "f", Path: `D:\'a,b'\f.ndf`})},
		{name: "boundary values that hold a comma and a quote", object: mssqlstorage.DeclaredFunction(mssqlstorage.DesiredFunction{
			Name: "pf", Input: "nvarchar(10)", Range: "LEFT", Values: []string{"N'a,b'", "N'it''s'"}})},
		{name: "a scheme on two filegroups", object: schemeOn("a b", "PRIMARY")},
		{name: "a scheme on one filegroup", object: schemeOn("fg")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := encodedStorage(c, test.object)

			c.Assert(err, qt.IsNil)
			c.Assert(encoded.Directives, qt.HasLen, 1)
			attributes := make(map[string]string)
			for _, attribute := range encoded.Directives[0].Attributes {
				attributes[attribute.Name] = attribute.Value
			}
			read := must.Must(mssqlstorage.Annotations().Decode(annotation.Declaration{Directive: encoded.Directives[0].Directive, Attributes: attributes}))
			c.Assert(read, qt.HasLen, 1)
			c.Assert(read[0].Object.Value, qt.DeepEquals, test.object.Value)
		})
	}
}

// TestEncodeAnnotations_WritesANameWithoutItsTrailingSpace writes the file `a `
// as `a`, which names the same file on SQL Server.
func TestEncodeAnnotations_WritesANameWithoutItsTrailingSpace(t *testing.T) {
	c := qt.New(t)

	encoded, err := encodedStorage(c, filegroupWith(mssqlstorage.File{Name: "a "}, mssqlstorage.File{Name: "b"}))

	c.Assert(err, qt.IsNil)
	c.Assert(encoded.Directives, qt.HasLen, 1)
}

// TestEncodeAnnotations_FailurePath refuses an object whose names or paths the
// list syntax of its attribute reads as another list, and names it. Written,
// the first two rows declare other objects than the database holds without a
// message in either direction.
func TestEncodeAnnotations_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		object schemaext.Object
		want   string
	}{
		{name: "a filegroup name with a comma", object: schemeOn("a,b", "PRIMARY"),
			want: `.*a Go annotation cannot declare partition scheme "ps" on filegroups \["a,b" "PRIMARY"\]: its list reads back as another one.*`},
		{name: "a path with a comma", object: filegroupWith(mssqlstorage.File{Name: "f", Path: `D:\data,old\f.ndf`}),
			want: `.*a Go annotation cannot declare filegroup "fg" with files "f" D:\\data,old\\f\.ndf: its list reads back as another one.*`},
		{name: "a file name with an equals sign", object: filegroupWith(mssqlstorage.File{Name: "a=b", Path: `D:\f.ndf`}),
			want: `.*cannot declare filegroup "fg" with files "a=b" D:\\f\.ndf.*which is not absolute.*`},
		{name: "a path with a quote", object: filegroupWith(mssqlstorage.File{Name: "f", Path: `D:\it's\f.ndf`}),
			want: `.*cannot declare filegroup "fg" with files "f" D:\\it's\\f\.ndf.*has an unterminated quote.*`},
		{name: "a file name with a comma", object: filegroupWith(mssqlstorage.File{Name: "a,b"}), want: `.*cannot declare filegroup "fg" with files "a,b".*`},
		{name: "a file name that begins with a space", object: filegroupWith(mssqlstorage.File{Name: " a"}), want: `.*cannot declare filegroup "fg" with files " a".*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := encodedStorage(c, test.object)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(encoded.Directives, qt.HasLen, 0)
		})
	}
}
