package goschema_test

import (
	"fmt"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
)

func TestParseFS_UnresolvedInlineEmbedding_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		typ  string
	}{
		{"missing local type", "Missing"},
		{"qualified type", "common.Audit"},
		{"pointer to qualified type", "*common.Audit"},
		{"instantiated type", "Audit[int]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			files := fstest.MapFS{"docs.go": {Data: fmt.Appendf(nil, `package models

//ptah:schema:table name="docs"
type Doc struct {
	//ptah:embedded mode="inline"
	%s
}
`, test.typ)}}
			_, err := goschema.ParseFS(noOwners, files, ".")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "docs.go:5:")
			c.Assert(err.Error(), qt.Contains, fmt.Sprintf("cannot resolve inline embedded type %q", test.typ))
		})
	}
}
