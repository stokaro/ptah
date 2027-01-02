package yamlschema_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// A refused document is a [ptaherr.ParseError] with the position the reader
// knows. The error's own text stays the reader's sentence, and the ParseError
// states the position once.
func TestParse_RefusalsArePositioned(t *testing.T) {
	tests := []struct {
		name, document        string
		wantErr, wantParseErr string
		line, column, offset  int
	}{
		{
			name: "an unknown key of a table", document: "tables:\n  users:\n    colums: {a: b}\n",
			wantErr:      `parse YAML schema: line 3: unknown key "colums" of table "users"`,
			wantParseErr: `line 3, column 13: unknown key "colums" of table "users"`, line: 3, column: 13, offset: 29,
		},
		{
			name: "an unknown top-level key", document: "# é\ntabls: {}\n",
			wantErr:      `parse YAML schema: line 2: unknown key "tabls"`,
			wantParseErr: `line 2, column 1: unknown key "tabls"`, line: 2, column: 1, offset: 5,
		},
		{
			name: "an unknown key of a column", document: "tables:\n  users:\n    columns:\n      é: {type: int, bogus: 1}\n",
			wantErr:      `parse YAML schema: line 4: unknown key "bogus" of column "é" of table "users"`,
			wantParseErr: `line 4, column 29: unknown key "bogus" of column "é" of table "users"`, line: 4, column: 29, offset: 59,
		},
		{
			name: "a value of another kind", document: "tables:\n  users:\n    columns: 5\n",
			wantErr:      `parse YAML schema: expected mapping, got !!int`,
			wantParseErr: `line 3, column 14: expected mapping, got !!int`, line: 3, column: 14, offset: 30,
		},
		{
			name: "a null enum value", document: "enums:\n  e: [a, ~]\n",
			wantErr:      `parse YAML schema: line 2: an enum value cannot be null\. Quote it to declare a string`,
			wantParseErr: `line 2, column 10: an enum value cannot be null\. Quote it to declare a string`, line: 2, column: 10, offset: 16,
		},
		{
			name: "two spellings of one key", document: "tables:\n  users:\n    columns:\n      id: {type: int, default: 1, default_expr: 2}\n",
			wantErr:      `parse YAML schema: line 4: column "id" sets both default and default_expr\. Write one`,
			wantParseErr: `line 4, column 49: column "id" sets both default and default_expr\. Write one`, line: 4, column: 49, offset: 78,
		},
		{
			name: "invalid YAML", document: "tables: [\n",
			wantErr:      `parse YAML schema: yaml: line 1: did not find expected node content`,
			wantParseErr: `yaml: line 1: did not find expected node content`, line: 1,
		},
		{
			name: "a scalar that is a list", document: "tables:\n  users:\n    comment: [a]\n",
			wantErr:      `parse YAML schema: expected scalar, got !!seq`,
			wantParseErr: `line 3, column 14: expected scalar, got !!seq`, line: 3, column: 14, offset: 30,
		},
		{
			name: "a type the decoder refuses", document: "indexes:\n  i:\n    table: users\n    unique: maybe\n",
			wantErr:      "parse YAML schema: yaml: unmarshal errors:\n  line 4: cannot unmarshal !!str `maybe` into bool",
			wantParseErr: "yaml: unmarshal errors:\n  line 4: cannot unmarshal !!str `maybe` into bool", line: 4,
		},
		{
			name: "an object without what it needs", document: "indexes:\n  i: {table: users}\n",
			wantErr: `index "i" requires fields`, wantParseErr: `index "i" requires fields`,
		},
		{
			name: "two documents", document: "tables: {}\n---\ntables: {}\n",
			wantErr:      `parse YAML schema: multiple YAML documents are not supported`,
			wantParseErr: `parse YAML schema: multiple YAML documents are not supported`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(test.document))

			c.Assert(database, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal, qt.ErrorMatches, test.wantParseErr)
			c.Assert([]int{refusal.Line, refusal.Column, refusal.Offset}, qt.DeepEquals, []int{test.line, test.column, test.offset})
			c.Assert(refusal.File, qt.Equals, "")
		})
	}
}

func TestParseFile_NamesTheRefusedFile(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "schema.yaml")
	c.Assert(os.WriteFile(path, []byte("enums:\n  e: [~]\n"), 0o600), qt.IsNil)

	_, err := yamlschema.ParseFile(c.Context(), yamlext.None(), path)

	c.Assert(err, qt.ErrorMatches, `parse YAML schema: line 2: an enum value cannot be null\. Quote it to declare a string`)
	var refusal *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &refusal)
	c.Assert(refusal.File, qt.Equals, path)
	c.Assert(refusal.Error(), qt.Equals, path+":2:7: an enum value cannot be null. Quote it to declare a string")
}

// What the caller got wrong says nothing about the document.
func TestParse_CallerErrorsAreNoParseError(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name   string
		ctx    context.Context
		owners yamlext.Set
		wantIs error
	}{
		{name: "no owners selected", ctx: t.Context(), wantIs: yamlext.ErrUnselected},
		{name: "a canceled request", ctx: canceled, owners: yamlext.None(), wantIs: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := yamlschema.Parse(test.ctx, test.owners, []byte("tables: ["))

			c.Assert(err, qt.ErrorIs, test.wantIs)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.Not(qt.ErrorAs), &refusal)
		})
	}
}
