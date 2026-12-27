package goschema_test

import (
	"fmt"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
)

func TestParseSource_FieldAnnotationRequiresNamedField(t *testing.T) {
	for _, embedded := range []string{"Audit", "*Audit", "time.Time"} {
		t.Run(embedded, func(t *testing.T) {
			c := qt.New(t)
			source := fmt.Sprintf("package models\ntype Doc struct {\n//ptah:schema:field name=\"created_at\" type=\"TIMESTAMP\"\n%s\n}", embedded)
			_, err := goschema.ParseSource(noOwners, "docs.go", source)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
			c.Assert(err.Error(), qt.Contains, "docs.go:3:")
			c.Assert(err.Error(), qt.Contains, "//ptah:schema:field requires a named field")
		})
	}
}

func TestParseSource_EmbeddedModeAttributes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		attributes string
		attribute  string
		cause      error
	}{
		{"unknown mode", `mode="JSON"`, "mode", ptaherr.ErrInvalidAttributeValue},
		{"explicit empty mode", `mode=""`, "mode", ptaherr.ErrInvalidAttributeValue},
		{"missing field", `mode="relation" ref="audit(id)"`, "field", ptaherr.ErrMissingRequiredAttribute},
		{"missing ref", `mode="relation" field="audit_id"`, "ref", ptaherr.ErrMissingRequiredAttribute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			source := fmt.Sprintf("package models\ntype Doc struct {\n//ptah:embedded %s\nAudit\n}", tc.attributes)
			_, err := goschema.ParseSource(noOwners, "docs.go", source)
			c.Assert(err, qt.ErrorIs, tc.cause)
			var parseErr *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &parseErr)
			c.Check(parseErr.File, qt.Equals, "docs.go")
			c.Check(parseErr.Line, qt.Equals, 3)
			c.Check(parseErr.Directive, qt.Equals, "ptah:embedded")
			c.Check(parseErr.Attribute, qt.Equals, tc.attribute)
		})
	}
}

func TestParseSource_TableChecksKeepNestedCommas(t *testing.T) {
	c := qt.New(t)
	db := mustParseSource(c, "docs.go", `package models
//ptah:schema:table name="docs" checks="status IN ('new','done'),coalesce(a,b) > 0,x = 'it''s, fine',x = $tag$a,b$tag$"
type Doc struct{}
`)
	c.Assert(db.Tables[0].Checks, qt.DeepEquals, []string{
		"status IN ('new','done')", "coalesce(a,b) > 0", "x = 'it''s, fine'", "x = $tag$a,b$tag$",
	})
}

func TestParseSource_TableChecksRefusesUnbalancedExpressions(t *testing.T) {
	for _, checks := range []string{"coalesce(a,b > 0", "i > 0)", "status = 'new, i > 0", "status = $tag$new,"} {
		t.Run(checks, func(t *testing.T) {
			c := qt.New(t)
			source := fmt.Sprintf("package models\n//ptah:schema:table name=\"docs\" checks=%q\ntype Doc struct{}", checks)
			_, err := goschema.ParseSource(noOwners, "docs.go", source)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(err.Error(), qt.Contains, "docs.go:2:")
			c.Assert(err.Error(), qt.Contains, "checks")
		})
	}
}

func TestParseFS_AmbiguousInlineTypeNamesBothDeclarations(t *testing.T) {
	c := qt.New(t)
	files := fstest.MapFS{
		"a/docs.go": {Data: []byte(`package a
//ptah:schema:table name="docs"
type Doc struct {
	//ptah:embedded
	Audit
}
type Audit struct{}
`)},
		"b/audit.go": {Data: []byte("package b\ntype Audit struct{}\n")},
	}
	_, err := goschema.ParseFS(noOwners, files, ".")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Check(err.Error(), qt.Contains, "a/docs.go:4:")
	c.Check(err.Error(), qt.Contains, "a/docs.go:7:")
	c.Check(err.Error(), qt.Contains, "b/audit.go:2:")
}

func TestParseFS_RefusesDeadAnnotationsAndInvalidPrimaryKeys(t *testing.T) {
	for _, tc := range []struct {
		name        string
		declaration string
		helper      string
		location    string
		want        string
		cause       error
	}{
		{"orphan field beside managed data", "", `type Audit struct {
//ptah:schema:field name="code" type="TEXT"
Code string
}
//ptah:schema:data table="regions" key="code" file="regions.yaml"
type Region struct{}
`, "helper.go:3:", `column "code" on struct Audit has no table or embedding`, goschema.ErrUnhostedField},
		{"helper index", `//ptah:embedded
Audit`, `//ptah:schema:index name="ix" fields="code"
type Audit struct {
//ptah:schema:field name="code" type="TEXT"
Code string
}`, "helper.go:2:", `"ix" on inline helper struct Audit`, ptaherr.ErrMisplacedDirective},
		{"helper constraint", `//ptah:embedded
Audit`, `//ptah:schema:constraint name="uq" type="UNIQUE" columns="code"
type Audit struct {
//ptah:schema:field name="code" type="TEXT"
Code string
}`, "helper.go:2:", `"uq" on inline helper struct Audit`, ptaherr.ErrMisplacedDirective},
		{"nested prefixed helper check", `//ptah:embedded prefix="audit_"
Audit`, `type Audit struct {
//ptah:embedded
Details
}
type Details struct {
//ptah:schema:field name="code" type="TEXT" check="length(code) > 0"
Code string
}`, "helper.go:7:", `check on Details.code`, ptaherr.ErrInvalidAttributeValue},
		{"two inline primary keys", `//ptah:schema:field name="b" type="INTEGER" primary
B int
//ptah:schema:field name="c" type="INTEGER" primary
C int`, "", "docs.go:2:", `declare one primary_key`, ptaherr.ErrInvalidAttributeValue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			files := fstest.MapFS{
				"docs.go":   {Data: fmt.Appendf(nil, "package models\n//ptah:schema:table name=\"docs\"\ntype Doc struct {\n%s\n}", tc.declaration)},
				"helper.go": {Data: []byte("package models\n" + tc.helper)},
			}
			_, err := goschema.ParseFS(noOwners, files, ".")
			c.Assert(err, qt.ErrorIs, tc.cause)
			c.Check(err.Error(), qt.Contains, tc.want)
			c.Check(err.Error(), qt.Contains, tc.location)
		})
	}
}

func TestParseFS_TablePrimaryKeyColumnMustExistAndAgreeWithInlineFlag(t *testing.T) {
	for _, tc := range []struct{ name, key, want string }{
		{"unknown column", "missing", `names unknown column "missing"`},
		{"contradictory column flag", "version", `conflicts with primary=true on column "id"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			files := fstest.MapFS{"docs.go": {Data: fmt.Appendf(nil, `package models
//ptah:schema:table name="docs" primary_key=%q
type Doc struct {
//ptah:schema:field name="id" type="INTEGER" primary
ID int
//ptah:schema:field name="version" type="INTEGER"
Version int
}
`, tc.key)}}
			_, err := goschema.ParseFS(noOwners, files, ".")
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Check(err.Error(), qt.Contains, "docs.go:2:")
			c.Check(err.Error(), qt.Contains, tc.want)
		})
	}
}

func TestParseFS_InlineHelperKeepsUnprefixedCheck(t *testing.T) {
	c := qt.New(t)
	files := fstest.MapFS{
		"docs.go": {Data: []byte(`package models
//ptah:schema:table name="docs"
type Doc struct {
//ptah:embedded
Audit
}
`)},
		"audit.go": {Data: []byte(`package models
type Audit struct {
//ptah:schema:field name="code" type="TEXT" check="length(code) > 0"
Code string
}
`)},
	}
	db, err := goschema.ParseFS(noOwners, files, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Check(db.Fields[1].Name, qt.Equals, "code")
	c.Check(db.Fields[1].Check, qt.Equals, "length(code) > 0")
}
