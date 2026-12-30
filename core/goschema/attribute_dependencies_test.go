package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
)

func TestParseSource_AttributeDependencies_FailurePath(t *testing.T) {
	const table = `//ptah:schema:table name="t"
`
	const field = table + `type Row struct {
 //ptah:schema:field name="n" type="INTEGER" `
	const end = "\n N int\n}"
	const unique = table + `//ptah:schema:constraint type="UNIQUE" columns="n" `
	const row = "\ntype Row struct{ N int }"
	tests := []struct{ name, source, key, need string }{
		{"both defaults", field + `default="" default_expr="now()"` + end, "default_expr", "default"},
		{"platform defaults", field + `platform.postgres.default="0" platform.postgres.default_expr="now()"` + end, "platform.postgres.default_expr", "default"},
		{"field delete", field + `on_delete="CASCADE"` + end, "on_delete", "foreign"},
		{"field update", field + `on_update="CASCADE"` + end, "on_update", "foreign"},
		{"field foreign name", field + `foreign_key_name="fk"` + end, "foreign_key_name", "foreign"},
		{"field check name", field + `check_name="positive"` + end, "check_name", "check"},
		{"misplaced check", unique + `check="n > 0"` + row, "check", "CHECK"},
		{"misplaced reference", unique + `foreign_table="u"` + row, "foreign_table", "FOREIGN KEY"},
		{"misplaced action", unique + `on_update="CASCADE"` + row, "on_update", "FOREIGN KEY"},
		{"table key comment", `//ptah:schema:table name="t" primary_key_comment="id"` + row, "primary_key_comment", "primary_key"},
		{"dialect", field + `platform.postgresq.type="TEXT"` + end, "platform.postgresq.type", "postgresq"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := goschema.ParseSource(builtintest.Runtime().Annotations(), "models.go", "package test\n"+test.source+"\n")
			var failure *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &failure)
			c.Assert(failure.File, qt.Equals, "models.go")
			c.Assert(failure.Line, qt.Not(qt.Equals), 0)
			c.Assert(failure.Attribute, qt.Equals, test.key)
			c.Assert(failure.Message, qt.Contains, test.need)
			c.Assert(failure.Message, qt.Contains, failure.Directive)
		})
	}
}

func TestParseSource_TableNeedsName_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := goschema.ParseSource(builtintest.Runtime().Annotations(), "rows.go", "package test\n//ptah:schema:table\ntype Row struct{}\n")
	var failure *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &failure)
	c.Assert(failure.File, qt.Equals, "rows.go")
	c.Assert(failure.Line, qt.Equals, 2)
	c.Assert(failure.Attribute, qt.Equals, "name")
	c.Assert(failure.Message, qt.Contains, "Row")
}
