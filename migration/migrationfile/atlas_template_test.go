package migrationfile_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrationfile"
)

func TestRenderAtlasTemplateSQL_PromptPlaceholdersStayLiteral(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "keyword prefixes", sql: "SELECT '{{ iframe }} {{ else_ }} {{ end_date }} {{ range_start }} {{ without }} {{ blockquote }} {{ define_x }} {{ template_id }}'"},
		{name: "quoted prompt", sql: "UPDATE prompts SET body = '{{DATE}}; {{ ... }}' WHERE id = 1;"},
		{name: "dollar quoted prompt", sql: "UPDATE prompts SET body = $prompt${{DATE}}; {{ ... }}$prompt$ WHERE id = 1;"},
		{name: "comment example", sql: "-- Example: {{ ... }}\nUPDATE prompts SET body = '{{DATE}}' WHERE id = 1;"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{"001_prompt.sql": {Data: []byte(tt.sql)}}
			got, rendered, err := migrationfile.RenderAtlasTemplateSQL(fsys, "001_prompt.sql", nil)
			c.Assert(err, qt.IsNil)
			c.Assert(rendered, qt.IsFalse)
			c.Assert(got, qt.Equals, tt.sql)
		})
	}
}

func TestRenderAtlasTemplateSQL_DotActionsStillRender(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		data any
		want string
	}{
		{name: "quoted field", sql: "SELECT '{{ .Env }}';", data: migrationfile.AtlasTemplateData{Env: "prod"}, want: "SELECT 'prod';"},
		{name: "dot", sql: "SELECT '{{ . }}';", data: "prod", want: "SELECT 'prod';"},
		{name: "compact dot", sql: "SELECT '{{.}}';", data: "prod", want: "SELECT 'prod';"},
		{name: "trimmed dot", sql: "SELECT '{{- . -}}';", data: "prod", want: "SELECT 'prod';"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{"001_prompt.sql": {Data: []byte(tt.sql)}}
			got, rendered, err := migrationfile.RenderAtlasTemplateSQL(fsys, "001_prompt.sql", tt.data)
			c.Assert(err, qt.IsNil)
			c.Assert(rendered, qt.IsTrue)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

func TestRenderAtlasTemplateSQL_LocalDefinitionsWin(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_a.sql": {Data: []byte(`{{define "cols"}}id int, a text{{end}}CREATE TABLE a ({{template "cols" .}});`)},
	}
	before, _, err := migrationfile.RenderAtlasTemplateSQL(fsys, "1_a.sql", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(before, qt.Equals, "CREATE TABLE a (id int, a text);")
	fsys["2_b.sql"] = &fstest.MapFile{Data: []byte(`{{define "cols"}}id int, b text{{end}}CREATE TABLE b ({{template "cols" .}});`)}
	after, _, err := migrationfile.RenderAtlasTemplateSQL(fsys, "1_a.sql", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(after, qt.Equals, before)
	second, _, err := migrationfile.RenderAtlasTemplateSQL(fsys, "2_b.sql", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(second, qt.Equals, "CREATE TABLE b (id int, b text);")
}

func TestRenderAtlasTemplateSQL_AmbiguousSharedDefinition(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_a.sql": {Data: []byte(`{{define "cols"}}a{{end}}`)},
		"2_b.sql": {Data: []byte(`{{define "cols"}}b{{end}}`)},
		"3_c.sql": {Data: []byte(`{{template "cols" .}}`)},
	}
	got, _, err := migrationfile.RenderAtlasTemplateSQL(fsys, "3_c.sql", nil)
	c.Assert(err, qt.ErrorMatches, ".*cols.*1_a.sql.*2_b.sql.*")
	c.Assert(got, qt.Equals, "")
}
