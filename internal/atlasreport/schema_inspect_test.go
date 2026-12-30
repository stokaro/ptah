package atlasreport_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasreport"
)

func TestNormalizeSchemaInspectFormat_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		format string
		want   string
	}{
		{name: "default", format: "", want: "{{ $.MarshalHCL }}"},
		{name: "hcl", format: "hcl", want: "{{ $.MarshalHCL }}"},
		{name: "sql", format: "sql", want: "{{ sql . }}"},
		{name: "json", format: "json", want: "{{ json . }}"},
		{name: "custom", format: "{{ json . }}", want: "{{ json . }}"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasreport.NormalizeSchemaInspectFormat(test.format)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestRenderSchemaInspect_JSONTemplate(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ json . }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, `"schemas":[{"name":"main"`)
	c.Assert(output.Text, qt.Contains, `"tables":[{"name":"users"`)
	c.Assert(output.Text, qt.Contains, `"columns":[{"name":"id","type":"integer"`)
	c.Assert(output.Files, qt.HasLen, 0)
}

func TestValidateSchemaInspectTemplate_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := atlasreport.ValidateSchemaInspectTemplate(`{{ unknown . }}`)

	c.Assert(err, qt.ErrorMatches, `parse log format: .*function "unknown" not defined.*`)
}

func TestSchemaInspectTemplateFunctionsFindsOnlyCallableIdentifiers(t *testing.T) {
	c := qt.New(t)
	functions, err := atlasreport.SchemaInspectTemplateFunctions(
		`literal hcl {{ "split" }} {{ if sql . }}{{ write (hcl .) }}{{ end }}` +
			`{{ define "nested" }}{{ split (hcl .) }}{{ end }}{{ template "nested" . }}`,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(functions, qt.DeepEquals, []string{"hcl", "split", "sql", "write"})
}

func TestRenderSchemaInspect_SQLTemplateRemainsStringCompatible(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ len (sql .) }}:{{ printf "%s" (sql .) }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "CREATE TABLE")
}

func TestRenderSchemaInspect_SQLTemplateJSONUsesStringValue(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ json (sql .) }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, `CREATE TABLE`)
	c.Assert(output.Text, qt.Not(qt.Contains), `"Format"`)
}

func TestRenderSchemaInspect_SQLSplitRendersTxtar(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- main.sql --")
	c.Assert(output.Text, qt.Contains, "-- tables/users.sql --")
	c.Assert(output.Text, qt.Contains, "-- atlas:import ./tables/users.sql")
	c.Assert(output.Text, qt.Contains, "CREATE TABLE")
}

func TestRenderSchemaInspect_SQLSplitObjectModeIsExplicit(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split "object" }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- main.sql --")
	c.Assert(output.Text, qt.Contains, "-- tables/users.sql --")
}

func TestRenderSchemaInspect_SQLSplitClassifiesPostgreSQLObjects(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	format := `{{ "CREATE MATERIALIZED VIEW user_stats AS SELECT 1; CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_users_email ON users (email);" | split }}`

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- materialized_views/user_stats.sql --")
	c.Assert(output.Text, qt.Contains, "-- indexes/idx_users_email.sql --")
}

func TestRenderSchemaInspect_SQLSplitTypeModeGroupsByObjectType(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	format := `{{ "CREATE TABLE users (id int); CREATE TABLE posts (id int); CREATE INDEX idx ON users (id);" | split "type" }}`

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- tables.sql --")
	c.Assert(output.Text, qt.Contains, "-- indexes.sql --")
	c.Assert(output.Text, qt.Not(qt.Contains), "-- main.sql --")
	c.Assert(output.Text, qt.Not(qt.Contains), "tables/users.sql")
	c.Assert(output.Text, qt.Contains, "CREATE TABLE users (id int);\n\nCREATE TABLE posts (id int);")
}

func TestRenderSchemaInspect_SQLSplitSchemaModeGroupsBySchema(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	format := `{{ "CREATE TABLE public.users (id int); CREATE TABLE audit.log (id int); CREATE TABLE sessions (id int);" | split "schema" }}`

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- public.sql --")
	c.Assert(output.Text, qt.Contains, "-- audit.sql --")
	// Unqualified objects belong to the report's default schema ("main" for
	// the sample SQLite report).
	c.Assert(output.Text, qt.Contains, "-- main.sql --")
	c.Assert(output.Text, qt.Contains, "CREATE TABLE sessions (id int);")
}

func TestRenderSchemaInspect_SQLSplitRejectsDuplicatePaths(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	format := `{{ "CREATE TABLE users (id int); CREATE TABLE users (id int);" | split }}`

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.ErrorMatches, `template: format:.*split generated duplicate output path "tables/users.sql"`)
	c.Assert(output.Text, qt.Equals, "")
}

func TestRenderSchemaInspect_HCLSplitRendersTxtar(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ hcl . | split }}`, report)

	c.Assert(err, qt.IsNil)
	// The file name carries the schema because the table declares one. That
	// declaration is not cosmetic: without it the rendered HCL is invalid and
	// the pinned Atlas community binary refuses the whole document
	// (stokaro/ptah#1234). Qualifying the name is also what keeps two tables of
	// the same name in different schemas from colliding on one path, which
	// validateUniqueSchemaInspectArchivePaths would otherwise reject.
	c.Assert(output.Text, qt.Contains, "-- schemas/main.hcl --")
	c.Assert(output.Text, qt.Contains, "-- tables/main_users.hcl --")
	c.Assert(output.Text, qt.Contains, `table "users"`)
	c.Assert(output.Text, qt.Contains, `comment = "keeps { braces } in strings"`)
}

func TestRenderSchemaInspect_HCLSplitTypeModeGroupsByObjectType(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ hcl . | split "type" ".sqlite.hcl" }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- tables.sqlite.hcl --")
	c.Assert(output.Text, qt.Contains, `table "users"`)
	c.Assert(output.Text, qt.Not(qt.Contains), "-- tables/")
}

func TestRenderSchemaInspect_HCLSplitSchemaModeGroupsBySchema(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	hcl := `schema "public" {}
schema "audit" {}
table "users" {
  schema = schema.public
}
table "log" {
  schema = schema.audit
}
`
	format := fmt.Sprintf(`{{ %q | split "schema" ".my.hcl" }}`, hcl)

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- public.my.hcl --")
	c.Assert(output.Text, qt.Contains, "-- audit.my.hcl --")
	c.Assert(output.Text, qt.Contains, "schema \"public\" {}\n\ntable \"users\"")
}

func TestRenderSchemaInspect_HCLSplitKeepsSchemaQualifiedTablesDistinct(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	hcl := `schema "public" {}
schema "audit" {}
table "users" {
  schema = schema.public
}
table "users" {
  schema = schema.audit
}
`
	format := fmt.Sprintf(`{{ %q | split }}`, hcl)

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Contains, "-- tables/public_users.hcl --")
	c.Assert(output.Text, qt.Contains, "-- tables/audit_users.hcl --")
}

func TestRenderSchemaInspect_SplitRejectsUnsupportedMode(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split "table" }}`, report)

	c.Assert(err, qt.ErrorMatches, `template: format:.*unsupported split mode "table": supported modes are object, schema, and type`)
	c.Assert(output.Text, qt.Equals, "")
}

func TestRenderSchemaInspect_SplitRejectsUnsafeExtension(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	tests := []struct {
		name      string
		extension string
		wantErr   string
	}{
		{name: "no leading dot", extension: "hcl", wantErr: `.*split extension "hcl" must start with a dot.*`},
		{name: "path separator", extension: "./../x", wantErr: `.*split extension "\./\.\./x" must not contain path separators.*`},
		{name: "dot only", extension: ".", wantErr: `.*split extension "\." must start with a dot followed by a file suffix.*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			format := fmt.Sprintf(`{{ sql . | split "type" %q }}`, test.extension)

			output, err := atlasreport.RenderSchemaInspect(format, report)

			c.Assert(err, qt.ErrorMatches, `template: format:`+test.wantErr)
			c.Assert(output.Text, qt.Equals, "")
		})
	}
}

// TestRenderSchemaInspect_WritePlansFilesWithoutTouchingFilesystem pins the
// purity contract: rendering a split|write template returns the planned files
// and writes nothing itself.
func TestRenderSchemaInspect_WritePlansFilesWithoutTouchingFilesystem(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	outDir := filepath.Join(t.TempDir(), "schema")

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split | write `+strconv.Quote(outDir)+` }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Text, qt.Equals, "")
	c.Assert(output.Files, qt.HasLen, 2)
	c.Assert(output.Files[0].Dir, qt.Equals, outDir)
	c.Assert(output.Files[0].Path, qt.Equals, "main.sql")
	c.Assert(output.Files[0].Data, qt.Contains, "-- atlas:import ./tables/users.sql")
	c.Assert(output.Files[1].Path, qt.Equals, "tables/users.sql")
	c.Assert(output.Files[1].Data, qt.Contains, "CREATE TABLE")
	_, statErr := os.Stat(outDir)
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestRenderSchemaInspect_WriteDefaultsToCurrentDirectory(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split | write }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Files, qt.Not(qt.HasLen), 0)
	c.Assert(output.Files[0].Dir, qt.Equals, ".")
}

func TestRenderSchemaInspect_SplitRejectsNonSchemaOutput(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)

	tests := []struct {
		name   string
		format string
	}{
		{name: "report value", format: `{{ split . }}`},
		{name: "json text", format: `{{ json . | split }}`},
		{name: "mermaid text", format: `{{ mermaid . | split }}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			output, err := atlasreport.RenderSchemaInspect(test.format, report)

			c.Assert(err, qt.ErrorMatches, `template: format:.*split requires hcl or sql schema output`)
			c.Assert(output.Text, qt.Equals, "")
		})
	}
}

// TestRenderSchemaInspect_JSONColumnTypeMatchesThePinnedBinary pins the type
// spelling the Atlas-compatible JSON inspect surface prints per column class.
//
// Every want below was measured on PostgreSQL 17.10 by running
// `schema inspect --format '{{ json . }}'` on the pinned community binary
// v1.3.0 and on ptah-compat against the same database. The domain rows are
// where the two disagreed: information_schema reports a domain column's BASE
// type in data_type, so Ptah printed "integer" for a column of `positive` and
// dropped the domain's CHECK with it, while the binary printed the domain.
//
// The array row is why this reads DomainName rather than FormattedType, which
// an array column fills too. There the binary prints the bare category "ARRAY"
// and Ptah already agreed; preferring FormattedType outright would print
// "character varying(100)[]" there and trade one disagreement for another.
// See stokaro/ptah#1242.
func TestRenderSchemaInspect_JSONColumnTypeMatchesThePinnedBinary(t *testing.T) {
	tests := []struct {
		name   string
		column catalog.Column
		want   string
	}{
		{
			name: "domain column names the domain",
			column: catalog.Column{
				Name: "qty", DataType: "integer", UDTName: "int4",
				FormattedType: "positive", DomainName: "positive", IsNullable: "NO",
			},
			want: `{"name":"qty","type":"positive"}`,
		},
		{
			name: "domain outside the search path keeps its qualifier",
			column: catalog.Column{
				Name: "qty", DataType: "integer", UDTName: "int4",
				FormattedType: "doms.positive", DomainName: "positive", IsNullable: "NO",
			},
			want: `{"name":"qty","type":"doms.positive"}`,
		},
		{
			name: "array column stays the bare category",
			column: catalog.Column{
				Name: "tags", DataType: "ARRAY", UDTName: "_varchar",
				FormattedType: "character varying(100)[]", IsNullable: "NO",
			},
			want: `{"name":"tags","type":"ARRAY"}`,
		},
		{
			name:   "plain column is untouched",
			column: catalog.Column{Name: "id", DataType: "integer", IsNullable: "NO"},
			want:   `{"name":"id","type":"integer"}`,
		},
		{
			name: "a dialect that reports its own full spelling keeps it",
			column: catalog.Column{
				Name: "mood", DataType: "enum", ColumnType: "enum('sad','ok')", IsNullable: "NO",
			},
			want: `{"name":"mood","type":"enum('sad','ok')"}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report := newInspectReport(c,
				&schemamodel.Database{},
				&catalog.Database{
					Tables: []catalog.Table{{
						Name:    "t",
						Schema:  "public",
						Columns: []catalog.Column{test.column},
					}},
				},
				catalog.ServerInfo{Dialect: "postgres", Schema: "public"},
				nil,
				// The run did not choose its own scope, so the SQL format would
				// leave the schema row out. This case renders JSON, which
				// describes it either way; the zero-value option is the
				// connected-schema one the fixture represents.
				atlasreport.SchemaInspectReportOptions{},
			)

			output, err := atlasreport.RenderSchemaInspect(`{{ json . }}`, report)

			c.Assert(err, qt.IsNil)
			c.Assert(output.Text, qt.Contains, test.want)
		})
	}
}

func sampleSchemaInspectReport(c *qt.C) *atlasreport.SchemaInspectReport {
	return newInspectReport(c,
		&schemamodel.Database{
			Tables: []schemamodel.Table{
				{StructName: "User", Name: "users", Comment: "keeps { braces } in strings"},
			},
			Fields: []schemamodel.Field{
				{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
				{StructName: "User", Name: "email", Type: "TEXT"},
			},
		},
		&catalog.Database{
			Tables: []catalog.Table{
				{
					Name:   "users",
					Schema: "main",
					Columns: []catalog.Column{
						{Name: "id", DataType: "integer", IsNullable: "NO"},
					},
				},
			},
		},
		catalog.ServerInfo{Dialect: "sqlite", Schema: "main"},
		nil,
		atlasreport.SchemaInspectReportOptions{DescribeSchemas: true},
	)
}

func TestRenderSchemaInspect_SQLSplitUsesTheRelationSchema(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	sql := `CREATE SCHEMA "app.data";
CREATE TABLE "app.data"."own table" (id int);
CREATE TABLE sessions (id int);
ALTER TABLE ONLY "app.data"."own table" ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES sessions (id);
ALTER TABLE "app.data"."own table" ENABLE ROW LEVEL SECURITY;
CREATE INDEX IF NOT EXISTS idx ON "app.data"."own table" (id);
CREATE POLICY pp ON "app.data"."own table" USING (true);
COMMENT ON COLUMN "app.data"."own table".id IS 'column';
COMMENT ON COLUMN sessions.id IS 'column';
`
	format := fmt.Sprintf(`{{ %q | split "schema" | write "out" }}`, sql)

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Files, qt.HasLen, 2)
	files := make(map[string]string)
	for _, file := range output.Files {
		files[filepath.Base(file.Path)] = file.Data
	}
	c.Assert(files["app_data.sql"], qt.Equals, strings.Join([]string{
		`CREATE SCHEMA "app.data";`,
		`CREATE TABLE "app.data"."own table" (id int);`,
		`ALTER TABLE ONLY "app.data"."own table" ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES sessions (id);`,
		`ALTER TABLE "app.data"."own table" ENABLE ROW LEVEL SECURITY;`,
		`CREATE INDEX IF NOT EXISTS idx ON "app.data"."own table" (id);`,
		`CREATE POLICY pp ON "app.data"."own table" USING (true);`,
		`COMMENT ON COLUMN "app.data"."own table".id IS 'column';`,
	}, "\n\n")+"\n")
	c.Assert(files["main.sql"], qt.Equals, "CREATE TABLE sessions (id int);\n\nCOMMENT ON COLUMN sessions.id IS 'column';\n")
}

func TestRenderSchemaInspect_HCLSplitKeepsADeclarationWithItsOwner(t *testing.T) {
	tests := []struct {
		mode, want string
	}{
		{mode: "schema", want: "app_data.hcl"},
		{mode: "type", want: "tables.hcl"},
	}
	for _, test := range tests {
		t.Run(test.mode, func(t *testing.T) {
			c := qt.New(t)
			report := sampleSchemaInspectReport(c)
			hcl := `schema "public" {}
schema "app.data" {}
table "user settings" {
  schema = schema["app.data"]
}
policy "access" {
  on = table["user settings"]
}
trigger "touch" {
  on = "\"app.data\".\"user settings\""
}
`
			format := fmt.Sprintf(`{{ %q | split %q | write "out" }}`, hcl, test.mode)
			output, err := atlasreport.RenderSchemaInspect(format, report)

			c.Assert(err, qt.IsNil)
			files := make(map[string]string)
			for _, file := range output.Files {
				files[filepath.Base(file.Path)] = file.Data
			}
			c.Assert(files[test.want], qt.Contains, "table \"user settings\"")
			c.Assert(files[test.want], qt.Contains, "policy \"access\"")
			c.Assert(files[test.want], qt.Contains, "trigger \"touch\"")
			c.Assert(files["public.hcl"], qt.Not(qt.Contains), "policy \"access\"")
			c.Assert(files["policies.hcl"], qt.Equals, "")
		})
	}
}

func TestRenderSchemaInspect_HCLSplitKeepsAReferencedTableQualified(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	hcl := `schema "foreign.schema" {}
schema "local" {}
table "parent" {
  schema = schema["foreign.schema"]
}
table "child" {
  schema = schema.local
  foreign_key "child_parent" {
    columns = [column.parent_id]
    ref_columns = [table.parent.column.id, table.parent.column.rev]
  }
}
`
	format := fmt.Sprintf(`{{ %q | split "schema" | write "out" }}`, hcl)

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	files := make(map[string]string)
	for _, file := range output.Files {
		files[filepath.Base(file.Path)] = file.Data
	}
	c.Assert(files["local.hcl"], qt.Contains, `ref_columns = [table["foreign.schema"].parent.column.id, table["foreign.schema"].parent.column.rev]`)
}

func TestRenderSchemaInspectSplitClaimsDistinctPortablePaths(t *testing.T) {
	tests := []struct {
		name, format string
		want         []string
	}{
		{
			name:   "quoted SQL names with case and space variants",
			format: `{{ "CREATE TABLE \"Users\" (id int); CREATE TABLE users (id int); CREATE TABLE \"order items\" (id int); CREATE TABLE \"order lines\" (id int);" | split }}`,
			want:   []string{"./tables/Users.sql", "./tables/users2.sql", "./tables/order_items.sql", "./tables/order_lines.sql"},
		},
		{
			name:   "HCL table labels that sanitize to the same spelling",
			format: `{{ "table \"a b\" {}\ntable \"a_b\" {}\n" | split }}`,
			want:   []string{"-- tables/a_b.hcl --", "-- tables/a_b2.hcl --"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			output, err := atlasreport.RenderSchemaInspect(test.format, sampleSchemaInspectReport(c))
			c.Assert(err, qt.IsNil)
			for _, name := range test.want {
				c.Assert(output.Text, qt.Contains, name)
			}
		})
	}
}

// A comment and an index name objects that earlier statements create. Sorting
// imports by path puts both before their targets.
func TestRenderSchemaInspect_SQLImportsKeepStatementOrder(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	const sql = "CREATE SCHEMA app; COMMENT ON SCHEMA app IS 'a schema'; CREATE TABLE app.t (id int); CREATE INDEX ix ON app.t (id);"

	output, err := atlasreport.RenderSchemaInspect(`{{ `+strconv.Quote(sql)+` | split | write "out" }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Files, qt.HasLen, 5)
	c.Assert(output.Files[0].Path, qt.Equals, "main.sql")
	c.Assert(output.Files[0].Data, qt.Equals, `-- atlas:import ./schemas/app.sql
-- atlas:import ./objects/0002.sql
-- atlas:import ./tables/app_t.sql
-- atlas:import ./indexes/ix.sql
`)
}

func TestRenderSchemaInspect_SQLTypeFilesKeepCommentsAndChangesWithTheirTargets(t *testing.T) {
	c := qt.New(t)
	report := sampleSchemaInspectReport(c)
	const sql = "CREATE SCHEMA app; COMMENT ON SCHEMA app IS 'a schema'; CREATE TABLE app.t (id int); " +
		"COMMENT ON COLUMN app.t.id IS 'identity'; ALTER TABLE app.t ADD PRIMARY KEY (id); " +
		"CREATE TYPE app.state AS ENUM ('ready'); COMMENT ON TYPE app.state IS 'a type';"

	output, err := atlasreport.RenderSchemaInspect(`{{ `+strconv.Quote(sql)+` | split "type" | write "out" }}`, report)

	c.Assert(err, qt.IsNil)
	files := make(map[string]string)
	for _, f := range output.Files {
		files[f.Path] = f.Data
	}
	c.Assert(files, qt.DeepEquals, map[string]string{
		"schemas.sql": "CREATE SCHEMA app;\n\nCOMMENT ON SCHEMA app IS 'a schema';\n",
		"tables.sql":  "CREATE TABLE app.t (id int);\n\nCOMMENT ON COLUMN app.t.id IS 'identity';\n\nALTER TABLE app.t ADD PRIMARY KEY (id);\n",
		"types.sql":   "CREATE TYPE app.state AS ENUM ('ready');\n\nCOMMENT ON TYPE app.state IS 'a type';\n",
	})
}

func TestRenderSchemaInspect_SplitKeepsDistinctOwnersAndOverloads(t *testing.T) {
	for _, test := range []struct {
		name, source, dir string
		count             int
	}{
		{"index owners", `CREATE INDEX idx ON t1.users (i); CREATE INDEX idx ON t2.users (i); CREATE INDEX idx ON t1.audit (i);`, "indexes", 3},
		{"overloads", `CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE FUNCTION f(a text) RETURNS int LANGUAGE sql AS 'SELECT 2';`, "functions", 2},
		{"policies", `policy "p" { on = table.a }
policy "p" { on = table.b }
`, "policies", 2},
		{"triggers", `trigger "touch" { on = table.a }
trigger "touch" { on = table.b }
`, "triggers", 2},
		{"qualified labels", `enum "t1" "st" {}
enum "t1" "k" {}
enum "t2" "st" {}
enum "t2" "k" {}
`, "enums", 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report := sampleSchemaInspectReport(c)
			format := fmt.Sprintf(`{{ %q | split }}`, test.source)
			got, err := atlasreport.RenderSchemaInspect(format, report)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Count(got.Text, "-- "+test.dir+"/"), qt.Equals, test.count, qt.Commentf("%s", got.Text))
			again, err := atlasreport.RenderSchemaInspect(format, report)
			c.Assert(err, qt.IsNil)
			c.Assert(again.Text, qt.Equals, got.Text)
		})
	}
}
