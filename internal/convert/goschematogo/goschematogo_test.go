package goschematogo_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

func TestRenderSQLServerTinyIntRange(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Item", Name: "item"}},
		Fields: []schemamodel.Field{{StructName: "Item", Name: "amount", Type: "TINYINT"}},
	}
	files, err := goschematogo.Render(t.Context(), db, goschematogo.Options{
		Annotations: builtintest.Annotations(), PackageName: "models", Dialect: "sqlserver",
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	source := string(files[0].Data) + "\nvar _ = []Item{{Amount: 200}, {Amount: 255}}\n"
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "item.go", source, 0)
	c.Assert(err, qt.IsNil)
	_, err = new(types.Config).Check("models", fset, []*ast.File{file}, nil)
	c.Assert(err, qt.IsNil)
	c.Assert(source, qt.Contains, "Amount uint8")
}

func TestRenderMySQLColumnTypes(t *testing.T) {
	for _, tc := range []struct{ sql, goType string }{
		{"tinyint(1)", "int8"}, {"tinyint unsigned", "uint8"}, {"smallint unsigned", "uint16"},
		{"mediumint(8) unsigned", "uint32"}, {"int(11) zerofill", "uint32"}, {"bigint unsigned", "uint64"},
		{"BIGINT(20) UNSIGNED", "uint64"}, {"double unsigned", "float64"}, {"float unsigned", "float64"},
		{"tinyblob", "[]byte"}, {"blob", "[]byte"}, {"mediumblob", "[]byte"}, {"longblob", "[]byte"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Item", Name: "items"}},
				Fields: []schemamodel.Field{{StructName: "Item", Name: "amount", Type: tc.sql}},
			}
			files, err := goschematogo.Render(t.Context(), db, goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", Dialect: "mysql"})
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			c.Assert(string(files[0].Data), qt.Contains, "Amount "+tc.goType)
		})
	}
}

func TestRenderPerTableFilesRoundTripThroughParser(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "OrderItem",
			Name:       "order_items",
			PrimaryKey: []string{"tenant_id", "order_id"},
			Comment:    "Imported order items",
		}},
		Fields: []schemamodel.Field{
			{
				StructName: "OrderItem",
				FieldName:  "TenantID",
				Name:       "tenant_id",
				Type:       "INTEGER",
				Nullable:   false,
				Primary:    true,
			},
			{
				StructName: "OrderItem",
				FieldName:  "OrderID",
				Name:       "order_id",
				Type:       "INTEGER",
			},
			{
				StructName: "OrderItem",
				FieldName:  "Status",
				Name:       "status",
				Type:       "status_type",
				Nullable:   false,
				Default:    "'active'",
			},
			{
				StructName:  "OrderItem",
				FieldName:   "CreatedAt",
				Name:        "created_at",
				Type:        "TIMESTAMPTZ",
				Nullable:    false,
				DefaultExpr: "now()",
			},
		},
		Enums: []schemamodel.Enum{{
			Name:   "status_type",
			Values: []string{"active", "inactive"},
		}},
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("pgcrypto"),
			pgextension.DesiredExtension{Schema: "extensions", IfNotExists: true, Version: "1.3"})))),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired)),
		Indexes: []schemamodel.Index{{
			StructName:     "OrderItem",
			Name:           "idx_order_items_status",
			Fields:         []string{"status"},
			IncludeColumns: []string{"created_at", "tenant_id"},
			Condition:      "status <> 'inactive'",
		}},
		Constraints: []schemamodel.Constraint{
			{
				StructName:     "OrderItem",
				Name:           "order_items_sku_unique",
				Type:           "UNIQUE",
				Table:          "order_items",
				Columns:        []string{"tenant_id", "status"},
				IncludeColumns: []string{"created_at"},
			},
			{
				StructName:     "OrderItem",
				Name:           "fk_order_items_orders",
				Type:           "FOREIGN KEY",
				Table:          "order_items",
				Columns:        []string{"tenant_id", "order_id"},
				ForeignTable:   "orders",
				ForeignColumns: []string{"tenant_id", "id"},
				OnDelete:       "CASCADE",
			},
		},
		Functions: []schemamodel.Function{{
			Name:       "touch_order_item",
			Returns:    "trigger",
			Language:   "plpgsql",
			Security:   "INVOKER",
			Volatility: "VOLATILE",
			Body:       "BEGIN RAISE NOTICE \"touch\";\nRETURN NEW; END;",
		}},
		Roles: []schemamodel.Role{{
			Name:    "app_user",
			Login:   true,
			Inherit: true,
		}},
		Grants: []schemamodel.Grant{{
			Role:       "app_user",
			Privileges: []string{"SELECT", "INSERT"},
			OnTable:    "order_items",
		}},
		RLSEnabledTables: []schemamodel.RLSEnabledTable{{
			StructName: "OrderItem",
			Table:      "order_items",
		}},
		RLSPolicies: []schemamodel.RLSPolicy{{
			StructName:      "OrderItem",
			Name:            "tenant_isolation",
			Table:           "order_items",
			PolicyFor:       "ALL",
			ToRoles:         "app_user",
			UsingExpression: "tenant_id = current_setting('app.tenant_id')::int",
		}},
	}

	files, err := goschematogo.Render(c.Context(), db, goschematogo.Options{
		Annotations:     builtintest.Annotations(),
		PackageName:     "models",
		AddJSONTags:     true,
		AddDBTags:       true,
		LowercaseFields: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(fileNames(files), qt.DeepEquals, []string{"enums.go", "schema_objects.go", "order_items.go"})

	dir := t.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	orderItemSource := mustReadFile(c, filepath.Join(dir, "order_items.go"))
	c.Assert(orderItemSource, qt.Contains, "tenantID int")
	c.Assert(orderItemSource, qt.Contains, "`db:\"tenant_id\" json:\"tenant_id\"`")
	c.Assert(orderItemSource, qt.Contains, "createdAt time.Time")
	c.Assert(orderItemSource, qt.Contains, `"time"`)

	parsed, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Enums, qt.DeepEquals, db.Enums)
	c.Assert(parsedExtensions(c, parsed), qt.DeepEquals, map[string]pgextension.DesiredExtension{
		"pgcrypto": {Schema: "extensions", IfNotExists: true, Version: "1.3"},
	})
	c.Assert(parsed.Tables, qt.HasLen, 1)
	c.Assert(parsed.Tables[0].Name, qt.Equals, "order_items")
	c.Assert(parsed.Tables[0].PrimaryKey, qt.DeepEquals, []string{"tenant_id", "order_id"})
	c.Assert(parsed.Fields, qt.HasLen, 4)
	c.Assert(parsed.Indexes, qt.HasLen, 1)
	c.Assert(parsed.Indexes[0].Condition, qt.Equals, "status <> 'inactive'")
	c.Assert(parsed.Indexes[0].IncludeColumns, qt.DeepEquals, []string{"created_at", "tenant_id"})
	c.Assert(parsed.Constraints, qt.DeepEquals, db.Constraints)
	c.Assert(parsed.Functions, qt.HasLen, 1)
	c.Assert(parsed.Functions[0].Body, qt.Equals, "BEGIN RAISE NOTICE \"touch\";\nRETURN NEW; END;")
	c.Assert(parsed.Roles, qt.HasLen, 1)
	c.Assert(parsed.Roles[0].Name, qt.Equals, "app_user")
	c.Assert(parsed.Roles[0].Login, qt.IsTrue)
	c.Assert(parsed.Roles[0].Inherit, qt.IsTrue)
	c.Assert(parsed.Grants, qt.HasLen, 1)
	c.Assert(parsed.Grants[0].Role, qt.Equals, "app_user")
	c.Assert(parsed.Grants[0].Privileges, qt.DeepEquals, []string{"SELECT", "INSERT"})
	c.Assert(parsed.Grants[0].OnTable, qt.Equals, "order_items")
	// Row-level security reads back as the PostgreSQL row-security owner's,
	// and the extension as the extension owner's.
	c.Assert(parsed.FeatureObjects.Refs(), qt.HasLen, 2)
	c.Assert(slices.ContainsFunc(parsed.Tables, func(table schemamodel.Table) bool {
		return slices.Contains(table.Facets.Kinds(), pgpolicy.TableStateKind)
	}), qt.IsTrue)
}

// TestRenderGrantsRoundTripThroughParser compares the whole grant the parser
// read with the whole grant it reads back off the export, so an attribute the
// parser accepts and the exporter drops fails here whichever attribute it is.
func TestRenderGrantsRoundTripThroughParser(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
	}{
		{
			name:       "sequence target",
			annotation: `//ptah:schema:grant role="app_user" privilege="USAGE,SELECT" on_sequence="app.order_seq" with_option="true" comment="Sequence usage"`,
		},
		{
			name:       "table target",
			annotation: `//ptah:schema:grant role="app_user" privilege="SELECT" on_table="orders" comment="Read orders"`,
		},
		{
			name:       "schema target",
			annotation: `//ptah:schema:grant role="app_user" privilege="USAGE" on_schema="app"`,
		},
		{
			name:       "database target",
			annotation: `//ptah:schema:grant role="app" privilege="CONNECT" on_database="true"`,
		},
		{
			name:       "topic target",
			annotation: `//ptah:schema:grant role="app" privilege="SELECT ROW" on_topic="app.events"`,
		},
		{
			name:       "coordination node target",
			annotation: `//ptah:schema:grant role="app" privilege="SELECT ROW" on_coordination_node="app.locks"`,
		},
		{
			name:       "secret target",
			annotation: `//ptah:schema:grant role="app" privilege="SELECT ROW" on_secret="ext.pw"`,
		},
		{
			name:       "external data source target",
			annotation: `//ptah:schema:grant role="app" privilege="SELECT ROW" on_external_data_source="ext.bucket"`,
		},
		{
			name:       "external table target",
			annotation: `//ptah:schema:grant role="app" privilege="SELECT ROW" on_external_table="ext.events"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sourceDir := t.TempDir()
			writeSource(
				c,
				filepath.Join(sourceDir, "schema.go"),
				"package models\n\n"+test.annotation+"\ntype PtahSchemaObjects struct{}\n",
			)
			before, err := goschema.ParseDir(builtintest.Annotations(), sourceDir)
			c.Assert(err, qt.IsNil)
			c.Assert(before.Grants, qt.HasLen, 1)

			after := renderAndParseGrants(c, t.TempDir(), before.Grants)

			c.Assert(after, qt.DeepEquals, before.Grants)
		})
	}
}

// TestRenderDefaultPrivilegesRoundTripThroughParser compares the whole
// declaration the parser read with the one it reads back off the export.
//
// The database rendered here declares nothing but default privileges, which is
// what drives the holder struct: an exporter that wrote the directive comments
// without a struct after them would produce a file that reparses as file-scope
// comments, and this family is struct-scoped, so the reparse would report
// nothing while every other check stayed green.
func TestRenderDefaultPrivilegesRoundTripThroughParser(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
	}{
		{
			name:       "plain privileges",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="SEQUENCES" grantee="app_reader" privileges="USAGE,SELECT"`,
		},
		{
			name:       "one privilege of two is grantable",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="TABLES" grantee="app_reader" privileges="SELECT,INSERT" grantable="INSERT" comment="Future tables"`,
		},
		{
			name:       "every privilege is grantable",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="FUNCTIONS" grantee="PUBLIC" privileges="EXECUTE" grantable="EXECUTE"`,
		},
		{
			name:       "scoped to one dialect",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="TYPES" grantee="app_reader" privileges="USAGE" dialects="postgres"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sourceDir := t.TempDir()
			writeSource(
				c,
				filepath.Join(sourceDir, "schema.go"),
				"package models\n\n"+test.annotation+"\ntype PtahSchemaObjects struct{}\n",
			)
			before, err := goschema.ParseDir(builtintest.Annotations(), sourceDir)
			c.Assert(err, qt.IsNil)
			c.Assert(before.FeatureObjects.Len(), qt.Equals, 1)

			after := renderAndParseDefaultPrivileges(c, t.TempDir(), before.FeatureObjects)

			c.Assert(must.Must(after.All()), qt.DeepEquals, must.Must(before.FeatureObjects.All()))
		})
	}
}

func TestRenderOrdersGrantsByTarget(t *testing.T) {
	c := qt.New(t)
	// The struct name is the one the exporter attaches global annotations to,
	// so the grants the parser reports back carry it too.
	first := schemamodel.Grant{
		StructName: "PtahSchemaObjects",
		Role:       "app_user",
		Privileges: []string{"USAGE"},
		OnSequence: "a_seq",
	}
	second := schemamodel.Grant{
		StructName: "PtahSchemaObjects",
		Role:       "app_user",
		Privileges: []string{"SELECT"},
		OnSequence: "b_seq",
	}

	forward := renderAndParseGrants(c, t.TempDir(), []schemamodel.Grant{first, second})
	reverse := renderAndParseGrants(c, t.TempDir(), []schemamodel.Grant{second, first})

	c.Assert(forward, qt.DeepEquals, []schemamodel.Grant{first, second})
	c.Assert(reverse, qt.DeepEquals, []schemamodel.Grant{first, second})
}

// TestRenderOrdersGrantsByRoutineKind pins one export order for grants on a
// function and a procedure of one name, which MySQL keeps as two routines:
// a sort key without the kind ties them, and the order then follows the input.
func TestRenderOrdersGrantsByRoutineKind(t *testing.T) {
	c := qt.New(t)
	function := schemamodel.Grant{
		StructName:  "PtahSchemaObjects",
		Role:        "app_user",
		Privileges:  []string{"EXECUTE"},
		OnRoutine:   "x",
		RoutineKind: "FUNCTION",
	}
	procedure := function
	procedure.RoutineKind = "PROCEDURE"

	forward := renderAndParseGrants(c, t.TempDir(), []schemamodel.Grant{function, procedure})
	reverse := renderAndParseGrants(c, t.TempDir(), []schemamodel.Grant{procedure, function})

	c.Assert(forward, qt.DeepEquals, []schemamodel.Grant{function, procedure})
	c.Assert(reverse, qt.DeepEquals, []schemamodel.Grant{function, procedure})
}

// TestRenderOrdersDefaultPrivilegesDeterministically feeds the same
// declarations in both orders and asserts one output.
//
// The exporter orders owner identities and combines their privilege lists.
func TestRenderOrdersDefaultPrivilegesDeterministically(t *testing.T) {
	c := qt.New(t)
	tables := defaultPrivilegeExportObject("TABLES", []pgdefaultprivilege.Grant{{Privilege: "SELECT"}, {Privilege: "INSERT"}})
	sequences := defaultPrivilegeExportObject("SEQUENCES", []pgdefaultprivilege.Grant{{Privilege: "USAGE"}})
	forward := renderDefaultPrivilegeSource(c, must.Must(schemaext.NewObjects(tables, sequences)))
	reverse := renderDefaultPrivilegeSource(c, must.Must(schemaext.NewObjects(sequences, tables)))
	c.Assert(forward, qt.Equals, reverse)
	c.Assert(defaultPrivilegeAnnotationLines(forward), qt.DeepEquals, []string{
		`//ptah:schema:defaultprivilege for_role="app_owner" object_type="SEQUENCES" grantee="app_reader" schema="app" privileges="USAGE"`,
		`//ptah:schema:defaultprivilege for_role="app_owner" object_type="TABLES" grantee="app_reader" schema="app" privileges="INSERT,SELECT"`,
	})
}

func defaultPrivilegeExportObject(class string, grants []pgdefaultprivilege.Grant) schemaext.Object {
	ref := must.Must(pgdefaultprivilege.Ref(pgdefaultprivilege.Identity{Grantor: "app_owner", Schema: "app", ObjectType: class, Grantee: "app_reader"}, identifier.ForDialect("postgres")))
	return must.Must(pgdefaultprivilege.DesiredObject(ref, pgdefaultprivilege.Desired{Privileges: grants}))
}

func TestRenderSingleFileUsesOneSchemaFile(t *testing.T) {
	c := qt.New(t)

	files, err := goschematogo.Render(c.Context(), &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{
			StructName: "User",
			FieldName:  "ID",
			Name:       "id",
			Type:       "SERIAL",
			Nullable:   false,
			Primary:    true,
		}},
	}, goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true})

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	c.Assert(files[0].Name, qt.Equals, "schema.go")
	c.Assert(string(files[0].Data), qt.Contains, "type User struct")
}

func TestRenderRejectsUnrepresentableIndexIncludeColumns(t *testing.T) {
	tests := []struct {
		name   string
		column string
		err    string
	}{
		{
			name:   "empty",
			column: "",
			err:    `index "idx_accounts_email" INCLUDE column 2 is empty and cannot be represented in a Go annotation`,
		},
		{
			name:   "leading whitespace",
			column: " display_name",
			err:    `index "idx_accounts_email" INCLUDE column 2 " display_name" cannot be represented in a Go annotation: leading or trailing whitespace is not allowed`,
		},
		{
			name:   "trailing whitespace",
			column: "display_name ",
			err:    `index "idx_accounts_email" INCLUDE column 2 "display_name " cannot be represented in a Go annotation: leading or trailing whitespace is not allowed`,
		},
		{
			name:   "comma",
			column: "display,name",
			err:    `index "idx_accounts_email" INCLUDE column 2 "display,name" cannot be represented in a Go annotation: commas delimit column names`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{Indexes: []schemamodel.Index{{
				Name:           "idx_accounts_email",
				IncludeColumns: []string{"created_at", test.column},
			}}}

			files, err := goschematogo.Render(c.Context(), database, goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})

			c.Assert(files, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.err)
		})
	}
}

func TestRenderAcceptsRepresentableIndexIncludeColumns(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Account", Name: "accounts"}},
		Indexes: []schemamodel.Index{{
			StructName:     "Account",
			Name:           "idx_accounts_email",
			Fields:         []string{"email"},
			IncludeColumns: []string{"display_name", "created_at"},
		}},
	}

	files, err := goschematogo.Render(c.Context(), database, goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	c.Assert(
		string(files[0].Data),
		qt.Contains,
		`include="display_name,created_at"`,
	)
}

func TestRenderPerTableFileNamesIncludeSchema(t *testing.T) {
	c := qt.New(t)

	files, err := goschematogo.Render(c.Context(), &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "BillingUser", Schema: "billing", Name: "users"},
			{StructName: "AuthUser", Schema: "auth", Name: "users"},
		},
	}, goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models"})

	c.Assert(err, qt.IsNil)
	c.Assert(fileNames(files), qt.DeepEquals, []string{"auth_users.go", "billing_users.go"})
}

func TestRenderRejectsInvalidPackageName(t *testing.T) {
	c := qt.New(t)

	_, err := goschematogo.Render(c.Context(), &schemamodel.Database{}, goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "type"})

	c.Assert(err, qt.ErrorMatches, `invalid package name "type"`)
}

func TestWriteDirRejectsUnsafeFileNames(t *testing.T) {
	c := qt.New(t)

	err := goschematogo.WriteDir(t.TempDir(), []goschematogo.File{{
		Name: "../escape.go",
		Data: []byte("package models\n"),
	}})

	c.Assert(err, qt.ErrorMatches, `unsafe generated file name "\.\./escape\.go"`)
}

func writeSource(c *qt.C, path, source string) {
	c.Helper()
	c.Assert(os.WriteFile(path, []byte(source), 0o600), qt.IsNil)
}

// renderAndParseGrants renders grants as annotated Go source in dir and returns
// what the annotation parser reads back out of it.
func renderAndParseGrants(c *qt.C, dir string, grants []schemamodel.Grant) []schemamodel.Grant {
	c.Helper()
	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{Grants: grants},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	parsed, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)
	return parsed.Grants
}

func renderAndParseDefaultPrivileges(
	c *qt.C,
	dir string,
	privileges schemaext.Objects,
) schemaext.Objects {
	c.Helper()
	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{FeatureObjects: privileges},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	parsed, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)
	return parsed.FeatureObjects
}

func renderDefaultPrivilegeSource(c *qt.C, privileges schemaext.Objects) string {
	c.Helper()
	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{FeatureObjects: privileges},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	var source strings.Builder
	for _, file := range files {
		source.Write(file.Data)
	}
	return source.String()
}

func defaultPrivilegeAnnotationLines(source string) []string {
	var lines []string
	for line := range strings.SplitSeq(source, "\n") {
		if strings.HasPrefix(line, "//ptah:schema:defaultprivilege ") {
			lines = append(lines, line)
		}
	}
	return lines
}

func fileNames(files []goschematogo.File) []string {
	names := make([]string, 0, len(files))
	for _, file := range files {
		names = append(names, file.Name)
	}
	return names
}

func mustReadFile(c *qt.C, path string) string {
	c.Helper()
	data, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	return strings.TrimSpace(string(data))
}

// TestRenderRolesRoundTripThroughParser compares the roles the parser read
// with the roles it reads back off the export: a group, and a role's member_of
// list, which an exporter that dropped either would lose on the way back.
func TestRenderRolesRoundTripThroughParser(t *testing.T) {
	c := qt.New(t)
	sourceDir := t.TempDir()
	writeSource(c, filepath.Join(sourceDir, "schema.go"), "package models\n\n"+
		`//ptah:schema:role name="app" login="true" member_of="readers,DATA-READERS"`+"\n"+
		`//ptah:schema:role name="readers" group="true"`+"\n"+
		`//ptah:schema:revoke role="app" privilege="DROP" on_database="true"`+"\n"+
		"type PtahSchemaObjects struct{}\n")
	before, err := goschema.ParseDir(builtintest.Annotations(), sourceDir)
	c.Assert(err, qt.IsNil)
	c.Assert(before.Roles, qt.HasLen, 2)

	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{Roles: before.Roles, RevokedGrants: before.RevokedGrants},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	dir := t.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	after, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)

	c.Assert(after.Roles, qt.DeepEquals, before.Roles)
	c.Assert(after.RevokedGrants, qt.DeepEquals, before.RevokedGrants)
}

// parsedExtensions is the declaration of each extension a parsed source holds
// as the extension owner's objects, keyed by name.
func parsedExtensions(c *qt.C, db *schemamodel.Database) map[string]pgextension.DesiredExtension {
	c.Helper()
	extensions := make(map[string]pgextension.DesiredExtension)
	for _, name := range pgextension.Names(db.FeatureObjects) {
		object, _, err := db.FeatureObjects.Get(pgextension.Ref(name))
		c.Assert(err, qt.IsNil)
		extensions[name] = *object.Value.(*pgextension.DesiredExtension)
	}
	return extensions
}

// TestRenderRoleMembershipOptionsRoundTripThroughParser writes the options a
// membership states into member_of and reads them back, so an export that
// dropped an option would lose it on the way back.
func TestRenderRoleMembershipOptionsRoundTripThroughParser(t *testing.T) {
	c := qt.New(t)
	sourceDir := t.TempDir()
	writeSource(c, filepath.Join(sourceDir, "schema.go"), "package models\n\n"+
		`//ptah:schema:role name="app" login="true" member_of="readers(admin;inherit=false;set=true),writers"`+"\n"+
		`//ptah:schema:role name="readers"`+"\n"+
		"type PtahSchemaObjects struct{}\n")
	before, err := goschema.ParseDir(builtintest.Annotations(), sourceDir)
	c.Assert(err, qt.IsNil)
	c.Assert(before.Roles[0].MemberOptions, qt.HasLen, 1)

	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{Roles: before.Roles},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	dir := t.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	after, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)

	c.Assert(after.Roles, qt.DeepEquals, before.Roles)
}

// TestRenderStatedEmptyMemberOfRoundTripThroughParser writes member_of="" for a
// role that states it belongs to no role, so the export read back still owns
// the role's memberships, and writes no member_of for a role that states none.
func TestRenderStatedEmptyMemberOfRoundTripThroughParser(t *testing.T) {
	c := qt.New(t)
	sourceDir := t.TempDir()
	writeSource(c, filepath.Join(sourceDir, "schema.go"), "package models\n\n"+
		`//ptah:schema:role name="quiet"`+"\n"+
		`//ptah:schema:role name="vault" member_of=""`+"\n"+
		"type PtahSchemaObjects struct{}\n")
	before, err := goschema.ParseDir(builtintest.Annotations(), sourceDir)
	c.Assert(err, qt.IsNil)
	c.Assert(before.Roles[1].MemberOfStated, qt.IsTrue)

	files, err := goschematogo.Render(c.Context(),
		&schemamodel.Database{Roles: before.Roles},
		goschematogo.Options{Annotations: builtintest.Annotations(), PackageName: "models", SingleFile: true},
	)
	c.Assert(err, qt.IsNil)
	dir := t.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	after, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)

	c.Assert(after.Roles, qt.DeepEquals, before.Roles)
}

func TestRenderColumnNameWithBacktick(t *testing.T) {
	c := qt.New(t)
	const name = "tick`name"
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", StructName: "T"}},
		Fields: []schemamodel.Field{{Name: name, StructName: "T", FieldName: "Value", Type: "TEXT"}},
	}
	files, err := goschematogo.Render(c.Context(), db, goschematogo.Options{
		Annotations: builtintest.Annotations(), SingleFile: true, AddDBTags: true, AddJSONTags: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	f, err := parser.ParseFile(token.NewFileSet(), "models.go", files[0].Data, 0)
	c.Assert(err, qt.IsNil)
	tags := renderedFieldTags(f)
	c.Assert(tags, qt.HasLen, 1)
	tag := reflect.StructTag(tags[0])
	c.Assert(tag.Get("db"), qt.Equals, name)
	c.Assert(tag.Get("json"), qt.Equals, name)
}

func renderedFieldTags(f *ast.File) []string {
	var tags []string
	ast.Inspect(f, func(node ast.Node) bool {
		field, ok := node.(*ast.Field)
		if ok && field.Tag != nil {
			tags = append(tags, must.Must(strconv.Unquote(field.Tag.Value)))
		}
		return true
	})
	return tags
}

func TestLowercaseFieldsKeepsGoKeywordsInDirectives(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{Tables: []schemamodel.Table{{StructName: "Row", Name: "rows"}}}
	for keyword := token.BREAK; keyword <= token.VAR; keyword++ {
		name := keyword.String()
		db.Fields = append(db.Fields, schemamodel.Field{StructName: "Row", FieldName: name, Name: name, Type: "INTEGER"})
	}
	files, err := goschematogo.Render(c.Context(), db, goschematogo.Options{PackageName: "models", LowercaseFields: true, Annotations: builtintest.Annotations()})
	c.Assert(err, qt.IsNil)
	dir := c.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	parsed, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Fields, qt.HasLen, len(db.Fields))
	for i, field := range parsed.Fields {
		c.Assert(field.Name, qt.Equals, db.Fields[i].Name)
		c.Assert(field.FieldName, qt.Equals, field.Name+"Value")
	}
}
