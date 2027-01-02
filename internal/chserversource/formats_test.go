package chserversource_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/chserversource"
	"ptah.run/internal/sqlschema"
)

type reader func(context.Context, string) (schemamodel.Database, error)

func fromSQL(ctx context.Context, text string) (schemamodel.Database, error) {
	db, _, err := sqlschema.ReadWith(ctx, []byte(text), "clickhouse", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	return db, err
}

func fromHCL(ctx context.Context, text string) (schemamodel.Database, error) {
	db, err := atlashcl.ParseWithOptions(ctx, []byte(text), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	if db == nil {
		return schemamodel.Database{}, err
	}
	return *db, err
}

func fromYAML(ctx context.Context, text string) (schemamodel.Database, error) {
	db, err := yamlschema.Parse(ctx, builtintest.Runtime().YAML(), []byte(text))
	if db == nil {
		return schemamodel.Database{}, err
	}
	return *db, err
}

func fromGo(_ context.Context, directive string) (schemamodel.Database, error) {
	return goschema.ParseSource(builtintest.Annotations(), "models.go", "package models\n\n"+directive+"\ntype Access struct{}\n")
}

// formats are one declaration in the four formats.
type formats struct{ sql, hcl, yaml, directive string }

// each runs a subtest for every format with what it declares.
func (f formats) each(t *testing.T, name string, check func(*qt.C, schemamodel.Database)) {
	t.Helper()
	for _, format := range []struct {
		name, text string
		read       reader
	}{{"sql", f.sql, fromSQL}, {"hcl", f.hcl, fromHCL}, {"yaml", f.yaml, fromYAML}, {"go", f.directive, fromGo}} {
		t.Run(name+"/"+format.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := format.read(c.Context(), format.text)
			c.Assert(err, qt.IsNil)
			check(c, db)
		})
	}
}

func only(c *qt.C, db schemamodel.Database, ref objectidentity.ID) schemaext.Object {
	c.Helper()
	objects := must.Must(db.FeatureObjects.All())
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Ref, qt.Equals, ref)
	c.Assert(objects[0].Targets, qt.DeepEquals, []string{"clickhouse"})
	return objects[0]
}

// Every format declares the same profile, part by part, so a document says as
// much in one as in another.
func TestFormats_DeclareTheSameSettingsProfile(t *testing.T) {
	tests := []struct {
		name string
		formats
		want chprofile.Definition
	}{
		{
			name: "every part",
			formats: formats{
				sql: "CREATE SETTINGS PROFILE analyst SETTINGS INHERIT `default`, INHERIT 'base', max_memory_usage = 10000000000 MIN 1 MAX = '20G' READONLY, " +
					"log_comment = '007', allow_ddl = false WRITABLE TO reader, `a b`;",
				hcl: `role "reader" {}
settings_profile "analyst" {
  setting "max_memory_usage" {
    value       = 10000000000
    min         = 1
    max         = "20G"
    writability = CONST
  }
  setting "log_comment" {
    value = "007"
  }
  setting "allow_ddl" {
    value       = false
    writability = "WRITABLE"
  }
  inherit = ["default", "base"]
  to      = [role.reader, "a b"]
}`,
				yaml: `settings_profiles:
  analyst:
    inherit: [default, base]
    settings:
      max_memory_usage: {value: 10000000000, min: 1, max: 20G, writability: const}
      log_comment: "007"
      allow_ddl: {value: false, writability: WRITABLE}
    to: reader, "a b"
`,
				directive: "//ptah:schema:settingsprofile name=\"analyst\" settings=\"max_memory_usage = 10000000000 MIN 1 MAX '20G' CONST, log_comment = '007', allow_ddl = false WRITABLE\" inherit=\"`default`, base\" to=\"reader, `a b`\"",
			},
			want: chprofile.Definition{
				Inherit: []string{"default", "base"}, To: chschema.RoleSelection{Names: []string{"reader", "a b"}},
				Settings: []chprofile.Setting{
					{Name: "max_memory_usage", Value: "10000000000", Min: "1", Max: "'20G'", Writability: chprofile.Const},
					{Name: "log_comment", Value: "'007'"},
					{Name: "allow_ddl", Value: "false", Writability: chprofile.Writable},
				},
			},
		},
		{
			name: "everybody but one",
			formats: formats{
				sql:       "CREATE PROFILE analyst TO ALL EXCEPT admin",
				hcl:       "settings_profile \"analyst\" {\n  to_all_except = [\"admin\"]\n}",
				yaml:      "settings_profiles:\n  first: {name: analyst, to: ALL EXCEPT admin}\n",
				directive: `//ptah:schema:settingsprofile name="analyst" to="ALL EXCEPT admin"`,
			},
			want: chprofile.Definition{To: chschema.RoleSelection{All: true, Except: []string{"admin"}}},
		},
		{
			name: "everybody",
			formats: formats{
				sql:       "CREATE SETTINGS PROFILE analyst SETTINGS NONE TO ALL",
				hcl:       "settings_profile \"analyst\" {\n  to_all = true\n}",
				yaml:      "settings_profiles:\n  analyst: {to: ALL}\n",
				directive: `//ptah:schema:settingsprofile name="analyst" to="ALL"`,
			},
			want: chprofile.Definition{To: chschema.RoleSelection{All: true}},
		},
	}
	for _, test := range tests {
		test.each(t, test.name, func(c *qt.C, db schemamodel.Database) {
			value := only(c, db, chprofile.Ref("analyst")).Value.(*chprofile.Desired)
			value.StructName = ""
			c.Assert(value.Equal(&chprofile.Desired{Definition: test.want}), qt.IsTrue, qt.Commentf("%+v", value))
		})
	}
}

// Every format declares the same collection, and each reads a reference to a
// variable and a value of its own alike.
func TestFormats_DeclareTheSameNamedCollection(t *testing.T) {
	test := formats{
		sql: "CREATE NAMED COLLECTION db AS host = 'h', port = 3306, password = $PTAH_SECRET_PW NOT OVERRIDABLE, user = 'u' OVERRIDABLE;",
		hcl: `variable "user" {
  type    = string
  default = "u"
}
named_collection "db" {
  item "host" {
    value = "h"
  }
  item "port" {
    value = 3306
  }
  item "password" {
    value       = "$PTAH_SECRET_PW"
    overridable = DENY
  }
  item "user" {
    value       = var.user
    overridable = ALLOW
  }
}`,
		yaml: `named_collections:
  db:
    items:
      host: h
      port: 3306
      password: {value: $PTAH_SECRET_PW, overridable: false}
      user: {value: u, overridable: true}
`,
		directive: `//ptah:schema:namedcollection name="db" items="host = 'h', port = 3306, password = $PTAH_SECRET_PW NOT OVERRIDABLE, user = 'u' OVERRIDABLE"`,
	}
	test.each(t, "every part", func(c *qt.C, db schemamodel.Database) {
		object := only(c, db, chcollection.Ref("db"))
		value := object.Value.(*chcollection.Desired)
		c.Assert(chcollection.FormatItems("db", value.Items), qt.Equals, "host = $PTAH_SECRET_COLLECTION_DB_HOST, port = $PTAH_SECRET_COLLECTION_DB_PORT, "+
			"password = $PTAH_SECRET_PW NOT OVERRIDABLE, user = $PTAH_SECRET_COLLECTION_DB_USER OVERRIDABLE")
		c.Assert(value.DeclaredSecrets(object.Ref), qt.DeepEquals, map[string]string{
			"PTAH_SECRET_COLLECTION_DB_HOST": "h", "PTAH_SECRET_COLLECTION_DB_PORT": "3306", "PTAH_SECRET_COLLECTION_DB_USER": "u",
		})
	})
}

// One CREATE SETTINGS PROFILE may name several profiles of one definition.
func TestSQL_SeveralProfiles(t *testing.T) {
	c := qt.New(t)
	db, err := fromSQL(c.Context(), "CREATE SETTINGS PROFILE a, 'b c' SETTINGS max_threads = 1")
	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureObjects.Has(chprofile.Ref("a")), qt.IsTrue)
	c.Assert(db.FeatureObjects.Has(chprofile.Ref("b c")), qt.IsTrue)
}

// An export holds no value, only the variable of each, and reads back as a
// declaration of the same object.
func TestExport_RoundTrip(t *testing.T) {
	tests := []struct {
		name, sql string
		ref       objectidentity.ID
	}{
		{name: "a settings profile", ref: chprofile.Ref("p"), sql: "CREATE SETTINGS PROFILE p SETTINGS INHERIT base, max_threads = 4 MIN 1 MAX 8 CONST, " +
			"log_comment = '007', allow_ddl = false, max_execution_time = 1.5 TO ALL EXCEPT admin, `a b`"},
		{name: "a settings profile for roles", ref: chprofile.Ref("p q"), sql: "CREATE SETTINGS PROFILE `p q` TO reader"},
		{name: "a settings profile for everybody", ref: chprofile.Ref("p"), sql: "CREATE SETTINGS PROFILE p TO ALL"},
		{name: "a named collection", ref: chcollection.Ref("db"), sql: "CREATE NAMED COLLECTION db AS `a b` = $PTAH_SECRET_COLLECTION_DB_A_B OVERRIDABLE, k = $PTAH_SECRET_K NOT OVERRIDABLE"},
	}
	runtime := builtintest.Runtime()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := fromSQL(c.Context(), test.sql)
			c.Assert(err, qt.IsNil)
			want := only(c, db, test.ref)

			document, err := atlashclrender.Render(&db, atlashclrender.Options{HCL: runtime.HCL(), Dialect: "clickhouse"})
			c.Assert(err, qt.IsNil)
			again, err := fromHCL(c.Context(), string(document.Data))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", string(document.Data)))
			c.Assert(only(c, again, test.ref).Value.Equal(want.Value), qt.IsTrue, qt.Commentf("%s", string(document.Data)))

			for _, extension := range []annotation.Extension{chserversource.ProfileAnnotations(), chserversource.CollectionAnnotations()} {
				encoded, err := extension.Encoder.EncodeAnnotations(c.Context(), annotation.EncodeRequest{
					Objects: must.Must(db.FeatureObjects.Select(func(ref objectidentity.ID) bool { return schemaext.Kind(ref.Kind) == extension.Kinds[0] }).All())})
				c.Assert(err, qt.IsNil)
				for _, directive := range encoded.Directives {
					attributes := make(map[string]string)
					for _, attribute := range directive.Attributes {
						attributes[attribute.Name] = attribute.Value
					}
					contributions, err := extension.Decode(annotation.Declaration{Directive: directive.Directive, Attributes: attributes})
					c.Assert(err, qt.IsNil)
					c.Assert(contributions[0].Object.Value.Equal(want.Value), qt.IsTrue, qt.Commentf("%v", attributes))
				}
			}
		})
	}
}

// A format refuses what it cannot carry out, by name.
func TestFormats_FailurePath(t *testing.T) {
	tests := []struct {
		name, text, want string
		read             reader
	}{
		{"a profile that may exist", "CREATE SETTINGS PROFILE IF NOT EXISTS p", ".*IF NOT EXISTS leaves an existing one as it is.*", fromSQL},
		{"a profile on a cluster", "CREATE SETTINGS PROFILE p ON CLUSTER c", ".*ON CLUSTER is not supported.*", fromSQL},
		{"a profile in a storage", "CREATE SETTINGS PROFILE p IN local_directory", ".*IN chooses the access storage.*", fromSQL},
		{"the current user", "CREATE SETTINGS PROFILE p TO CURRENT_USER", ".*CURRENT_USER stands for the user that runs the statement.*", fromSQL},
		{"a profile twice in a statement", "CREATE SETTINGS PROFILE p, p", `.*names "p" twice.*`, fromSQL},
		{"a profile for another engine", "settings_profiles:\n  p: {dialects: [nosuch]}\n", ".*nosuch.*", fromYAML},
		{"an unknown part of a setting", "settings_profiles:\n  p:\n    settings:\n      a: {valeu: 1}\n", ".*line 4: the setting a takes value, min, max and writability, not valeu.*", fromYAML},
		{"an inherited profile among the settings", "//ptah:schema:settingsprofile name=\"p\" settings=\"INHERIT a\"", ".*named by the attribute inherit.*", fromGo},
		{"two selections", "settings_profile \"p\" {\n  to     = [\"a\"]\n  to_all = true\n}", ".*takes one of to, to_all and to_all_except.*", fromHCL},
		{"a collection that may exist", "CREATE NAMED COLLECTION IF NOT EXISTS c AS a = 'hunter2'", ".*IF NOT EXISTS leaves an existing one as it is.*", fromSQL},
		{"a replaced collection", "CREATE OR REPLACE NAMED COLLECTION c AS a = 'hunter2'", "(?s).*", fromSQL},
		{"a value without quotes", "CREATE NAMED COLLECTION c AS a = hunter2", ".*expected a number, a string, true or false, found a word or a value.*", fromSQL},
		{"text after the values", "CREATE NAMED COLLECTION c AS a = 'hunter2' 'hunter2'", ".*unexpected text after the statement, found a word or a value.*", fromSQL},
		{"a reference in lower case", "named_collections:\n  c:\n    items: {a: $ptah_secret_a}\n", `.*refers to the variable \$ptah_secret_a; a reference is \$PTAH_SECRET_ in upper case.*`, fromYAML},
		{"a reference in braces", "named_collections:\n  c:\n    items: {a: '${PTAH_SECRET_A}'}\n", `.*refers to the variable \$\{PTAH_SECRET_A\}; a reference is .* such as \$PTAH_SECRET_A.*`, fromYAML},
		{"a reference in braces in HCL", "named_collection \"c\" {\n  item \"a\" {\n    value = \"$${PTAH_SECRET_A}\"\n  }\n}", `.*refers to the variable \$\{PTAH_SECRET_A\}; a reference is .*`, fromHCL},
		{"a reference in braces and quotes", "CREATE NAMED COLLECTION c AS a = '${PTAH_SECRET_A}'", `.*the key "a" would store the text \$\{PTAH_SECRET_A\} as its value; write \$PTAH_SECRET_A without quotes.*`, fromSQL},
		{"a reference in quotes", `//ptah:schema:namedcollection name="c" items="a = '$PTAH_SECRET_A'"`, `.*write \$PTAH_SECRET_A without quotes.*`, fromGo},
		{"a collection declared twice", "CREATE NAMED COLLECTION c AS a = 'hunter2';\nCREATE NAMED COLLECTION c AS a = 'hunter22';", `.*line 2, .*duplicate feature identity: conflicting definitions of ptah.run/chcollection/collection c.*`, fromSQL},
		{"a profile declared twice", "CREATE SETTINGS PROFILE p;\nCREATE SETTINGS PROFILE p SETTINGS max_threads = 1;", `.*conflicting definitions of ptah.run/chprofile/profile p.*`, fromSQL},
		{"a key without a value", "named_collections:\n  c:\n    items: {a: }\n", `.*the key "a" needs one value.*`, fromYAML},
		{"a value that is a list", "named_collections:\n  c:\n    items: {a: [hunter2]}\n", `.*the key "a" needs one value.*`, fromYAML},
		{"an item without a value", "named_collection \"c\" {\n  item \"a\" {\n    overridable = DENY\n  }\n}", `.*item "a" needs a value.*`, fromHCL},
		{"an unknown flag", "named_collection \"c\" {\n  item \"a\" {\n    value = \"hunter2\"\n    overridable = MAYBE\n  }\n}", ".*overridable of the key \"a\" is ALLOW or DENY.*", fromHCL},
		{"a directive without quotes", `//ptah:schema:namedcollection name="c" items="a = hunter2"`, ".*items: .*found a word or a value.*", fromGo},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := test.read(c.Context(), test.text)
			c.Assert(err, qt.ErrorMatches, "(?s)"+test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
		})
	}
}
