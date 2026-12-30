package atlashcl_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlashcl"
)

const nestedVariable = `
variable "targets" {
 type = list(object({ name = string, limits = tuple([int, map(set(number))]) }))
 default = [{ name = "dev", limits = [1, {size=[5]}] }]
 validation {
  condition = var.targets[0].limits[0] > 0
  error_message = "positive size required"
 }
 validation {
  condition = !empty(var.targets)
  error_message = "missing target"
 }
}
`

func TestNestedVariables(t *testing.T) {
	c := qt.New(t)
	db, err := atlashcl.Parse(t.Context(), []byte(nestedVariable+`
 locals {
  args = yamldecode(yamlmerge("x: {a: b, b: b}", "x: {a: c}"))
 }
 schema "x" {
  name = regexreplace(var.targets[0].name, regexpescape("e"),local.args.x.a)
 }`), "source.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas[0].Name, qt.Equals, "dcv")
	cfg, err := projectconfig.ParseAtlasFSWithOptions([]byte(nestedVariable+`
 variable "sizes" { type = list(number) }
 env "dev" {
  url = format("sqlite://%s%d",var.targets[0].name, var.sizes[0])
  src = [for file in glob("src/*.hcl"): "file://${file}"]
 }`), "atlas.hcl", fstest.MapFS{"src/a.hcl": {}, "src/sub/b.hcl": {}}, projectconfig.AtlasLoadOptions{EnvName: "dev", Vars: []string{"sizes=2"}})
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://dev2")
}

func TestVariableValidation(t *testing.T) {
	c := qt.New(t)
	const v = `
 variable "x" {
 type = int
 default = 1
 validation {
 condition = var.x > 1
 error_message = "choose a larger size"
 }
 }`
	_, err := atlashcl.Parse(t.Context(), []byte(v), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, ".*choose a larger size.*")
	_, err = projectconfig.ParseAtlas([]byte(v+`
env "dev" {}`), "atlas.hcl", "dev")
	c.Assert(err, qt.ErrorMatches, ".*choose a larger size.*")
}

func TestRepeatedPermission(t *testing.T) {
	c := qt.New(t)
	db, err := atlashcl.Parse(t.Context(), []byte(`table "t" {}
 table "u" {}
 role "app" {}
 permission {
  for_each = [table.t, table.u]
  for = each.value
  to = role.app
  privileges = ["SELECT"]
 }`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Grants, qt.HasLen, 2)
	c.Assert(db.Grants[0].OnTable, qt.Equals, "t")
	c.Assert(db.Grants[1].OnTable, qt.Equals, "u")
}
