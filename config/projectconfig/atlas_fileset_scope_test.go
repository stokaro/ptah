package projectconfig_test

import (
	"io/fs"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

type blockedDirectoryFS struct {
	fs.FS
	blocked string
}

func (d blockedDirectoryFS) Open(name string) (fs.File, error) {
	if name == d.blocked {
		return nil, fs.ErrPermission
	}
	return d.FS.Open(name)
}

const scopedFileset = `env "dev" {
 src = fileset("schema/*/ddl/**/*.sql")
}`

func TestHCLProjectFilesetPrunes(t *testing.T) {
	for _, blocked := range []string{"pgdata", "schema/app/unrelated"} {
		t.Run(blocked, func(t *testing.T) {
			c := qt.New(t)
			tree := fstest.MapFS{
				"pgdata/a":                 {},
				"schema/app/unrelated/b":   {},
				"schema/app/ddl/one/a.sql": {},
			}
			cfg, err := projectconfig.ParseAtlasFSWithOptions([]byte(scopedFileset), "atlas.hcl", blockedDirectoryFS{tree, blocked}, projectconfig.AtlasLoadOptions{EnvName: "dev"})
			c.Assert(err, qt.IsNil)
			c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"schema/app/ddl/one/a.sql"})
		})
	}
}

func TestHCLProjectFilesetReportsNeededDirectory(t *testing.T) {
	c := qt.New(t)
	tree := fstest.MapFS{"schema/app/ddl/one/a.sql": {}}
	_, err := projectconfig.ParseAtlasFSWithOptions([]byte(scopedFileset), "atlas.hcl", blockedDirectoryFS{tree, "schema/app/ddl"}, projectconfig.AtlasLoadOptions{EnvName: "dev"})
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, fs.ErrPermission.Error())
}

func TestHCLProjectIgnoredBodyResolvesDeclaredInputs(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlasFSWithOptions([]byte(`variable "token" {
 type = string
 default = "value"
}
locals { l = var.token }
data "hcl_schema" "a" { path = "file://schema.hcl" }
cloud {
 token = var.token
 name = local.l
 src = data.hcl_schema.a.url
}
env "dev" { url = "sqlite://app.db" }`), "atlas.hcl", fstest.MapFS{"schema.hcl": {}}, projectconfig.AtlasLoadOptions{EnvName: "dev"})
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.IgnoredConstructs, qt.HasLen, 1)
	c.Assert(cfg.IgnoredConstructs[0].Name, qt.Equals, "cloud")
}
