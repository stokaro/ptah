package atlascompat_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/atlascompat"
	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/migrationfile"
)

func TestParseAtlasHCL(t *testing.T) {
	c := qt.New(t)
	db, err := atlascompat.ParseAtlasHCL(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Fields, qt.HasLen, 1)
}

// projectFileWithEnv is a genuine atlas.hcl: an env block and not one schema
// object. It is the exported-surface twin of the internal classification
// fixture, kept here because ParseAtlasHCL is public API and its refusal is part
// of the contract callers compile against.
const projectFileWithEnv = `env "local" {
  url = "sqlite://local.db"
  migration {
    dir = "file://migrations"
  }
}
`

// TestParseAtlasHCLRefusesProjectFile pins the refusal on the exported wrapper,
// not only on the internal parser. Without the change this returns a nil error
// and an EMPTY Database, so a red run prints that empty IR rather than a bare
// "wanted an error" -- the erasure itself is the failure message.
func TestParseAtlasHCLRefusesProjectFile(t *testing.T) {
	c := qt.New(t)

	db, err := atlascompat.ParseAtlasHCL(t.Context(), []byte(projectFileWithEnv), "atlas.hcl")

	c.Assert(err, qt.IsNotNil, qt.Commentf(
		"project file parsed as a schema: err=nil and the returned IR is %+v -- an empty desired state, which a diff cannot tell apart from a request to drop every table",
		db))
	c.Assert(db, qt.IsNil)
	c.Assert(err.Error(), qt.Contains, `cannot parse project file "atlas.hcl" as a schema file`)
	c.Assert(err.Error(), qt.Contains, `"env"`)
}

func TestParseSQL(t *testing.T) {
	c := qt.New(t)
	list, err := atlascompat.ParseSQL("CREATE TABLE users (id int PRIMARY KEY);", atlascompat.ParseSQLOptions{})

	c.Assert(err, qt.IsNil)
	c.Assert(list.Statements, qt.HasLen, 1)
	_, ok := list.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
}

func TestSchemaToAST(t *testing.T) {
	c := qt.New(t)
	list, err := atlascompat.SchemaToAST(t.Context(), must.Must(builtin.New()), schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{
			StructName: "User",
			FieldName:  "ID",
			Name:       "id",
			Type:       "INTEGER",
			Primary:    true,
		}},
	}, "sqlite", capability.ForDialect("sqlite"))

	c.Assert(err, qt.IsNil)
	c.Assert(list.Statements, qt.HasLen, 1)
	_, ok := list.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
}

func TestSchemaToAST_PropagatesIdentityRefusal(t *testing.T) {
	c := qt.New(t)
	list, err := atlascompat.SchemaToAST(t.Context(), must.Must(builtin.New()), schemamodel.Database{Tables: []schemamodel.Table{
		{StructName: "Bare", Name: "items"}, {StructName: "Qualified", Schema: "public", Name: "items"},
	}}, "postgres", capability.ForDialect("postgres"))
	c.Assert(err, qt.ErrorMatches, `table "items" is declared twice.*`)
	c.Assert(list, qt.IsNil)
}

func TestDBSchemaToGoSchema(t *testing.T) {
	c := qt.New(t)
	db, err := atlascompat.DBSchemaToGoSchema(t.Context(), &catalog.Database{
		Tables: []catalog.Table{{
			Name: "users",
			Columns: []catalog.Column{{
				Name:         "id",
				DataType:     "integer",
				IsNullable:   "NO",
				IsPrimaryKey: true,
			}},
		}},
	}, "sqlite", must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)

	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].Primary, qt.IsTrue)
}

func TestSumHelpers(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"20260721150000_init.sql": {
			Data: []byte("CREATE TABLE users (id int);\n"),
		},
	}
	sum, err := atlascompat.ComputeSum(fsys, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(sum.DirHash, qt.Not(qt.Equals), "")
	c.Assert(sum.Entries, qt.HasLen, 1)

	parsed, err := atlascompat.ParseSum(sum.Bytes())
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.DirHash, qt.Equals, sum.DirHash)

	withSum := fstest.MapFS{
		"20260721150000_init.sql": {
			Data: []byte("CREATE TABLE users (id int);\n"),
		},
		atlascompat.AtlasSumFileName: {
			Data: sum.Bytes(),
		},
	}
	result, err := atlascompat.VerifySum(withSum, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(result.OK(), qt.IsTrue, qt.Commentf("verify result = %s", result.Describe()))
}

func TestSumFileNameConstantsMatchFormats(t *testing.T) {
	c := qt.New(t)
	ptahName, err := atlascompat.SumFileNameForFormat(migrationfile.DirFormatPtah)
	c.Assert(err, qt.IsNil)
	c.Assert(ptahName, qt.Equals, atlascompat.PtahSumFileName)

	atlasName, err := atlascompat.SumFileNameForFormat(migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(atlasName, qt.Equals, atlascompat.AtlasSumFileName)
}

func TestWriteSumBytes(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	sum := &atlascompat.SumFile{
		DirHash: "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=",
	}
	err := atlascompat.WriteSumBytes(dir, atlascompat.AtlasSumFileName, sum)
	c.Assert(err, qt.IsNil)
	data, err := os.ReadFile(filepath.Join(dir, atlascompat.AtlasSumFileName))
	c.Assert(err, qt.IsNil)
	c.Assert(strings.HasPrefix(string(data), sum.DirHash+"\n"), qt.IsTrue)
}

// The file is replaced and not written over: a second name of the old file keeps
// its content, so no reader of it sees an empty or a partial sum.
func TestWriteSumBytes_ReplacesTheFile(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, atlascompat.AtlasSumFileName)
	before := filepath.Join(dir, "before")
	c.Assert(os.WriteFile(path, []byte("old content\n"), 0o600), qt.IsNil)
	c.Assert(os.Link(path, before), qt.IsNil)
	sum := &atlascompat.SumFile{DirHash: "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="}

	err := atlascompat.WriteSumBytes(dir, atlascompat.AtlasSumFileName, sum)

	c.Assert(err, qt.IsNil)
	kept, err := os.ReadFile(before)
	c.Assert(err, qt.IsNil)
	c.Assert(string(kept), qt.Equals, "old content\n")
	written, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(written), qt.Equals, string(sum.Bytes()))
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 2)
}

// SchemaToAST decodes the target's source properties before lowering, as a
// rendered schema does, so the documented `type` attribute and ClickHouse
// platform properties of an index reach the skipping-index settings instead of
// arriving as a common type the ClickHouse renderer refuses.
func TestSchemaToAST_DecodesClickHouseIndexSettings(t *testing.T) {
	c := qt.New(t)
	list, err := atlascompat.SchemaToAST(t.Context(), must.Must(builtin.New()), schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{{StructName: "Event", FieldName: "Payload", Name: "payload", Type: "String", Primary: true}},
		Indexes: []schemamodel.Index{{
			StructName: "Event", Name: "idx_payload", Fields: []string{"payload"}, Type: "bloom_filter(0.01)",
			Overrides: map[string]map[string]string{"clickhouse": {"granularity": "64"}},
		}},
	}, "clickhouse", capability.ForDialect("clickhouse"))
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("clickhouse", list.Statements...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ADD INDEX `idx_payload` `payload` TYPE bloom_filter(0.01) GRANULARITY 64;")
}
