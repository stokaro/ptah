package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
)

func compatibleSettings(dialect string) atlashcl.Options {
	return atlashcl.Options{Dialect: dialect, HCL: hclext.None(), IgnoreUnknownNames: true}
}

const hclIndexSettings = `schema "app" {}
table "t" {
schema=schema.app
column "id" { type=int }
index "i" {
columns=[column.id]
storage_params { fillfactor=50 }
}
}
`

func TestIndexStorageBlock(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_POSTGRES_INDEX_STORAGE_PARAMS", "true")
	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(hclIndexSettings), "schema.hcl", compatibleSettings("postgres"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes[0].StorageParams, qt.DeepEquals, map[string]string{"fillfactor": "50"})
}
func TestIndexStorageDisabled(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_POSTGRES_INDEX_STORAGE_PARAMS", "false")
	_, err := atlashcl.ParseWithOptions(t.Context(), []byte(hclIndexSettings), "schema.hcl", compatibleSettings("postgres"))
	c.Assert(err, qt.ErrorMatches, "(?s).*storage_params.*PTAH_POSTGRES_INDEX_STORAGE_PARAMS.*")
}
func TestSQLServerSettings(t *testing.T) {
	c := qt.New(t)
	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "dbo" {}
table "orders" {
schema=schema.dbo
column "id" {
type=bigint
identity { seed=1000000 }
}
}
view "v" {
schema=schema.dbo
as="SELECT id FROM dbo.orders"
schema_bound=true
}`), "schema.hcl", compatibleSettings("sqlserver"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields[0].IdentityStart, qt.Equals, "1000000")
	c.Assert(db.Views[0].Attributes, qt.Contains, "SCHEMABINDING")
}
func TestRefuseUnrepresentedSettings(t *testing.T) {
	for _, tc := range []struct{ dialect, name, block string }{
		{"sqlserver", "memory_optimized", "memory_optimized = true"},
		{"sqlserver", "fill_factor", "index \"i\" {\ncolumns=[column.id]\nfill_factor=80\n}"},
		{"oracle", "validated", "primary_key {\ncolumns=[column.id]\nvalidated=false\n}"},
		{"oracle", "bitmap", "index \"i\" {\ncolumns=[column.id]\nbitmap=true\n}"},
		{"oracle", "reversed", "index \"i\" {\ncolumns=[column.id]\nreversed=true\n}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			doc := `schema "app" {}
table "orders" {
schema=schema.app
column "id" { type=int }
` + tc.block + "\n}"
			_, err := atlashcl.ParseWithOptions(t.Context(), []byte(doc), "schema.hcl", compatibleSettings(tc.dialect))
			c.Assert(err, qt.ErrorMatches, "(?s).*"+tc.name+".*")
		})
	}
}
