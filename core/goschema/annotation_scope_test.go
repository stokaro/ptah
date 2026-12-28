package goschema_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
)

func TestParseFS_ConflictingEnumsInOneFile(t *testing.T) {
	c := qt.New(t)
	_, err := goschema.ParseFS(noOwners, fstest.MapFS{"model.go": {Data: []byte(`package m
//ptah:schema:enum name="e" values="a,b"
type First struct{}
//ptah:schema:enum name="e" values="x"
type Second struct{}`)}}, ".")
	c.Assert(err, qt.ErrorMatches, `.*conflicting enum "e" definitions.*`)
}

func TestParseFS_IdenticalEnumsInOneFile(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseFS(noOwners, fstest.MapFS{"model.go": {Data: []byte(`package m
//ptah:schema:enum name="e" values="a,b"
type First struct{}
//ptah:schema:enum name="e" values="a,b"
type Second struct{}`)}}, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Enums, qt.HasLen, 1)
	c.Assert(db.Enums[0].Values, qt.DeepEquals, []string{"a", "b"})
}

func TestParseSource_GroupedStructs(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseSource(noOwners, "m.go", `package m
type (
 //ptah:schema:table name="a"
 A struct{}
 //ptah:schema:table name="b"
 B struct{}
)
//ptah:schema:table name="c"
type (C struct{})`)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 3)
	c.Assert(db.Tables[0].Name, qt.Equals, "a")
	c.Assert(db.Tables[1].Name, qt.Equals, "b")
	c.Assert(db.Tables[2].Name, qt.Equals, "c")
}

func TestParseSource_RefusesSharedTableDirective(t *testing.T) {
	c := qt.New(t)
	_, err := goschema.ParseSource(noOwners, "m.go", `package m
//ptah:schema:table name="a"
type (
 A struct{}
 B struct{}
)`)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
	c.Assert(err.Error(), qt.Contains, "m.go:2")
}

func TestParseSource_InvalidAttributeSyntax(t *testing.T) {
	for _, attrs := range []string{`name="a" name="b"`, `name="a`, `name='a'`, `name="\d"`} {
		t.Run(attrs, func(t *testing.T) {
			c := qt.New(t)
			_, err := goschema.ParseSource(noOwners, "m.go", "package m\n//ptah:schema:table "+attrs+"\ntype T struct{}")
			var pe *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &pe)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(pe.Attribute, qt.Equals, "name")
			c.Assert(err.Error(), qt.Contains, "m.go:2")
		})
	}
}

func TestParseSource_RepeatedBoolean(t *testing.T) {
	for _, attrs := range []string{`cycle cycle="false"`, `cycle cycle`} {
		t.Run(attrs, func(t *testing.T) {
			c := qt.New(t)
			_, err := goschema.ParseSource(noOwners, "m.go", "package m\n//ptah:schema:sequence name=\"s\" "+attrs+"\ntype T struct{}")
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(err.Error(), qt.Contains, "cycle")
		})
	}
}

func TestParseDirs_IdentifiesMissingRoot(t *testing.T) {
	c := qt.New(t)
	root := filepath.Join(t.TempDir(), "missing")
	_, err := goschema.ParseDirs(noOwners, t.TempDir(), root)
	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	var pathErr *fs.PathError
	c.Assert(err, qt.ErrorAs, &pathErr)
	c.Assert(err.Error(), qt.Contains, root)
}

func TestParseDirs_HidesCredentialsInMisplacedAddresses(t *testing.T) {
	for _, test := range []struct {
		name, root string
	}{
		{"userinfo", "postgres://reader:example-secret@db.invalid/models"},
		{"query", "postgres://db.invalid/models?password=example-secret"},
		{"driver", "reader:example-secret@tcp(db.invalid:3306)/models"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := goschema.ParseDirs(noOwners, test.root)
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Not(qt.Contains), "example-secret")
		})
	}
}

func TestParseDirs_IdentifiesAnnotationSource(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(root, "m.go"), []byte("package m\n//ptah:schema:table name=\"t\" bogus\ntype T struct{}"), 0o600), qt.IsNil)
	_, err := goschema.ParseDirs(noOwners, t.TempDir(), root)
	var pe *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &pe)
	c.Assert(err.Error(), qt.Contains, root)
	c.Assert(err.Error(), qt.Contains, "m.go:2")
}

func TestParseSource_BarePolicyTablePrefersItsStruct(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseSource(rowSecurityOwners, "m.go", `package m
//ptah:schema:table name="t" schema="app"
type Other struct{}
//ptah:schema:rls:policy name="p" table="t" for="ALL" to="PUBLIC" using="true"
//ptah:schema:rls:enable table="t"
//ptah:schema:table name="t"
type T struct{}`)
	c.Assert(err, qt.IsNil)
	c.Assert(ownerPolicies(c, &db), qt.HasLen, 1)
	_, ok := ownerPolicies(c, &db)["public.t.p"]
	c.Assert(ok, qt.IsTrue)
	c.Assert(ownerSwitches(c, &db), qt.HasLen, 1)
}

func TestParseSource_RefusesAmbiguousDetachedPolicy(t *testing.T) {
	c := qt.New(t)
	_, err := goschema.ParseSource(rowSecurityOwners, "m.go", `package m
//ptah:schema:table name="t" schema="app"
type Other struct{}
//ptah:schema:table name="t"
type T struct{}

//ptah:schema:rls:policy name="p" table="t" for="ALL" to="PUBLIC" using="true"
`)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "declared in schemas")
}

func TestParseFS_ViewIndexesKeepTheirPackageOwner(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseFS(noOwners, fstest.MapFS{
		"a/m.go": {Data: []byte(`package a
//ptah:schema:matview name="stats_a" body="SELECT 1 AS id"
type Stats struct {
 //ptah:schema:index name="a_id" fields="id"
 _ int
}`)},
		"b/m.go": {Data: []byte(`package b
//ptah:schema:matview name="stats_b" body="SELECT 2 AS id"
type Stats struct {
 //ptah:schema:index name="b_id" fields="id"
 _ int
}`)},
	}, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 2)
	c.Assert(db.Indexes[0].TableName, qt.Equals, "stats_a")
	c.Assert(db.Indexes[1].TableName, qt.Equals, "stats_b")
}
