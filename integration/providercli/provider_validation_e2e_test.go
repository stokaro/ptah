//go:build integration

package providercli_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
)

func validationRequest() schemavalidation.Request {
	return schemavalidation.Request{Target: "fixture", Identifiers: comparisonRules(), Schema: &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "records", StructName: "Record"}}, Fields: []schemamodel.Field{{Name: "id", StructName: "Record", Type: "INTEGER", Comment: "retained"}},
		Schemas: []schemamodel.Schema{{Name: "main", Comment: "namespace comment"}}, NotDescribed: coverage.Set{}.WithKind(coverage.Role), Dependencies: map[string][]string{"records": {"parent"}}}}
}

func TestProviderValidatesWholeSchemaIndependently(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "schema-validation")
	request := validationRequest()
	result, err := runtime.ValidateSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	request.NoSkipped = true
	result, err = runtime.ValidateSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Code, qt.Equals, schemavalidation.OmittedDeclaration)
	c.Assert(request.Schema.Fields[0].Comment, qt.Equals, "retained")
	request.Schema = &schemamodel.Database{}
	result, err = runtime.ValidateSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
}

func TestProviderValidationPreservesRefusalAndDiscardsMalformedSuffix(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "schema-validation")
	request := validationRequest()
	request.Schema.Tables = append(request.Schema.Tables, schemamodel.Table{Name: "invalid", StructName: "Invalid"})
	result, err := runtime.ValidateSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Err("fixture"), qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	request.Schema.Tables = append(request.Schema.Tables, schemamodel.Table{Name: "malformed", StructName: "Malformed"})
	result, err = runtime.ValidateSchema(c.Context(), request)
	c.Assert(err, qt.ErrorMatches, `provider validate schema failed \(Internal\)`)
	c.Assert(result.Complete, qt.IsFalse)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	ctx, cancel := context.WithCancel(c.Context())
	cancel()
	result, err = runtime.ValidateSchema(ctx, validationRequest())
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
}

func TestProviderValidationEmbeddedGoRoots(t *testing.T) {
	for _, program := range []string{"schema-validation", "devdb"} {
		t.Run(program, func(t *testing.T) {
			c := qt.New(t)
			cli := newProviderCLI(c, fixtureSpec(c, program))
			root, extra := embeddedGoRoots(c)
			for _, roots := range [][]string{{"--root-dir", root}, {"--root-dir", root, "--root-dir", extra}} {
				args := []string{"schema", "validate", "--provider-config", cli.manifestPath, "--dialect", "fixture"}
				_, diagnostics, code := executeProviderCLI(c.Context(), append(args, roots...))
				c.Assert(code, qt.Equals, 0, qt.Commentf("%v: %s", roots, diagnostics))
				cli.assertStopped(c)
			}
		})
	}
}

func TestProviderValidationBindsBareTriggerToUnqualifiedTable(t *testing.T) {
	c := qt.New(t)
	cli := newProviderCLI(c, fixtureSpec(c, "schema-validation"))
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), []byte(`package m

//ptah:schema:table name="t"
//ptah:schema:trigger name="trg" table="t" timing="BEFORE" event="INSERT" body="RETURN NEW;"
type T struct {
 //ptah:schema:field name="id" type="INTEGER"
 ID int
}

//ptah:schema:table name="t" schema="audit"
type AuditT struct {
 //ptah:schema:field name="id" type="INTEGER"
 ID int
}
`), 0o600), qt.IsNil)
	_, diagnostics, code := executeProviderCLI(c.Context(), []string{"schema", "validate", "--provider-config", cli.manifestPath, "--dialect", "fixture", "--root-dir", dir})
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	cli.assertStopped(c)
}

func embeddedGoRoots(c *qt.C) (root, extra string) {
	c.Helper()
	root, extra = c.TempDir(), c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(root, "users.go"), []byte(`package m

//ptah:schema:table name="users"
type User struct {
 //ptah:schema:field name="id" type="INTEGER" primary="true" not_null="true"
 ID int
 //ptah:embedded mode="inline"
 Base
}

type Base struct {
 //ptah:schema:field name="created_at" type="TEXT"
 CreatedAt string
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(extra, "orders.go"), []byte(`package m

//ptah:schema:table name="orders"
type Order struct {
 //ptah:schema:field name="id" type="INTEGER" primary="true" not_null="true"
 ID int
}
`), 0o600), qt.IsNil)
	return root, extra
}

func TestProviderRenderEmbeddedGoRoots(t *testing.T) {
	c := qt.New(t)
	cli := newProviderCLI(c, fixtureSpec(c, "devdb"))
	root, extra := embeddedGoRoots(c)
	for _, roots := range [][]string{{"--root-dir", root}, {"--root-dir", root, "--root-dir", extra}} {
		args := []string{"schema", "render", "--provider-config", cli.manifestPath, "--dialect", "fixture"}
		sql, diagnostics, code := executeProviderCLI(c.Context(), append(args, roots...))
		c.Assert(code, qt.Equals, 0, qt.Commentf("%v: %s", roots, diagnostics))
		c.Assert(sql, qt.Contains, `"created_at" TEXT`)
		cli.assertStopped(c)
	}
}
