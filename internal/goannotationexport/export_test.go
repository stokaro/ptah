package goannotationexport_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/manageddata"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/goannotationcleanup"
	"ptah.run/internal/goannotationexport"
)

func TestExport_HappyPath_WritesValidatedHCLAndCleansAnnotations(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	output := filepath.Join(root, "schema.hcl")
	c.Assert(os.WriteFile(output, []byte("old schema\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(output, 0o640), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	resolvedOutput, err := filepath.EvalSymlinks(output)
	c.Assert(err, qt.IsNil)
	c.Assert(result.OutputPath, qt.Equals, resolvedOutput)
	c.Assert(result.Tables, qt.Equals, 1)
	c.Assert(result.Fields, qt.Equals, 1)
	c.Assert(result.Enums, qt.Equals, 0)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Cleanup, qt.HasLen, 1)
	c.Assert(result.Cleanup[0].RemovedLines, qt.Equals, 2)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(string(sourceData), qt.Equals, "package models\n\ntype User struct {\n\tID int64\n}\n")
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Tables, qt.HasLen, 1)
	c.Assert(parsed.Fields, qt.HasLen, 1)
	info, err := os.Stat(output)
	c.Assert(err, qt.IsNil)
	assertFileMode(c, info.Mode(), 0o640)
}

func TestExport_HappyPath_UsesOneSourcePolicyForParsingAndCleanup(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	included := filepath.Join(root, "myvendor", "included.go")
	hidden := filepath.Join(root, ".hidden", "hidden.go")
	vendored := filepath.Join(root, "vendor", "vendored.go")
	testSource := filepath.Join(root, "model_test.go")
	c.Assert(os.MkdirAll(filepath.Dir(included), 0o755), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Dir(hidden), 0o755), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Dir(vendored), 0o755), qt.IsNil)
	includedData := []byte("package myvendor\n\n//ptah:schema:table name=\"included\"\ntype Included struct{}\n")
	hiddenData := []byte("package hidden\n\n//ptah:schema:table name=\"hidden\"\ntype Hidden struct{}\n")
	vendoredData := []byte("package vendor\n\n//ptah:schema:table name=\"vendored\"\ntype Vendored struct{}\n")
	testData := []byte("package models_test\n\n//ptah:schema:table name=\"test_table\"\ntype TestModel struct{}\n")
	c.Assert(os.WriteFile(included, includedData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(hidden, hiddenData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(vendored, vendoredData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(testSource, testData, 0o600), qt.IsNil)
	output := filepath.Join(root, "schema.hcl")

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Tables, qt.Equals, 1)
	c.Assert(result.Cleanup, qt.HasLen, 1)
	resolvedIncluded, err := filepath.EvalSymlinks(included)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Cleanup[0].Path, qt.Equals, resolvedIncluded)
	assertFileBytes(c, included, []byte("package myvendor\n\ntype Included struct{}\n"))
	assertFileBytes(c, hidden, hiddenData)
	assertFileBytes(c, vendored, vendoredData)
	assertFileBytes(c, testSource, testData)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	c.Assert(string(outputData), qt.Contains, `table "included"`)
	c.Assert(string(outputData), qt.Not(qt.Contains), `table "hidden"`)
	c.Assert(string(outputData), qt.Not(qt.Contains), `table "vendored"`)
	c.Assert(string(outputData), qt.Not(qt.Contains), `table "test_table"`)
}

func TestExport_HappyPath_TightensPermissionsForRolePasswords(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:role name="app_user" login="true" password="SCRAM-SHA-256$fixture"
	type AppRole struct{}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, []byte("old schema\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(output, 0o644), qt.IsNil)

	_, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	info, err := os.Stat(output)
	c.Assert(err, qt.IsNil)
	assertOwnerOnly(c, info.Mode())
	content, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	c.Assert(string(content), qt.Contains, `password = "$PTAH_SECRET_PASSWORD_APP_USER"`)
	c.Assert(string(content), qt.Not(qt.Contains), "SCRAM-SHA-256")
}

func TestExport_HappyPath_DiffWritesOutputWithoutChangingSource(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	output := filepath.Join(root, "schema.hcl")
	original, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
		Diff:        true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Cleanup, qt.HasLen, 1)
	c.Assert(result.Cleanup[0].Diff, qt.Contains, "-//ptah:schema:table")
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(sourceData, qt.DeepEquals, original)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	c.Assert(string(outputData), qt.Contains, `table "users"`)
}

func TestExport_HappyPath_CleanupModesReportTheSamePlan(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	output := filepath.Join(root, "schema.hcl")
	original, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)

	dryRun, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
		DryRun:      true,
	})
	c.Assert(err, qt.IsNil)
	assertFileBytes(c, source, original)

	diff, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
		Diff:        true,
	})
	c.Assert(err, qt.IsNil)
	assertFileBytes(c, source, original)

	write, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})
	c.Assert(err, qt.IsNil)

	c.Assert(dryRun.Cleanup, qt.HasLen, 1)
	c.Assert(diff.Cleanup, qt.HasLen, 1)
	c.Assert(write.Cleanup, qt.HasLen, 1)
	c.Assert(dryRun.Cleanup[0].Path, qt.Equals, diff.Cleanup[0].Path)
	c.Assert(dryRun.Cleanup[0].Path, qt.Equals, write.Cleanup[0].Path)
	c.Assert(dryRun.Cleanup[0].RemovedLines, qt.Equals, diff.Cleanup[0].RemovedLines)
	c.Assert(dryRun.Cleanup[0].RemovedLines, qt.Equals, write.Cleanup[0].RemovedLines)
	c.Assert(dryRun.Cleanup[0].Diff, qt.Equals, "")
	c.Assert(diff.Cleanup[0].Diff, qt.Contains, "-//ptah:schema:table")
	c.Assert(write.Cleanup[0].Diff, qt.Equals, "")
}

func TestExport_HappyPath_IsDeterministicAcrossRepeatedExports(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	writeSimpleModel(c, root)
	output := filepath.Join(root, "schema.hcl")

	_, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})
	c.Assert(err, qt.IsNil)
	first, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)

	_, err = goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})
	c.Assert(err, qt.IsNil)
	second, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)

	c.Assert(second, qt.DeepEquals, first)
}

func TestCleanupNormalizesAnnotationValues(t *testing.T) {
	for _, tc := range []struct{ name, decl, field, want string }{
		{"grant", `//ptah:schema:grant role="app" on_table="users" privileges="select"`, "", "SELECT"},
		{"all privileges", `//ptah:schema:grant role="app" on_table="users" privileges="ALL PRIVILEGES"`, "", "ALL"},
		{"revoke", `//ptah:schema:revoke role="app" on_table="users" privileges="insert"`, "", "INSERT"},
		{"data", `//ptah:schema:data table="users" key="id" file="users.yaml"`, "", "models/users.yaml"},
		{"relative data", `//ptah:schema:data table="users" key="id" file="./users.yaml"`, "", "models/users.yaml"},
		{"named json", "", `//ptah:embedded mode="json" name="metadata"
 Meta M`, "metadata"},
		{"named relation", "", `//ptah:embedded mode="relation" field="manager_id" ref="users(id)"
 Manager M`, "manager_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			root := t.TempDir()
			dir := filepath.Join(root, "models")
			c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
			src := filepath.Join(dir, "m.go")
			out := filepath.Join(root, "schema.hcl")
			code := "package m\ntype M struct{}\n" + tc.decl + `
//ptah:schema:table name="users"
type User struct {
 //ptah:schema:field name="id" type="INTEGER" primary="true"
 ID int
 ` + tc.field + "\n}"
			c.Assert(os.WriteFile(src, []byte(code), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "users.yaml"), []byte("- id: 1\n"), 0o600), qt.IsNil)
			_, err := goannotationexport.Export(t.Context(), goannotationexport.Options{
				HCL: builtintest.Runtime().HCL(), Annotations: builtintest.Annotations(), RootDir: dir, OutputPath: out, Cleanup: true,
			})
			c.Assert(err, qt.IsNil)
			data, err := os.ReadFile(out)
			c.Assert(err, qt.IsNil)
			c.Assert(string(data), qt.Contains, tc.want)
			after, err := os.ReadFile(src)
			c.Assert(err, qt.IsNil)
			c.Assert(string(after), qt.Not(qt.Contains), "//ptah:")
		})
	}
}

func TestExport_HappyPath_RebasesManagedDataRelativeToHCL(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	sourceDir := filepath.Join(root, "models")
	c.Assert(os.MkdirAll(sourceDir, 0o755), qt.IsNil)
	source := filepath.Join(sourceDir, "model.go")
	sourceData := []byte(`package models

//ptah:schema:table name="countries"
//ptah:schema:data table="countries" key="code" file="countries.yaml"
type Country struct {
	//ptah:schema:field name="code" type="TEXT" primary="true"
	Code string
}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(sourceDir, "countries.yaml"),
		[]byte("- code: CZ\n"),
		0o600,
	), qt.IsNil)
	output := filepath.Join(root, "schema", "schema.hcl")

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.ManagedData, qt.HasLen, 1)
	c.Assert(parsed.ManagedData[0].File, qt.Equals, "../models/countries.yaml")
	rows, err := manageddata.LoadRows(root, parsed.ManagedData[0])
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.DeepEquals, []map[string]any{{"code": "CZ"}})
}

func TestExport_HappyPath_NonDestructiveExportPreservesCustomSQL(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeCustomModel(c, root)
	output := filepath.Join(root, "schema.hcl")
	original, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(sourceData, qt.DeepEquals, original)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Tables, qt.HasLen, 1)
	c.Assert(parsed.Tables[0].CustomSQL, qt.Equals, "WITHOUT OIDS")
}

func TestExport_FailurePath_RepeatCleanupPreservesExistingOutput(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte("package models\n\ntype User struct{}\n")
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrNoRemovableAnnotations)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_NoAnnotationsPreservesExistingOutput(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte("package models\n\ntype User struct{}\n")
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrNoAnnotations)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_UnattachedAnnotationPreservesExistingOutput(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
const placeholder = 0
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
	c.Assert(err, qt.ErrorMatches, `.*"//ptah:schema:table" at .*model.go:3 is in a comment outside any struct, .*`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_CleanupRejectsDetachedRecognizedDirective(t *testing.T) {
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:role name="app"
const placeholder = 0
`)
	outputData := []byte("previous useful schema\n")
	tests := []struct {
		name   string
		dryRun bool
		diff   bool
	}{
		{name: "write"},
		{name: "dry run", dryRun: true},
		{name: "diff", diff: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			source := filepath.Join(root, "model.go")
			output := filepath.Join(root, "schema.hcl")
			c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
			c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     root,
				OutputPath:  output,
				Cleanup:     true,
				DryRun:      test.dryRun,
				Diff:        test.diff,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
			c.Assert(err.Error(), qt.Contains, `"//ptah:schema:role" at `)
			c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
			assertFileBytes(c, source, sourceData)
			assertFileBytes(c, output, outputData)
		})
	}
}

func TestExport_FailurePath_CleanupRejectsTableBoundAnnotationsWithoutExportedTable(t *testing.T) {
	outputData := []byte("previous useful schema\n")
	tests := []struct {
		name         string
		helperSource string
		wantDetail   string
	}{
		{
			name: "field",
			helperSource: `
type Helper struct {
	//ptah:schema:field name="ghost_id" type="BIGINT"
	GhostID int64
}
`,
			wantDetail: `//ptah:schema:field for column "ghost_id" on struct Helper has no table or embedding`,
		},
		{
			name: "embedded",
			helperSource: `
type Audit struct {
	//ptah:schema:field name="created_at" type="TIMESTAMP"
	CreatedAt string
}

type Helper struct {
	//ptah:embedded mode="inline"
	Audit
}
`,
			wantDetail: "ptah:embedded",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			source := filepath.Join(root, "model.go")
			output := filepath.Join(root, "schema.hcl")
			sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}
` + test.helperSource)
			c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
			c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     root,
				OutputPath:  output,
				Cleanup:     true,
			})

			c.Assert(err, qt.ErrorIs, goannotationcleanup.ErrUnexportedAnnotation)
			c.Assert(err.Error(), qt.Contains, test.wantDetail)
			c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
			assertFileBytes(c, source, sourceData)
			assertFileBytes(c, output, outputData)
		})
	}
}

func TestExport_FailurePath_CleanupRejectsLossyTableBoundAnnotationsWithoutExportedTable(t *testing.T) {
	outputData := []byte("previous useful schema\n")
	tests := []struct {
		name       string
		helper     string
		wantDetail string
	}{
		{
			name: "index",
			helper: `
//ptah:schema:index name="idx_helper_ghost" fields="ghost_id"
type Helper struct{}
`,
			wantDetail: "index cannot be rendered because the target table is absent",
		},
		{
			name: "constraint",
			helper: `
//ptah:schema:constraint name="helper_ghost_check" type="CHECK" check="ghost_id > 0"
type Helper struct{}
`,
			wantDetail: "constraint cannot be rendered because the target table is absent",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			source := filepath.Join(root, "model.go")
			output := filepath.Join(root, "schema.hcl")
			sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}
` + test.helper)
			c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
			c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     root,
				OutputPath:  output,
				Cleanup:     true,
			})

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "lossy HCL export")
			c.Assert(err.Error(), qt.Contains, test.wantDetail)
			c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
			assertFileBytes(c, source, sourceData)
			assertFileBytes(c, output, outputData)
		})
	}
}

func TestExport_HappyPath_CleanupKeepsRepresentedTableBoundAnnotations(t *testing.T) {
	tests := []struct {
		name        string
		annotation  string
		wantHCL     string
		wantRemoved int
	}{
		{
			name: "index",
			annotation: `
	//ptah:schema:index name="idx_users_id" fields="id"
	_ int
`,
			wantHCL:     `index "idx_users_id"`,
			wantRemoved: 3,
		},
		{
			name: "constraint",
			annotation: `
	//ptah:schema:constraint name="users_id_check" type="CHECK" check="id > 0"
	_ int
`,
			wantHCL:     `check "users_id_check"`,
			wantRemoved: 3,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			source := filepath.Join(root, "model.go")
			output := filepath.Join(root, "schema.hcl")
			sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64
` + test.annotation + `}
`)
			c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     root,
				OutputPath:  output,
				Cleanup:     true,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(result.RemovedLines, qt.Equals, test.wantRemoved)
			after, err := os.ReadFile(source)
			c.Assert(err, qt.IsNil)
			c.Assert(string(after), qt.Not(qt.Contains), "ptah:schema")
			outputData, err := os.ReadFile(output)
			c.Assert(err, qt.IsNil)
			c.Assert(string(outputData), qt.Contains, test.wantHCL)
		})
	}
}

func TestExport_FailurePath_CleanupRejectsFileScopedRLSForAnUndeclaredTable(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:rls:policy name="ghost_policy" table="ghosts" using="true"
const placeholder = 0
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Assert(err.Error(), qt.Contains, `table "ghosts" is not declared in this file`)
	c.Assert(err.Error(), qt.Contains, "//ptah:schema:rls:policy at model.go:6")
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_CleanupRejectsShadowedFileScopedRLS(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:rls:policy name="users_policy" table="users" using="owner_id = current_user_id()"
const firstPolicy = 0

//ptah:schema:rls:policy name="users_policy" table="users" using="admin = true"
const shadowedPolicy = 0
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	// Two annotations declaring one policy are refused when the source is
	// read, naming both, so nothing is cleaned (stokaro/ptah#2440).
	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Assert(err, qt.ErrorMatches, `(?s).*model\.go:6 and .*model\.go:9 both declare policy "users_policy".*`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_CleanupRejectsShadowedEnum(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:enum name="status" values="pending,active"
type FirstStatus struct{}

//ptah:schema:enum name="status" values="disabled,deleted"
type SecondStatus struct{}

//ptah:schema:table name="users"
type User struct{}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorMatches, `parse Go annotations: conflicting enum "status" definitions`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

// TestExport_FailurePath_DetachedNearPrefixDirectiveRefusesTheExport writes
// a comment that only shares a prefix with a directive in a comment group of
// its own, apart from any declaration. It names an unknown directive there
// too, so the parse refuses it, and neither the source nor the output is
// touched.
func TestExport_FailurePath_DetachedNearPrefixDirectiveRefusesTheExport(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:tableau name="not_a_table"

//ptah:schema:table name="users"
type User struct{}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnknownDirective)
	c.Assert(err, qt.ErrorMatches, `(?s).*"//ptah:schema:tableau" in a comment outside any struct at model\.go:3.*`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

// TestExport_FailurePath_AttachedNearPrefixDirectiveRefusesTheExport is the
// same comment in the struct's doc comment. There it names an unknown
// directive, so the parse refuses it, and neither the source nor the output is
// touched.
func TestExport_FailurePath_AttachedNearPrefixDirectiveRefusesTheExport(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:tableau name="not_a_table"
//ptah:schema:table name="users"
type User struct{}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnknownDirective)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_HappyPath_CleanupMatchesEscapedRLSAttributes(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:rls:policy name="tenant_policy" table="users" using="tenant = \"acme\""
const policyMarker = 0
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.RemovedLines, qt.Equals, 2)
	after, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(string(after), qt.Not(qt.Contains), "ptah:schema")
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	c.Assert(string(outputData), qt.Contains, `using = "tenant = \"acme\""`)
}

func TestExport_HappyPath_ParserAcceptedNonRemovableAnnotationIsNotEmpty(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

/* business documentation */ //ptah:schema:role name="app" login="true"
type Roles struct{}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Roles, qt.DeepEquals, []schemamodel.Role{
		{StructName: "", Name: "app", Login: true, Inherit: true},
	})
}

func TestExport_FailurePath_NonRemovableAnnotationRefusesCleanup(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

/* business documentation */ //ptah:schema:role name="app" login="true"
type Roles struct{}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrNoRemovableAnnotations)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_FieldOnlySchemaPreservesExistingOutput(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64
}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrNoExportableSchema)
	c.Check(err, qt.ErrorIs, goschema.ErrUnhostedField)
	c.Check(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
	c.Check(err.Error(), qt.Contains, `model.go:4:2: //ptah:schema:field for column "id" on struct User`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_FieldOnlyCleanupPreservesExistingOutput(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64
}
`)
	outputData := []byte("previous useful schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrNoExportableSchema)
	c.Check(err, qt.ErrorIs, goschema.ErrUnhostedField)
	c.Check(err.Error(), qt.Contains, `model.go:4:2: //ptah:schema:field for column "id" on struct User`)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

func TestExport_FailurePath_OpaqueSQLBodyRefusesCleanupAndPreservesFiles(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:function name="app.lookup_user" returns="TEXT" language="sql" body="SELECT 'ok'"
type SchemaObjects struct{}
`)
	outputData := []byte("previous schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrLossyCleanup)
	c.Assert(err.Error(), qt.Contains, "functions.app.lookup_user: raw SQL body is emitted as opaque HCL text and cannot be structurally interpreted")
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, output, outputData)
}

// The objects of a ClickHouse server and a PostgreSQL aggregate export and read
// back. A value an annotation states for a named collection is not in the
// document, and the export says so.
func TestExport_HappyPath_ObjectsOfFeatureOwners(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	output := filepath.Join(root, "schema.hcl")
	c.Assert(os.WriteFile(filepath.Join(root, "model.go"), []byte(`package models

//ptah:schema:role name="analyst"
//ptah:schema:settingsprofile name="limits" settings="max_threads = 8 MAX 9 CONST, log_comment = 'x'" to="analyst"
//ptah:schema:namedcollection name="orders" items="host = 'db.internal', password = $PTAH_SECRET_ORDERS"
//ptah:schema:aggregate name="total" params="x int" state_func="int4pl" state_type="int"
type SchemaObjects struct{}
`), 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(), RootDir: root, OutputPath: output})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Message, qt.Equals,
		"a secret the annotation states is not written; the exported schema reads it from the environment variable PTAH_SECRET_COLLECTION_ORDERS_HOST")
	data, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Not(qt.Contains), "db.internal")
	for _, block := range []string{`settings_profile "limits" {`, `named_collection "orders" {`, `aggregate "total" {`} {
		c.Assert(string(data), qt.Contains, block)
	}
}

// A cleanup would delete the one place that holds the value of a named
// collection.
func TestExport_FailurePath_StatedSecretRefusesCleanup(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	sourceData := []byte("package models\n\n//ptah:schema:namedcollection name=\"orders\" items=\"password = 'hunter2'\"\ntype SchemaObjects struct{}\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	_, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(), RootDir: root, OutputPath: filepath.Join(root, "schema.hcl"), Cleanup: true})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrLossyCleanup)
	c.Assert(err.Error(), qt.Contains, "PTAH_SECRET_COLLECTION_ORDERS_PASSWORD")
	c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
	assertFileBytes(c, source, sourceData)
}

func TestExport_HappyPath_OpaqueSQLWarningDoesNotDuplicateRendererDiagnostic(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:trigger name="users_touch" table="users" timing="DURING" event="UPDATE" body="RETURN NEW;"
type SchemaObjects struct{}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     `triggers["users"]["users_touch"]`,
			Message:  "trigger timing cannot be represented in HCL schema output",
		},
	})
}

func TestExport_HappyPath_ReportsSameNamedOpaqueTriggersOnDifferentTables(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:table name="posts"
type Post struct{}

//ptah:schema:trigger name="set_updated_at" table="users" timing="BEFORE" event="UPDATE" body="RETURN NEW;"
//ptah:schema:trigger name="set_updated_at" table="posts" timing="BEFORE" event="UPDATE" body="RETURN NEW;"
type SchemaObjects struct{}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     `triggers["posts"]["set_updated_at"]`,
			Message:  "raw SQL body is emitted as opaque HCL text and cannot be structurally interpreted; review it before treating the export as semantically complete",
		},
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     `triggers["users"]["set_updated_at"]`,
			Message:  "raw SQL body is emitted as opaque HCL text and cannot be structurally interpreted; review it before treating the export as semantically complete",
		},
	})
}

func TestExport_HappyPath_RendererDiagnosticDoesNotHideSameNamedOpaqueTrigger(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct{}

//ptah:schema:table name="posts"
type Post struct{}

//ptah:schema:trigger name="set_updated_at" table="posts" timing="DURING" event="UPDATE" body="RETURN NEW;"
//ptah:schema:trigger name="set_updated_at" table="users" timing="BEFORE" event="UPDATE" body="RETURN NEW;"
type SchemaObjects struct{}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     `triggers["posts"]["set_updated_at"]`,
			Message:  "trigger timing cannot be represented in HCL schema output",
		},
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     `triggers["users"]["set_updated_at"]`,
			Message:  "raw SQL body is emitted as opaque HCL text and cannot be structurally interpreted; review it before treating the export as semantically complete",
		},
	})
}

func TestExport_HappyPath_CleanupPreservesCustomSQL(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeCustomModel(c, root)
	output := filepath.Join(root, "schema.hcl")

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(string(sourceData), qt.Equals, "package models\n\ntype User struct {\n\tID int64\n}\n")
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Tables[0].CustomSQL, qt.Equals, "WITHOUT OIDS")
}

func TestExport_HappyPath_CleanupPreservesMultiwordSQLType(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="measurements"
type Measurement struct {
	//ptah:schema:field name="value" type="DOUBLE PRECISION"
	Value float64
}
`)
	outputData := []byte("previous schema\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(output, outputData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	sourceAfter, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	c.Assert(string(sourceAfter), qt.Equals, "package models\n\ntype Measurement struct {\n\tValue float64\n}\n")
	outputAfter, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputAfter, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Fields, qt.HasLen, 1)
	c.Assert(parsed.Fields[0].Type, qt.Equals, "DOUBLE PRECISION")
}

func TestExport_FailurePath_OutputCannotAliasGoSource(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  source,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrOutputAliasesSource)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
}

func TestExport_FailurePath_OutputCannotUseExcludedGoPath(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	output := filepath.Join(root, ".hidden", "schema.go")

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrOutputIsGoSource)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	_, err = os.Stat(output)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestExport_FailurePath_OutputCannotAliasManagedData(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	dataPath := filepath.Join(root, "countries.yaml")
	sourceData := []byte(`package models

//ptah:schema:table name="countries"
//ptah:schema:data table="countries" key="code" file="countries.yaml"
type Country struct {
	//ptah:schema:field name="code" type="TEXT" primary="true"
	Code string
}
`)
	data := []byte("- code: CZ\n")
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(dataPath, data, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  dataPath,
	})

	c.Assert(err, qt.ErrorIs, goannotationexport.ErrOutputAliasesManagedData)
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
	assertFileBytes(c, dataPath, data)
}

func TestExport_FailurePath_OutputWriteFailurePreservesSource(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := writeSimpleModel(c, root)
	sourceData, err := os.ReadFile(source)
	c.Assert(err, qt.IsNil)
	parentFile := filepath.Join(root, "not-a-directory")
	c.Assert(os.WriteFile(parentFile, []byte("block directory creation"), 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  filepath.Join(parentFile, "schema.hcl"),
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "output")
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
	assertFileBytes(c, source, sourceData)
}

// TestExport_HappyPath_KeepsIndexPlatformProperties covers the index
// properties a selected owner decodes, such as a ClickHouse skipping index's
// granularity. The HCL document carries them in a platform block, so cleanup
// can remove the annotation without losing them.
func TestExport_HappyPath_KeepsIndexPlatformProperties(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	output := filepath.Join(root, "schema.hcl")
	sourceData := []byte(`package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64

	//ptah:schema:index name="idx_users_id" fields="id" platform.clickhouse.granularity="4"
	_ int
}
`)
	c.Assert(os.WriteFile(source, sourceData, 0o600), qt.IsNil)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
		Cleanup:     true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Cleanup, qt.HasLen, 1)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Indexes, qt.HasLen, 1)
	c.Assert(parsed.Indexes[0].Overrides, qt.DeepEquals, map[string]map[string]string{"clickhouse": {"granularity": "4"}})
}

func TestExport_FailurePath_RejectsCleanupModesWithoutCleanup(t *testing.T) {
	c := qt.New(t)

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(), Annotations: builtintest.Annotations(), DryRun: true})

	c.Assert(err, qt.ErrorMatches, "cleanup dry-run and diff require cleanup")
	c.Assert(result, qt.DeepEquals, goannotationexport.Result{})
}

// TestExport_HappyPath_CleansAGoTreeDeclaringOnlyDefaultPrivileges drives the
// export path over a tree that declares nothing but this family.
//
// Without the family's term in the object count the export refuses the tree
// with ErrNoAnnotations, because no other declaration is here to carry it.
// Without its entry in the cleanup representation table the export renders the
// HCL and then refuses to remove the annotation it just represented: that table
// fails closed, so a missing entry reads as "this directive produced nothing".
// The lower-case row covers what canonicalization is for: the parser
// upper-cases the object type and every privilege name, so a matcher comparing
// the annotation as written would refuse that spelling alone.
func TestExport_HappyPath_CleansAGoTreeDeclaringOnlyDefaultPrivileges(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
	}{
		{
			name:       "written in the spelling the model keeps",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="TABLES" grantee="app_reader" privileges="SELECT,INSERT" grantable="INSERT"`,
		},
		{
			name:       "written in lower case",
			annotation: `//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="tables" grantee="app_reader" privileges="select,insert" grantable="insert"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := t.TempDir()
			source := filepath.Join(root, "models.go")
			c.Assert(os.WriteFile(
				source,
				[]byte("package models\n\n"+test.annotation+"\ntype AccessControl struct{}\n"),
				0o600,
			), qt.IsNil)
			output := filepath.Join(root, "schema.hcl")

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     root,
				OutputPath:  output,
				Cleanup:     true,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
			c.Assert(result.Cleanup, qt.HasLen, 1)
			assertFileBytes(c, source, []byte("package models\n\ntype AccessControl struct{}\n"))
			outputData, err := os.ReadFile(output)
			c.Assert(err, qt.IsNil)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(defaultPrivilegeObjects(parsed), qt.HasLen, 1)
			value := defaultPrivilegeValue(c, parsed, pgdefaultprivilege.Identity{Grantor: "app_owner", Schema: "app", ObjectType: "TABLES", Grantee: "app_reader"})
			c.Assert(value.Privileges, qt.DeepEquals, []pgdefaultprivilege.Grant{{Privilege: "INSERT", WithOption: true}, {Privilege: "SELECT"}})
		})
	}
}

// TestExport_HappyPath_ExportsAGoTreeDeclaringOnlyAFeatureObject drives the
// export over a tree whose only declaration is an owner's object, a synonym.
// The object count read only the common families, so the export refused the
// tree with ErrNoAnnotations although HCL writes a synonym block.
func TestExport_HappyPath_ExportsAGoTreeDeclaringOnlyAFeatureObject(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(root, "models.go"),
		[]byte("package models\n\n//ptah:schema:synonym name=\"current_users\" schema=\"app\" target=\"dbo.users\"\ntype Aliases struct{}\n"),
		0o600), qt.IsNil)
	output := filepath.Join(root, "schema.hcl")

	result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{HCL: builtintest.Runtime().HCL(),
		Annotations: builtintest.Annotations(),
		RootDir:     root,
		OutputPath:  output,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	outputData, err := os.ReadFile(output)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), outputData, output, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.FeatureObjects.Len(), qt.Equals, 1)
	c.Assert(string(outputData), qt.Contains, `synonym "current_users" {`)
}

func writeSimpleModel(c *qt.C, root string) string {
	path := filepath.Join(root, "model.go")
	data := []byte(`package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64
}
`)
	c.Assert(os.WriteFile(path, data, 0o600), qt.IsNil)
	return path
}

func writeCustomModel(c *qt.C, root string) string {
	path := filepath.Join(root, "model.go")
	data := []byte(`package models

//ptah:schema:table name="users" custom="WITHOUT OIDS"
type User struct {
	//ptah:schema:field name="id" type="BIGINT"
	ID int64
}
`)
	c.Assert(os.WriteFile(path, data, 0o600), qt.IsNil)
	return path
}

func assertFileBytes(c *qt.C, path string, want []byte) {
	c.Helper()
	got, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, want)
}

func TestHCLExportUnnamedConstraints(t *testing.T) {
	for _, tc := range []struct{ kind, attr, want string }{
		{"CHECK", `check="a > 0"`, `check {`},
		{"FOREIGN KEY", `columns="a" foreign_table="t" foreign_column="id"`, `foreign_key "" {`},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), []byte(`package models

//ptah:schema:table name="t"
//ptah:schema:constraint type="`+tc.kind+`" `+tc.attr+`
type T struct {
 //ptah:schema:field name="id" type="BIGINT" primary="true"
 ID int64
 //ptah:schema:field name="a" type="INTEGER"
 A int
}
`), 0o600), qt.IsNil)
			out := filepath.Join(dir, "schema.hcl")
			_, err := goannotationexport.Export(t.Context(), goannotationexport.Options{
				HCL: builtintest.Runtime().HCL(), Annotations: builtintest.Annotations(), RootDir: dir, OutputPath: out,
			})
			c.Assert(err, qt.IsNil)
			data, err := os.ReadFile(out)
			c.Assert(err, qt.IsNil)
			c.Assert(string(data), qt.Contains, tc.want)
		})
	}
}
