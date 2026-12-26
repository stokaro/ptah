package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// Each table is written to a file of its own. A table's file name lower-cases
// its qualified name, so "Docs" and docs derive one, and a table called enums
// derives the name of the enum file. Written under one name, the later file
// replaces the earlier on disk and a table disappears from the output
// (stokaro/ptah#3647).
func TestRender_PerTableFileNames_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		database schemamodel.Database
		want     []string
	}{
		{
			name: "two tables whose qualified names lower-case alike",
			database: schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "Docs", Schema: "app", StructName: "Docs"},
					{Name: "docs", Schema: "app", StructName: "Docs2"},
				},
				Fields: []schemamodel.Field{
					{StructName: "Docs", Name: "a", Type: "integer", FieldName: "A"},
					{StructName: "Docs2", Name: "b", Type: "integer", FieldName: "B"},
				},
			},
			want: []string{"app_docs.go", "app_docs2.go"},
		},
		{
			name: "a table named after the enum file",
			database: schemamodel.Database{
				Enums:  []schemamodel.Enum{{Name: "mood", Values: []string{"ok"}}},
				Tables: []schemamodel.Table{{Name: "enums", StructName: "Enums"}},
				Fields: []schemamodel.Field{{StructName: "Enums", Name: "a", Type: "integer", FieldName: "A"}},
			},
			want: []string{"enums.go", "enums2.go"},
		},
		{
			name: "a table named after the schema objects file",
			database: schemamodel.Database{
				Roles:  []schemamodel.Role{{Name: "reader"}},
				Tables: []schemamodel.Table{{Name: "schema_objects", StructName: "SourceRecords"}},
				Fields: []schemamodel.Field{{StructName: "SourceRecords", Name: "id", Type: "integer", FieldName: "ID"}},
			},
			want: []string{"schema_objects.go", "schema_objects2.go"},
		},
		{
			name: "a table whose file the annotation reader would skip",
			database: schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "load_test", StructName: "LoadTest"}},
				Fields: []schemamodel.Field{{StructName: "LoadTest", Name: "id", Type: "integer", FieldName: "ID"}},
			},
			want: []string{"load_test2.go"},
		},
		{
			name: "a table that already has the changed name",
			database: schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "load_test", StructName: "LoadTest"},
					{Name: "load_test2", StructName: "LoadTest2"},
				},
				Fields: []schemamodel.Field{
					{StructName: "LoadTest", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "LoadTest2", Name: "id", Type: "integer", FieldName: "ID"},
				},
			},
			want: []string{"load_test2.go", "load_test22.go"},
		},
		{
			name: "tables whose files would compile for one target only",
			database: schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "build_linux", StructName: "BuildLinux"},
					{Name: "sizes_arm64", StructName: "SizesArm64"},
					{Name: "x_windows_amd64", StructName: "XWindowsAmd64"},
				},
				Fields: []schemamodel.Field{
					{StructName: "BuildLinux", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "SizesArm64", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "XWindowsAmd64", Name: "id", Type: "integer", FieldName: "ID"},
				},
			},
			want: []string{"build_linux2.go", "sizes_arm642.go", "x_windows_amd642.go"},
		},
		{
			name: "tables whose names only resemble a limited file",
			database: schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "linux", StructName: "Linux"},
					{Name: "linux_hosts", StructName: "LinuxHosts"},
					{Name: "test", StructName: "Test"},
					{Name: "tests_unix", StructName: "TestsUnix"},
				},
				Fields: []schemamodel.Field{
					{StructName: "Linux", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "LinuxHosts", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "Test", Name: "id", Type: "integer", FieldName: "ID"},
					{StructName: "TestsUnix", Name: "id", Type: "integer", FieldName: "ID"},
				},
			},
			want: []string{"linux.go", "linux_hosts.go", "test.go", "tests_unix.go"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := goschematogo.Render(c.Context(), &test.database, goschematogo.Options{Annotations: builtintest.Annotations(), PerTable: true})

			c.Assert(err, qt.IsNil)
			c.Assert(fileNames(files), qt.DeepEquals, test.want)
		})
	}
}
