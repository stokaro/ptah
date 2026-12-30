package goschema_test

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/goannotationsource"
)

func TestParseDir_ExtensionMerging(t *testing.T) {
	c := qt.New(t)

	// Create temporary directory structure
	tmpDir := c.TempDir()
	modelsDir := filepath.Join(tmpDir, "models")
	err := os.MkdirAll(modelsDir, 0755)
	c.Assert(err, qt.IsNil)

	// Create extensions.go file
	extensionsContent := `package models

//ptah:schema:extension name="pg_trgm" if_not_exists="true" comment="Enable trigram similarity search"
//ptah:schema:extension name="btree_gin" if_not_exists="true" comment="Enable GIN indexes on btree types"
type DatabaseExtensions struct{}`

	err = os.WriteFile(filepath.Join(modelsDir, "extensions.go"), []byte(extensionsContent), 0600)
	c.Assert(err, qt.IsNil)

	// Create entities.go file
	entitiesContent := `package models

import "time"

//ptah:schema:table name="products"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string

	//ptah:schema:field name="tags" type="JSONB"
	Tags []string

	//ptah:schema:field name="deleted_at" type="TIMESTAMP"
	DeletedAt *time.Time
}

type ProductIndexes struct {
	//ptah:schema:index name="idx_product_tags" fields="tags" type="GIN" table="products"
	_ int

	//ptah:schema:index name="idx_product_name_trgm" fields="name" type="GIN" ops="gin_trgm_ops" table="products"
	_ int
}`

	err = os.WriteFile(filepath.Join(modelsDir, "entities.go"), []byte(entitiesContent), 0600)
	c.Assert(err, qt.IsNil)

	// Parse directory
	result, err := goschema.ParseDir(extensionOwners, modelsDir)
	c.Assert(err, qt.IsNil)

	// Verify the extensions of both files reach their owner
	c.Assert(pgextension.Names(result.FeatureObjects), qt.DeepEquals, []string{"btree_gin", "pg_trgm"})
	c.Assert(declaredExtension(c, result, "btree_gin"), qt.DeepEquals,
		&pgextension.DesiredExtension{IfNotExists: true, Comment: "Enable GIN indexes on btree types"})
	c.Assert(declaredExtension(c, result, "pg_trgm"), qt.DeepEquals,
		&pgextension.DesiredExtension{IfNotExists: true, Comment: "Enable trigram similarity search"})

	// Verify other entities are also merged
	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Name, qt.Equals, "products")
	c.Assert(result.Indexes, qt.HasLen, 2)
	c.Assert(result.Fields, qt.HasLen, 4)
}

func TestParseDir_FileFiltering(t *testing.T) {
	tests := []struct {
		name           string
		files          map[string]string
		expectedTables int
		expectedFields int
	}{
		{
			name: "excludes test files",
			files: map[string]string{
				"entity.go": `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"entity_test.go": `package test
//ptah:schema:table name="test_users"
type TestUser struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 1, // Only entity.go should be parsed
			expectedFields: 1,
		},
		{
			name: "excludes vendor directories",
			files: map[string]string{
				"entity.go": `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"vendor/lib/entity.go": `package lib
//ptah:schema:table name="vendor_users"
type VendorUser struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 1, // Only non-vendor file should be parsed
			expectedFields: 1,
		},
		{
			name: "excludes non-go files",
			files: map[string]string{
				"entity.go": `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"README.md":   "# Documentation",
				"config.json": `{"key": "value"}`,
				"script.sh":   "#!/bin/bash\necho 'hello'",
			},
			expectedTables: 1, // Only .go file should be parsed
			expectedFields: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create temporary directory
			tmpDir := c.TempDir()

			// Create all test files
			for filename, content := range tt.files {
				fullPath := filepath.Join(tmpDir, filename)
				dir := filepath.Dir(fullPath)
				err := os.MkdirAll(dir, 0755)
				c.Assert(err, qt.IsNil)
				err = os.WriteFile(fullPath, []byte(content), 0600)
				c.Assert(err, qt.IsNil)
			}

			// Parse directory
			result, err := goschema.ParseDir(rowSecurityOwners, tmpDir)
			c.Assert(err, qt.IsNil)

			// Verify filtering worked correctly
			c.Assert(result.Tables, qt.HasLen, tt.expectedTables)
			c.Assert(result.Fields, qt.HasLen, tt.expectedFields)
		})
	}
}

func TestParseDir_MultipleFileTypes(t *testing.T) {
	c := qt.New(t)

	// Create temporary directory structure
	tmpDir := c.TempDir()
	err := os.MkdirAll(filepath.Join(tmpDir, "subdir"), 0755)
	c.Assert(err, qt.IsNil)

	// Create files with different entity types
	files := map[string]string{
		"extensions.go": `package test
//ptah:schema:extension name="pg_trgm" if_not_exists="true"
type DatabaseExtensions struct{}`,

		"tables.go": `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string
	//ptah:schema:field name="status" type="ENUM" enum="active,inactive,pending" not_null="true"
	Status string
}`,

		"indexes.go": `package test
type UserIndexes struct {
	//ptah:schema:index name="idx_users_name" fields="name" table="users"
	_ int
}`,

		"subdir/more_entities.go": `package test
//ptah:schema:table name="products"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
	}

	for filename, content := range files {
		fullPath := filepath.Join(tmpDir, filename)
		err := os.WriteFile(fullPath, []byte(content), 0600)
		c.Assert(err, qt.IsNil)
	}

	// Parse directory recursively
	result, err := goschema.ParseDir(extensionOwners, tmpDir)
	c.Assert(err, qt.IsNil)

	// Verify all entity types are merged correctly
	c.Assert(pgextension.Names(result.FeatureObjects), qt.DeepEquals, []string{"pg_trgm"})

	c.Assert(result.Enums, qt.HasLen, 1)
	c.Assert(result.Enums[0].Name, qt.Equals, "enum_user_status") // Auto-generated enum name

	c.Assert(result.Tables, qt.HasLen, 2)
	tableNames := []string{result.Tables[0].Name, result.Tables[1].Name}
	c.Assert(tableNames, qt.Contains, "users")
	c.Assert(tableNames, qt.Contains, "products")

	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].Name, qt.Equals, "idx_users_name")

	c.Assert(result.Fields, qt.HasLen, 4) // 3 from users, 1 from products
}

func TestParseDir_ErrorHandling(t *testing.T) {
	tests := []struct {
		name        string
		rootDir     string
		expectError bool
	}{
		{
			name:        "non-existent directory",
			rootDir:     "/non/existent/directory",
			expectError: true,
		},
		{
			name:        "empty directory",
			rootDir:     "", // Will be set to empty temp dir
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			rootDir := tt.rootDir
			if rootDir == "" {
				rootDir = c.TempDir() // Empty directory
			}

			result, err := goschema.ParseDir(rowSecurityOwners, rootDir)

			if tt.expectError {
				c.Assert(err, qt.IsNotNil)
				c.Assert(result, qt.IsNil)
			} else {
				c.Assert(err, qt.IsNil)
				c.Assert(result, qt.IsNotNil)
				// Empty directory should return empty but valid result
				c.Assert(result.Tables, qt.HasLen, 0)
				c.Assert(result.FeatureObjects.Len(), qt.Equals, 0)
				c.Assert(result.Dependencies, qt.IsNotNil)
			}
		})
	}
}

func TestParseDir_InvalidFieldAttributeReturnsError(t *testing.T) {
	c := qt.New(t)

	rootDir := c.TempDir()
	source := `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="int" bogus="y"
	ID int64
}
`
	err := os.WriteFile(filepath.Join(rootDir, "user.go"), []byte(source), 0o600)
	c.Assert(err, qt.IsNil)

	result, err := goschema.ParseDir(rowSecurityOwners, rootDir)
	c.Assert(result, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `read Go schema from .+: user\.go:5: unknown annotation attribute "bogus" on //ptah:schema:field at User\.ID`)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnknownAttribute)

	var parseErr *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &parseErr)
	c.Assert(parseErr.File, qt.Equals, "user.go")
	c.Assert(parseErr.Line, qt.Equals, 5)
	c.Assert(parseErr.Directive, qt.Equals, "ptah:schema:field")
	c.Assert(parseErr.Attribute, qt.Equals, "bogus")
}

func TestParseDir_MultipleInvalidFieldAttributesReturnsJoinedError(t *testing.T) {
	c := qt.New(t)

	rootDir := c.TempDir()
	first := `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="int" bogus="y"
	ID int64
}
`
	second := `package models

//ptah:schema:table name="posts"
type Post struct {
	//ptah:schema:field name="id" type="int" wrong="y"
	ID int64
}
`
	err := os.WriteFile(filepath.Join(rootDir, "user.go"), []byte(first), 0o600)
	c.Assert(err, qt.IsNil)
	err = os.WriteFile(filepath.Join(rootDir, "post.go"), []byte(second), 0o600)
	c.Assert(err, qt.IsNil)

	result, err := goschema.ParseDir(rowSecurityOwners, rootDir)
	c.Assert(result, qt.IsNil)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnknownAttribute)
	c.Assert(err.Error(), qt.Contains, `unknown annotation attribute "bogus"`)
	c.Assert(err.Error(), qt.Contains, `unknown annotation attribute "wrong"`)
}

func TestParseDir_SyntaxErrorReturnsError(t *testing.T) {
	c := qt.New(t)

	rootDir := c.TempDir()
	err := os.WriteFile(filepath.Join(rootDir, "broken.go"), []byte("package models\nfunc broken("), 0o600)
	c.Assert(err, qt.IsNil)

	result, err := goschema.ParseDir(rowSecurityOwners, rootDir)
	c.Assert(result, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `.*parse Go source "broken.go":.*`)
}

func TestParseDir_Deduplication(t *testing.T) {
	c := qt.New(t)

	// Create temporary directory
	tmpDir := c.TempDir()

	// Create files with duplicate entities (same table defined in multiple files)
	file1Content := `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string
}`

	file2Content := `package test
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
	//ptah:schema:field name="email" type="VARCHAR(255)" unique="true"
	Email string
}`

	err := os.WriteFile(filepath.Join(tmpDir, "file1.go"), []byte(file1Content), 0600)
	c.Assert(err, qt.IsNil)
	err = os.WriteFile(filepath.Join(tmpDir, "file2.go"), []byte(file2Content), 0600)
	c.Assert(err, qt.IsNil)

	// Parse directory
	result, err := goschema.ParseDir(rowSecurityOwners, tmpDir)
	c.Assert(err, qt.IsNil)

	// Verify deduplication worked
	c.Assert(result.Tables, qt.HasLen, 1) // Should have only one "users" table

	// Verify all fields are merged (should have id, name, email)
	userFields := make([]schemamodel.Field, 0)
	for _, field := range result.Fields {
		if field.StructName == "User" {
			userFields = append(userFields, field)
		}
	}
	c.Assert(userFields, qt.HasLen, 3)

	fieldNames := make([]string, 0)
	for _, field := range userFields {
		fieldNames = append(fieldNames, field.Name)
	}
	c.Assert(fieldNames, qt.Contains, "id")
	c.Assert(fieldNames, qt.Contains, "name")
	c.Assert(fieldNames, qt.Contains, "email")
}

// createTestFS creates an in-memory test filesystem with the given files.
//
// This helper function creates a fstest.MapFS that can be used for testing
// ParseFS without requiring actual files on disk. This provides fast,
// isolated testing that doesn't depend on the host filesystem.
//
// Parameters:
//   - files: A map of file paths to file contents
//
// Returns:
//   - fs.FS: An in-memory filesystem containing the specified files
func grantByOnSequence(grants []schemamodel.Grant, sequenceName string) schemamodel.Grant {
	for _, grant := range grants {
		if grant.OnSequence == sequenceName {
			return grant
		}
	}
	return schemamodel.Grant{}
}

func createTestFS(files map[string]string) fs.FS {
	fsys := make(fstest.MapFS)
	for path, content := range files {
		fsys[path] = &fstest.MapFile{
			Data: []byte(content),
		}
	}
	return fsys
}

type countingFS struct {
	fsys           fs.FS
	openGoFiles    int
	maxOpenGoFiles int
}

func (c *countingFS) Open(name string) (fs.File, error) {
	file, err := c.fsys.Open(name)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(name, ".go") {
		return file, nil
	}

	c.openGoFiles++
	c.maxOpenGoFiles = max(c.maxOpenGoFiles, c.openGoFiles)

	return &countingFile{
		File: file,
		onClose: func() {
			c.openGoFiles--
		},
	}, nil
}

type countingFile struct {
	fs.File
	onClose func()
	closed  bool
}

func (f *countingFile) Close() error {
	err := f.File.Close()
	if !f.closed {
		f.closed = true
		f.onClose()
	}
	return err
}

func TestParseFS_ClosesFilesDuringWalk(t *testing.T) {
	c := qt.New(t)

	files := make(map[string]string)
	for i := range 100 {
		files[fmt.Sprintf("model_%03d.go", i)] = fmt.Sprintf(`package models

//ptah:schema:table name="table_%03d"
type Model%03d struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}
`, i, i)
	}

	fsys := &countingFS{fsys: createTestFS(files)}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(result.Tables, qt.HasLen, 100)
	c.Assert(fsys.openGoFiles, qt.Equals, 0)
	c.Assert(fsys.maxOpenGoFiles, qt.Equals, 1)
}

func TestParseFS_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		files          map[string]string
		rootDir        string
		expectedTables int
		expectedFields int
		expectedEnums  int
		checkTables    []string
		checkFields    []string
	}{
		{
			name: "single file with basic table",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users" comment="User accounts"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true" unique="true"
	Email string

	//ptah:schema:field name="name" type="VARCHAR(100)" not_null="true"
	Name string
}`,
			},
			rootDir:        ".",
			expectedTables: 1,
			expectedFields: 3,
			expectedEnums:  0,
			checkTables:    []string{"users"},
			checkFields:    []string{"id", "email", "name"},
		},
		{
			name: "multiple files with dependencies",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string
}`,
				"article.go": `package models

//ptah:schema:table name="articles"
type Article struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="title" type="VARCHAR(255)" not_null="true"
	Title string

	//ptah:schema:field name="user_id" type="INT" not_null="true" foreign="users(id)"
	UserID int64
}`,
			},
			rootDir:        ".",
			expectedTables: 2,
			expectedFields: 5,
			expectedEnums:  0,
			checkTables:    []string{"users", "articles"},
			checkFields:    []string{"id", "email", "title", "user_id"},
		},
		{
			name: "nested directory structure",
			files: map[string]string{
				"models/user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"models/auth/session.go": `package auth

//ptah:schema:table name="sessions"
type Session struct {
	//ptah:schema:field name="id" type="VARCHAR(255)" primary="true"
	ID string

	//ptah:schema:field name="user_id" type="INT" foreign="users(id)"
	UserID int64
}`,
			},
			rootDir:        ".",
			expectedTables: 2,
			expectedFields: 3,
			expectedEnums:  0,
			checkTables:    []string{"users", "sessions"},
			checkFields:    []string{"id", "user_id"},
		},
		{
			name: "with enums and extensions",
			files: map[string]string{
				"models.go": `package models

//ptah:schema:extension name="uuid-ossp" comment="UUID generation functions"
//ptah:schema:table name="products"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="status" type="ENUM" enum="active,inactive,discontinued" not_null="true"
	Status string
}`,
			},
			rootDir:        ".",
			expectedTables: 1,
			expectedFields: 2,
			expectedEnums:  1,
			checkTables:    []string{"products"},
			checkFields:    []string{"id", "status"},
		},
		{
			name: "empty directory",
			files: map[string]string{
				"README.md": "# Empty project",
			},
			rootDir:        ".",
			expectedTables: 0,
			expectedFields: 0,
			expectedEnums:  0,
			checkTables:    make([]string, 0),
			checkFields:    make([]string, 0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, tt.rootDir)
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check counts
			c.Assert(result.Tables, qt.HasLen, tt.expectedTables)
			c.Assert(result.Fields, qt.HasLen, tt.expectedFields)
			c.Assert(result.Enums, qt.HasLen, tt.expectedEnums)

			// Check specific tables exist
			tableNames := make(map[string]bool)
			for _, table := range result.Tables {
				tableNames[table.Name] = true
			}
			for _, expectedTable := range tt.checkTables {
				c.Assert(tableNames[expectedTable], qt.IsTrue, qt.Commentf("Expected table %s not found", expectedTable))
			}

			// Check specific fields exist
			fieldNames := make(map[string]bool)
			for _, field := range result.Fields {
				fieldNames[field.Name] = true
			}
			for _, expectedField := range tt.checkFields {
				c.Assert(fieldNames[expectedField], qt.IsTrue, qt.Commentf("Expected field %s not found", expectedField))
			}

			// Verify result structure is properly initialized
			c.Assert(result.Dependencies, qt.IsNotNil)
			c.Assert(result.FunctionDependencies, qt.IsNotNil)
			c.Assert(result.SelfReferencingForeignKeys, qt.IsNotNil)
		})
	}
}

func TestParseFS_FileFiltering(t *testing.T) {
	tests := []struct {
		name           string
		files          map[string]string
		expectedTables int
		expectedFields int
	}{
		{
			name: "excludes test files",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"user_test.go": `package models

//ptah:schema:table name="test_users"
type TestUser struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 1, // Only user.go should be parsed
			expectedFields: 1,
		},
		{
			name: "excludes hidden directories",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				".hidden/model.go": `package hidden

//ptah:schema:table name="hidden_table"
type HiddenModel struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 1,
			expectedFields: 1,
		},
		{
			name: "includes directory containing vendor substring",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"myvendor/model.go": `package myvendor

//ptah:schema:table name="application_table"
type ApplicationModel struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 2,
			expectedFields: 2,
		},
		{
			name: "excludes vendor directories",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"vendor/github.com/example/lib/model.go": `package lib

//ptah:schema:table name="vendor_table"
type VendorModel struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			expectedTables: 1, // Only user.go should be parsed
			expectedFields: 1,
		},
		{
			name: "excludes non-go files",
			files: map[string]string{
				"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"README.md":   "# Documentation",
				"config.json": `{"database": "postgres"}`,
				"script.sh":   "#!/bin/bash\necho 'hello'",
				"data.txt":    "some data",
			},
			expectedTables: 1, // Only user.go should be parsed
			expectedFields: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check counts
			c.Assert(result.Tables, qt.HasLen, tt.expectedTables)
			c.Assert(result.Fields, qt.HasLen, tt.expectedFields)
		})
	}
}

func TestParseDir_HappyPath_UsesSharedFileFiltering(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	files := []struct {
		name string
		data string
	}{
		{
			name: ".generated.go",
			data: "package models\n\n//ptah:schema:table name=\"generated\"\ntype Generated struct{}\n",
		},
		{
			name: "myvendor/model.go",
			data: "package myvendor\n\n//ptah:schema:table name=\"included\"\ntype Included struct{}\n",
		},
		{
			name: ".hidden/model.go",
			data: "package hidden\n\n//ptah:schema:table name=\"hidden\"\ntype Hidden struct{}\n",
		},
		{
			name: "vendor/model.go",
			data: "package vendor\n\n//ptah:schema:table name=\"vendored\"\ntype Vendored struct{}\n",
		},
		{
			name: "model_test.go",
			data: "package models_test\n\n//ptah:schema:table name=\"test_table\"\ntype TestModel struct{}\n",
		},
	}
	for _, file := range files {
		path := filepath.Join(root, file.name)
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o755), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(file.data), 0o600), qt.IsNil)
	}

	result, err := goschema.ParseDir(rowSecurityOwners, root)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Tables, qt.HasLen, 2)
	c.Assert(result.Tables[0].Name, qt.Equals, "generated")
	c.Assert(result.Tables[1].Name, qt.Equals, "included")
}

func TestParseFS_HappyPath_ParsesCapturedSourceBytes(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "model.go")
	c.Assert(os.WriteFile(
		source,
		[]byte("package models\n\n//ptah:schema:table name=\"captured\"\ntype Captured struct{}\n"),
		0o600,
	), qt.IsNil)
	snapshot, err := goannotationsource.Capture(root)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(
		source,
		[]byte("package models\n\n//ptah:schema:table name=\"live\"\ntype Live struct{}\n"),
		0o600,
	), qt.IsNil)

	result, err := goschema.ParseFS(rowSecurityOwners, snapshot.FS(), ".")

	c.Assert(err, qt.IsNil)
	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Name, qt.Equals, "captured")
}

func TestParseFS_FailurePath_RejectsSelectedNonRegularSources(t *testing.T) {
	tests := []struct {
		name    string
		mode    fs.FileMode
		wantErr string
	}{
		{
			name:    "symlink",
			mode:    fs.ModeSymlink,
			wantErr: "refuse to parse symlinked Go source model.go",
		},
		{
			name:    "named pipe",
			mode:    fs.ModeNamedPipe,
			wantErr: "refuse to parse non-regular Go source model.go",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{
				"model.go": &fstest.MapFile{Mode: test.mode},
			}

			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(result, qt.IsNil)
		})
	}
}

func TestParseFS_ErrorCases(t *testing.T) {
	tests := []struct {
		name        string
		fsys        fs.FS
		rootDir     string
		expectError bool
		errorCheck  func(error) bool
	}{
		{
			name:        "non-existent root directory",
			fsys:        createTestFS(make(map[string]string)),
			rootDir:     "non-existent",
			expectError: true,
			errorCheck:  func(err error) bool { return err != nil },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := goschema.ParseFS(rowSecurityOwners, tt.fsys, tt.rootDir)

			if tt.expectError {
				c.Assert(err, qt.IsNotNil)
				c.Assert(tt.errorCheck(err), qt.IsTrue, qt.Commentf("Error check failed for error: %v", err))
				c.Assert(result, qt.IsNil)
			} else {
				c.Assert(err, qt.IsNil)
				c.Assert(result, qt.IsNotNil)
			}
		})
	}
}

func TestParseFS_SyntaxErrorReturnsError(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
	}{
		{
			name: "invalid go syntax causes panic",
			files: map[string]string{
				"invalid.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
	// Missing closing brace
`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
			c.Assert(result, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, `.*parse Go source "invalid.go":.*`)
		})
	}
}

func TestParseFS_DependencyResolution(t *testing.T) {
	tests := []struct {
		name                    string
		files                   map[string]string
		expectedDependencies    map[string][]string
		expectedSelfReferencing map[string]int
	}{
		{
			name: "simple foreign key dependency",
			files: map[string]string{
				"models.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}

//ptah:schema:table name="articles"
type Article struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="user_id" type="INT" foreign="users(id)"
	UserID int64
}`,
			},
			expectedDependencies: map[string][]string{
				"articles": {"users"},
				"users":    {},
			},
			expectedSelfReferencing: make(map[string]int),
		},
		{
			name: "self-referencing foreign key",
			files: map[string]string{
				"models.go": `package models

//ptah:schema:table name="categories"
type Category struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="parent_id" type="INT" foreign="categories(id)"
	ParentID *int64
}`,
			},
			expectedDependencies: map[string][]string{
				"categories": {},
			},
			expectedSelfReferencing: map[string]int{
				"categories": 1,
			},
		},
		{
			name: "complex dependency chain",
			files: map[string]string{
				"models.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}

//ptah:schema:table name="categories"
type Category struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}

//ptah:schema:table name="products"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="category_id" type="INT" foreign="categories(id)"
	CategoryID int64
}

//ptah:schema:table name="orders"
type Order struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="user_id" type="INT" foreign="users(id)"
	UserID int64

	//ptah:schema:field name="product_id" type="INT" foreign="products(id)"
	ProductID int64
}`,
			},
			expectedDependencies: map[string][]string{
				"users":      {},
				"categories": {},
				"products":   {"categories"},
				"orders":     {"users", "products"},
			},
			expectedSelfReferencing: make(map[string]int),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check dependencies
			for table, expectedDeps := range tt.expectedDependencies {
				actualDeps := result.Dependencies[table]
				c.Assert(actualDeps, qt.DeepEquals, expectedDeps, qt.Commentf("Dependencies for table %s", table))
			}

			// Check self-referencing foreign keys
			for table, expectedCount := range tt.expectedSelfReferencing {
				actualSelfRefs := result.SelfReferencingForeignKeys[table]
				c.Assert(actualSelfRefs, qt.HasLen, expectedCount, qt.Commentf("Self-referencing FKs for table %s", table))
			}
		})
	}
}

func TestParseFS_Deduplication(t *testing.T) {
	tests := []struct {
		name           string
		files          map[string]string
		expectedTables int
		expectedFields int
	}{
		{
			name: "duplicate table definitions",
			files: map[string]string{
				"user1.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string
}`,
				"user2.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string
}`,
			},
			expectedTables: 1, // Should be deduplicated
			expectedFields: 2, // Should be deduplicated
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check counts after deduplication
			c.Assert(result.Tables, qt.HasLen, tt.expectedTables)
			c.Assert(result.Fields, qt.HasLen, tt.expectedFields)

			// Verify no duplicate table names
			tableNames := make(map[string]int)
			for _, table := range result.Tables {
				tableNames[table.Name]++
			}
			for name, count := range tableNames {
				c.Assert(count, qt.Equals, 1, qt.Commentf("Table %s should appear only once", name))
			}
		})
	}
}

func TestParseFS_EmbeddedFields(t *testing.T) {
	tests := []struct {
		name                    string
		files                   map[string]string
		expectedEmbeddedFields  int
		expectedProcessedFields int
	}{
		{
			name: "embedded struct fields",
			files: map[string]string{
				"models.go": `package models

type BaseModel struct {
	//ptah:schema:field name="created_at" type="TIMESTAMP" not_null="true"
	CreatedAt string

	//ptah:schema:field name="updated_at" type="TIMESTAMP"
	UpdatedAt string
}

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string

	//ptah:embedded mode="inline"
	BaseModel
}`,
			},
			expectedEmbeddedFields:  1,
			expectedProcessedFields: 6, // BaseModel.created_at, BaseModel.updated_at, User.id, User.email, User.created_at, User.updated_at
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check embedded fields
			c.Assert(result.EmbeddedFields, qt.HasLen, tt.expectedEmbeddedFields)

			// Check that embedded fields are processed into regular fields
			c.Assert(result.Fields, qt.HasLen, tt.expectedProcessedFields)
		})
	}
}

func TestParseFS_RealFilesystem(t *testing.T) {
	c := qt.New(t)

	// Test using the existing stubs directory which we know works
	result, err := goschema.ParseFS(rowSecurityOwners, os.DirFS("../../internal/stubs"), ".")
	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.IsNotNil)

	// Should find the same number of tables as ParseDir
	c.Assert(len(result.Tables) > 0, qt.IsTrue)
	c.Assert(len(result.Fields) > 0, qt.IsTrue)

	// Verify dependency resolution works
	c.Assert(result.Dependencies, qt.IsNotNil)
}

func TestParseFS_PostgreSQLFeatures(t *testing.T) {
	tests := []struct {
		name                string
		files               map[string]string
		expectedExtensions  int
		expectedFunctions   int
		expectedRLSPolicies int
		expectedRoles       int
	}{
		{
			name: "postgresql extensions and functions",
			files: map[string]string{
				"models.go": `package models

//ptah:schema:extension name="uuid-ossp" comment="UUID generation functions"
//ptah:schema:extension name="pg_trgm" comment="Trigram matching"
type DatabaseExtensions struct{}

//ptah:schema:function name="update_timestamp" params="" returns="TRIGGER" language="plpgsql" body="BEGIN NEW.updated_at = NOW(); RETURN NEW; END;"
//ptah:schema:role name="app_user" login="true" password="encrypted_password"
//ptah:schema:rls:enable table="users" comment="Enable RLS for users"
//ptah:schema:rls:policy name="user_policy" table="users" for="ALL" to="app_user" using="user_id = current_user_id()"
//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string
}`,
			},
			expectedExtensions:  2,
			expectedFunctions:   1,
			expectedRLSPolicies: 1,
			expectedRoles:       1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(extensionOwners, fsys, ".")
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check PostgreSQL features
			c.Assert(pgextension.Names(result.FeatureObjects), qt.HasLen, tt.expectedExtensions)
			c.Assert(result.Functions, qt.HasLen, tt.expectedFunctions)
			c.Assert(ownerPolicies(c, result), qt.HasLen, tt.expectedRLSPolicies)
			c.Assert(result.Roles, qt.HasLen, tt.expectedRoles)

			// Verify specific content
			if tt.expectedExtensions > 0 {
				c.Assert(pgextension.Names(result.FeatureObjects), qt.DeepEquals, []string{"pg_trgm", "uuid-ossp"})
			}

			if tt.expectedFunctions > 0 {
				c.Assert(result.Functions[0].Name, qt.Equals, "update_timestamp")
				c.Assert(result.Functions[0].Language, qt.Equals, "plpgsql")
			}

			if tt.expectedRoles > 0 {
				c.Assert(result.Roles[0].Name, qt.Equals, "app_user")
				c.Assert(result.Roles[0].Login, qt.IsTrue)
			}
		})
	}
}

func TestParseFS_EdgeCases(t *testing.T) {
	tests := []struct {
		name           string
		files          map[string]string
		rootDir        string
		expectedTables int
		expectedFields int
	}{
		{
			name: "empty go files",
			files: map[string]string{
				"empty.go": `package models`,
			},
			rootDir:        ".",
			expectedTables: 0,
			expectedFields: 0,
		},
		{
			name: "go files without schema annotations",
			files: map[string]string{
				"regular.go": `package models

type RegularStruct struct {
	ID int64
	Name string
}

func SomeFunction() {
	// Regular Go code
}`,
			},
			rootDir:        ".",
			expectedTables: 0,
			expectedFields: 0,
		},
		{
			name: "mixed content with and without annotations",
			files: map[string]string{
				"mixed.go": `package models

// Regular struct without annotations
type RegularStruct struct {
	ID int64
	Name string
}

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}

// Another regular struct
type AnotherStruct struct {
	Value string
}`,
			},
			rootDir:        ".",
			expectedTables: 1,
			expectedFields: 1,
		},
		{
			name: "deeply nested directory structure",
			files: map[string]string{
				"a/b/c/d/e/deep.go": `package deep

//ptah:schema:table name="deep_table"
type DeepTable struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			rootDir:        ".",
			expectedTables: 1,
			expectedFields: 1,
		},
		{
			name: "parsing from subdirectory",
			files: map[string]string{
				"models/user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
				"other/other.go": `package other

//ptah:schema:table name="other_table"
type OtherTable struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64
}`,
			},
			rootDir:        "models",
			expectedTables: 1, // Only models/user.go should be parsed
			expectedFields: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Create test filesystem
			fsys := createTestFS(tt.files)

			// Parse filesystem
			result, err := goschema.ParseFS(rowSecurityOwners, fsys, tt.rootDir)
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)

			// Check counts
			c.Assert(result.Tables, qt.HasLen, tt.expectedTables)
			c.Assert(result.Fields, qt.HasLen, tt.expectedFields)
		})
	}
}

// TestParseFS_CompareWithParseDir verifies that ParseFS produces the same results as ParseDir
func TestParseFS_CompareWithParseDir(t *testing.T) {
	c := qt.New(t)

	// Parse using ParseDir (existing functionality)
	resultDir, err := goschema.ParseDir(rowSecurityOwners, "../../internal/stubs")
	c.Assert(err, qt.IsNil)

	// Parse using ParseFS with os.DirFS
	resultFS, err := goschema.ParseFS(rowSecurityOwners, os.DirFS("../../internal/stubs"), ".")
	c.Assert(err, qt.IsNil)

	// Results should be identical
	c.Assert(resultFS.Tables, qt.HasLen, len(resultDir.Tables))
	c.Assert(resultFS.Fields, qt.HasLen, len(resultDir.Fields))
	c.Assert(resultFS.Indexes, qt.HasLen, len(resultDir.Indexes))
	c.Assert(resultFS.Enums, qt.HasLen, len(resultDir.Enums))
	c.Assert(resultFS.EmbeddedFields, qt.HasLen, len(resultDir.EmbeddedFields))

	// Compare table names
	tableDirNames := make(map[string]bool)
	for _, table := range resultDir.Tables {
		tableDirNames[table.Name] = true
	}

	tableFSNames := make(map[string]bool)
	for _, table := range resultFS.Tables {
		tableFSNames[table.Name] = true
	}

	c.Assert(tableFSNames, qt.DeepEquals, tableDirNames)
}

// BenchmarkParseFS_SmallProject benchmarks ParseFS performance on a small project
func BenchmarkParseFS_SmallProject(b *testing.B) {
	files := map[string]string{
		"user.go": `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string
}`,
		"product.go": `package models

//ptah:schema:table name="products"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string

	//ptah:schema:field name="user_id" type="INT" foreign="users(id)"
	UserID int64
}`,
	}

	fsys := createTestFS(files)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
		if err != nil {
			b.Fatalf("ParseFS failed: %v", err)
		}
	}
}

// TestParseDir_SchemaObjectsAndGrants verifies that ParseDir (and thus ParseFS
// used by CLI) returns every Database slice collection populated by Go
// annotations. This is the core repro for #279 and also exercises cross-file
// duplicate no-ops.
func TestParseDir_SchemaObjectsAndGrants(t *testing.T) {
	c := qt.New(t)

	fixtureDir := "../../integration/internal/fixtures/entities/023-go-annotations-objects"

	result, err := goschema.ParseDir(extensionOwners, fixtureDir)
	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.IsNotNil)

	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Name, qt.Equals, "users")

	c.Assert(len(result.Fields) > 0, qt.IsTrue)
	c.Assert(result.Indexes, qt.HasLen, 1)
	c.Assert(result.Indexes[0].Name, qt.Equals, "idx_users_email")
	c.Assert(result.Enums, qt.HasLen, 1)
	c.Assert(result.Enums[0].Name, qt.Equals, "enum_user_status")
	c.Assert(result.EmbeddedFields, qt.HasLen, 1)
	c.Assert(result.EmbeddedFields[0].EmbeddedTypeName, qt.Equals, "UserMetadata")
	c.Assert(pgextension.Names(result.FeatureObjects), qt.DeepEquals, []string{"pg_trgm"})
	c.Assert(result.Functions, qt.HasLen, 1)
	c.Assert(result.Functions[0].Name, qt.Equals, "get_fixture_tenant_id")

	c.Assert(result.Views, qt.HasLen, 1, qt.Commentf("view should be populated via ParseDir; got 0 (was the #279 bug)"))
	c.Assert(result.Views[0].Name, qt.Equals, "active_users")
	c.Assert(result.Views[0].Comment, qt.Equals, "Active users view")

	c.Assert(result.MaterializedViews, qt.HasLen, 1)
	c.Assert(result.MaterializedViews[0].Name, qt.Equals, "user_stats")

	c.Assert(result.Triggers, qt.HasLen, 1)
	c.Assert(result.Triggers[0].Name, qt.Equals, "users_set_updated_at")

	c.Assert(slices.Collect(maps.Keys(ownerPolicies(c, result))), qt.DeepEquals, []string{"public.users.users_tenant_policy"})
	c.Assert(slices.Collect(maps.Keys(ownerSwitches(c, result))), qt.DeepEquals, []string{"users"})

	c.Assert(result.Grants, qt.HasLen, 4, qt.Commentf("table grant, grant-option table grant, schema grant, and sequence grant"))
	c.Assert(result.Constraints, qt.HasLen, 1)
	c.Assert(result.Constraints[0].Name, qt.Equals, "users_email_check")

	c.Assert(result.Sequences, qt.HasLen, 1)
	c.Assert(result.Sequences[0].Name, qt.Equals, "fixture_order_seq")
	c.Assert(result.Sequences[0].AsType, qt.Equals, "bigint")

	sequenceGrant := grantByOnSequence(result.Grants, "fixture_order_seq")
	c.Assert(sequenceGrant.OnSequence, qt.Equals, "fixture_order_seq")
	c.Assert(sequenceGrant.Privileges, qt.DeepEquals, []string{"USAGE", "SELECT"})

	c.Assert(result.Roles, qt.HasLen, 1)
	c.Assert(result.Roles[0].Name, qt.Equals, "fixture_app_user")
}

func TestParseDir_AllIntegrationFixturesRemainParsable(t *testing.T) {
	c := qt.New(t)

	fixtureDirs, err := filepath.Glob("../../integration/internal/fixtures/entities/*")
	c.Assert(err, qt.IsNil)
	c.Assert(fixtureDirs, qt.Not(qt.HasLen), 0)

	for _, fixtureDir := range fixtureDirs {
		t.Run(filepath.Base(fixtureDir), func(t *testing.T) {
			c := qt.New(t)
			result, err := goschema.ParseDir(rowSecurityOwners, fixtureDir)
			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.IsNotNil)
		})
	}
}

// TestParseDir_ReflectionGuard is the future-proof guard required by #279.
// It uses reflection over Database to enumerate all slice fields, runs ParseSource
// on the comprehensive fixtures, then ParseDir on the same fixtures, and asserts
// that every Database slice is both covered by a fixture and survives the
// ParseFS append path used by ParseDir.
// Merge uses general reflection over all slice fields from ParseSource results (no hard-coded list).
//
// skipped. A YDB topic, a YDB coordination node, a YDB async replication and
// a transfer, secret, external data source and external table are refused by every target but YDB, so each has a fixture of
// its own, and the guard reads every fixture. Row-level security the shared
// model keeps is scoped to SQL Server, which no PostgreSQL fixture declares,
// so it has a test fixture of its own.
func TestParseDir_ReflectionGuard(t *testing.T) {
	c := qt.New(t)

	// Fixture 023 carries every object kind a PostgreSQL render takes,
	// refused or skipped. A YDB topic, and a YDB resource pool with its
	// classifier, are refused by every target but YDB, so each has a fixture
	// of its own, and the guard reads all three.
	fixtureDirs := []string{
		"../../integration/internal/fixtures/entities/023-go-annotations-objects",
		"../../integration/internal/fixtures/entities/048-ydb-topics",
		"../../integration/internal/fixtures/entities/054-ydb-resource-pools",
		"../../integration/internal/fixtures/entities/055-ydb-streaming-queries",
		"../../integration/internal/fixtures/entities/049-ydb-coordination-nodes",
		"../../integration/internal/fixtures/entities/050-ydb-replication",
		"../../integration/internal/fixtures/entities/052-ydb-secrets",
		"../../integration/internal/fixtures/entities/053-ydb-external-sources",
		"testdata/shared-row-security",
	}

	merged := schemamodel.Database{}
	dirMerged := schemamodel.Database{}
	for _, fixtureDir := range fixtureDirs {
		entries, err := os.ReadDir(fixtureDir)
		c.Assert(err, qt.IsNil)
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
				continue
			}
			full := filepath.Join(fixtureDir, e.Name())
			content, err := os.ReadFile(full)
			c.Assert(err, qt.IsNil)
			db := mustParseSource(c, e.Name(), string(content))
			// General reflection merge over ALL slice fields from ParseSource (future-proof, no hard-coded list of 6)
			appendSlices(&merged, db)
		}

		dirDb, err := goschema.ParseDir(rowSecurityOwners, fixtureDir)
		c.Assert(err, qt.IsNil)
		appendSlices(&dirMerged, *dirDb)
	}

	fvMerged := reflect.ValueOf(merged)
	fvDir := reflect.ValueOf(dirMerged)
	for _, name := range annotatedSliceFields(fvMerged.Type()) {
		mLen := fvMerged.FieldByName(name).Len()
		if mLen == 0 {
			c.Fatalf("%s is not exercised by the fixtures; add it to 023-go-annotations-objects, or to the "+
				"YDB fixture of its family for a kind only YDB renders, so the walker append stays covered", name)
		}
		dLen := fvDir.FieldByName(name).Len()
		c.Assert(dLen > 0, qt.IsTrue, qt.Commentf("%s populated by per-file parse (%d) but ParseDir/ParseFS gave %d — missing append in walker.go?", name, mLen, dLen))
	}
	// A field no annotation fills stays empty; an annotation that starts to
	// fill one takes it off notAnnotated.
	for name, reason := range notAnnotated {
		c.Assert(fvMerged.FieldByName(name).Len(), qt.Equals, 0, qt.Commentf("%s: %s", name, reason))
		c.Assert(fvDir.FieldByName(name).Len(), qt.Equals, 0, qt.Commentf("%s: %s", name, reason))
	}
}

// notAnnotated names the slice fields of schemamodel.Database that no Go
// annotation fills, each with the reason.
var notAnnotated = map[string]string{
	"DefinedTypes":     "SQL Server alias and table types are declared in SQL and HCL",
	"FullTextCatalogs": "SQL Server full-text catalogs are declared in SQL and HCL",
	"FullTextIndexes":  "SQL Server full-text indexes are declared in SQL and HCL",
	"Dictionaries":     "ClickHouse dictionaries are declared in SQL and HCL",
	"DeniedGrants":     "no annotation declares a SQL Server DENY; a SQL schema file does",
}

// annotatedSliceFields is the name of each slice field of typ that a Go
// annotation fills.
func annotatedSliceFields(typ reflect.Type) []string {
	var names []string
	for field := range typ.Fields() {
		if _, skipped := notAnnotated[field.Name]; skipped || field.Type.Kind() != reflect.Slice {
			continue
		}
		names = append(names, field.Name)
	}
	return names
}

// appendSlices appends every slice field of src to the same field of dst.
func appendSlices(dst *schemamodel.Database, src schemamodel.Database) {
	fvSrc := reflect.ValueOf(src)
	fvDst := reflect.ValueOf(dst).Elem()
	for j := 0; j < fvSrc.NumField(); j++ {
		if fvSrc.Field(j).Kind() == reflect.Slice {
			dstField := fvDst.Field(j)
			dstField.Set(reflect.AppendSlice(dstField, fvSrc.Field(j)))
		}
	}
}

func TestParseFS_ConflictingDuplicateSchemaObjectsFail(t *testing.T) {
	tests := []struct {
		name     string
		sourceA  string
		sourceB  string
		err      string
		sameHost bool
	}{
		{
			name:    "view body",
			sourceA: `//ptah:schema:view name="active_users" body="SELECT id FROM users"`,
			sourceB: `//ptah:schema:view name="active_users" body="SELECT email FROM users"`,
			err:     `conflicting view "active_users" definitions`,
		},
		{
			name:    "materialized view body",
			sourceA: `//ptah:schema:matview name="user_stats" body="SELECT count(*) FROM users"`,
			sourceB: `//ptah:schema:matview name="user_stats" body="SELECT count(id) FROM users"`,
			err:     `conflicting materialized view "user_stats" definitions`,
		},
		{
			name:    "trigger body",
			sourceA: `//ptah:schema:trigger name="set_updated_at" table="users" timing="BEFORE" event="UPDATE" body="RETURN NEW;"`,
			sourceB: `//ptah:schema:trigger name="set_updated_at" table="users" timing="BEFORE" event="UPDATE" body="NEW.updated_at = NOW(); RETURN NEW;"`,
			err:     `conflicting trigger "set_updated_at" definitions on table "users"`,
		},
		{
			name:     "constraint expression",
			sourceA:  `//ptah:schema:constraint name="users_email_check" type="CHECK" check="email <> ''"`,
			sourceB:  `//ptah:schema:constraint name="users_email_check" type="CHECK" check="length(email) > 3"`,
			err:      `conflicting constraint "users_email_check" definitions in scope "DuplicateHost"`,
			sameHost: true,
		},
		{
			name:    "explicit table constraint expression",
			sourceA: `//ptah:schema:constraint name="users_email_check" type="CHECK" table="users" check="email <> ''"`,
			sourceB: `//ptah:schema:constraint name="users_email_check" type="CHECK" table="users" check="length(email) > 3"`,
			err:     `conflicting constraint "users_email_check" definitions in scope "users"`,
		},
		{
			name:    "role attributes",
			sourceA: `//ptah:schema:role name="app_user" inherit="true"`,
			sourceB: `//ptah:schema:role name="app_user" login="true" inherit="true"`,
			err:     `conflicting role "app_user" definitions on structs FirstHost and SecondHost`,
		},
		{
			name:    "schema comment",
			sourceA: `//ptah:schema:schema name="auth" comment="Authentication schema"`,
			sourceB: `//ptah:schema:schema name="auth" comment="Identity schema"`,
			err:     `conflicting schema "auth" definitions`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			firstHost := "FirstHost"
			secondHost := "SecondHost"
			if tt.sameHost {
				firstHost = "DuplicateHost"
				secondHost = "DuplicateHost"
			}
			fsys := fstest.MapFS{
				"a.go": {Data: []byte("package fixtures\n\n" + tt.sourceA + "\ntype " + firstHost + " struct{}\n")},
				"b.go": {Data: []byte("package fixtures\n\n" + tt.sourceB + "\ntype " + secondHost + " struct{}\n")},
			}

			_, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

			c.Assert(err, qt.ErrorMatches, tt.err)
		})
	}
}

func TestParseFS_IdenticalDuplicateSchemaObjectsAreNoOp(t *testing.T) {
	c := qt.New(t)

	fsys := fstest.MapFS{
		"a.go": {Data: []byte(`package fixtures

//ptah:schema:view name="active_users" body="SELECT id FROM users" comment="first"
type First struct{}
`)},
		"b.go": {Data: []byte(`package fixtures

//ptah:schema:view name="active_users" body="SELECT id FROM users" comment="first"
type Second struct{}
`)},
	}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

	c.Assert(err, qt.IsNil)
	c.Assert(result.Views, qt.HasLen, 1)
	c.Assert(result.Views[0].Comment, qt.Equals, "first")
}

func TestParseFS_IdenticalDuplicateSchemasAreNoOp(t *testing.T) {
	c := qt.New(t)

	fsys := fstest.MapFS{
		"a.go": {Data: []byte(`package fixtures

//ptah:schema:schema name="auth" comment="Authentication schema"
type First struct{}
`)},
		"b.go": {Data: []byte(`package fixtures

//ptah:schema:schema name="auth" comment="Authentication schema"
type Second struct{}
`)},
	}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

	c.Assert(err, qt.IsNil)
	c.Assert(result.Schemas, qt.DeepEquals, []schemamodel.Schema{{
		Name:    "auth",
		Comment: "Authentication schema",
	}})
}

// BenchmarkParseFS_LargeProject benchmarks ParseFS performance on a larger project
func BenchmarkParseFS_LargeProject(b *testing.B) {
	files := make(map[string]string)

	// Generate 50 model files with dependencies
	for i := range 50 {
		filename := fmt.Sprintf("model%d.go", i)
		tableName := fmt.Sprintf("table%d", i)

		content := fmt.Sprintf(`package models

//ptah:schema:table name="%s"
type Model%d struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string

	//ptah:schema:field name="description" type="TEXT"
	Description string

	//ptah:schema:field name="status" type="ENUM" enum="active,inactive" not_null="true"
	Status string
}`, tableName, i)

		files[filename] = content
	}

	fsys := createTestFS(files)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")
		if err != nil {
			b.Fatalf("ParseFS failed: %v", err)
		}
	}
}

func TestParseFS_FailurePath_RejectsLinkedModelDirectory(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		".models/orders.go": {Data: []byte("package models\n//ptah:schema:table name=\"orders\"\ntype Order struct{}\n")},
		"shared":            {Mode: fs.ModeSymlink, Data: []byte(".models")},
	}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

	c.Assert(err, qt.ErrorMatches, "refuse to parse symlinked Go source directory shared")
	c.Assert(result, qt.IsNil)
}

func TestParseFS_HappyPath_IgnoresLinkedDirectoriesOutsideSourceSelection(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		".models/orders.go": {Data: []byte("package models\n//ptah:schema:table name=\"orders\"\ntype Order struct{}\n")},
		".hidden.go":        {Mode: fs.ModeSymlink, Data: []byte(".models")},
		"vendor":            {Mode: fs.ModeSymlink, Data: []byte(".models")},
		"README":            {Data: []byte("hello\n")},
		"notes":             {Mode: fs.ModeSymlink, Data: []byte("README")},
		"models.go":         {Data: []byte("package models\n//ptah:schema:table name=\"users\"\ntype User struct{}\n")},
	}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

	c.Assert(err, qt.IsNil)
	c.Assert(result.Tables, qt.HasLen, 1)
	c.Assert(result.Tables[0].Name, qt.Equals, "users")
}

func TestParseFS_FailurePath_RejectsUnresolvedLinkInSourceTree(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"shared": {Mode: fs.ModeSymlink, Data: []byte("absent")},
	}

	result, err := goschema.ParseFS(rowSecurityOwners, fsys, ".")

	c.Assert(err, qt.ErrorMatches, "refuse to parse unresolved Go source link shared: .*")
	c.Assert(result, qt.IsNil)
}
