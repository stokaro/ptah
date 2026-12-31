package viz_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/viz"
	"ptah.run/internal/testutils"
)

func TestCommandWritesMermaid(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)

	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "mermaid",
		"--include-columns",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stdout.String(), qt.Contains, "erDiagram\n")
	c.Assert(stdout.String(), qt.Contains, "  users {\n")
	c.Assert(stdout.String(), qt.Contains, "    SERIAL id PK\n")
	c.Assert(stdout.String(), qt.Contains, "    INTEGER author_id FK\n")
	c.Assert(stdout.String(), qt.Contains, `  users ||--o{ posts : "fk_posts_author"`)
}

func TestCommandNamesEveryFormatItAccepts(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)

	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"--root-dir", dir, "--format", "bogus"})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `unsupported visualization format "bogus": expected dot, mermaid, or svg`)
	c.Assert(stdout.String(), qt.Equals, "")
}

func TestCommandDoesNotDuplicateJSONEmbeddedColumns(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeJSONEmbeddedModel(c, dir)

	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "mermaid",
		"--include-columns",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(strings.Count(stdout.String(), "    JSONB metadata\n"), qt.Equals, 1)
}

func TestCommandExcludesTables(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)

	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "dot",
		"--exclude-tables", "users",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stdout.String(), qt.Contains, "digraph ptah_schema")
	c.Assert(stdout.String(), qt.Contains, `"posts"`)
	c.Assert(stdout.String(), qt.Not(qt.Contains), `"users"`)
	c.Assert(stdout.String(), qt.Not(qt.Contains), "fk_posts_author")
}

func TestExampleArtifactsMatchGeneratedOutput(t *testing.T) {
	currentDir, err := os.Getwd()
	c := qt.New(t)
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(filepath.Join("..", "..", "..")), qt.IsNil)
	t.Cleanup(func() {
		c.Assert(os.Chdir(currentDir), qt.IsNil)
	})

	exampleDir := filepath.Join("examples", "viz")
	rootDir := filepath.Join(exampleDir, "models")
	tests := []struct {
		name     string
		format   string
		wantPath string
	}{
		{
			name:     "mermaid",
			format:   "mermaid",
			wantPath: filepath.Join(exampleDir, "schema.mmd"),
		},
		{
			name:     "dot",
			format:   "dot",
			wantPath: filepath.Join(exampleDir, "schema.dot"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := viz.NewCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{
				"--root-dir", rootDir,
				"--format", tt.format,
				"--include-columns",
			})

			err := cmd.Execute()
			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))

			want, err := os.ReadFile(tt.wantPath)
			c.Assert(err, qt.IsNil)
			c.Assert(stdout.String(), qt.Equals, string(want))
		})
	}
}

func TestSVGReportsFriendlyGraphvizErrorWhenDotIsMissing(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)
	t.Setenv("PATH", t.TempDir())

	cmd := viz.NewCommand()
	var stderr bytes.Buffer
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "svg",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `Graphviz dot is required for --format svg; install graphviz or use --format dot: .*`)
	c.Assert(stderr.String(), qt.Contains, "Graphviz dot is required for --format svg")
}

func TestSVGReportsGraphvizStderrOnFailure(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	skipOnWindows(t)
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)
	binDir := t.TempDir()
	dotPath := filepath.Join(binDir, "dot")
	c.Assert(os.WriteFile(dotPath, []byte("#!/bin/sh\necho graphviz exploded >&2\nexit 42\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(dotPath, 0o700), qt.IsNil)
	t.Setenv("PATH", binDir)

	cmd := viz.NewCommand()
	var stderr bytes.Buffer
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "svg",
	})

	// A deadline of this test's own, because the assertion is about the
	// diagnostic and not about the clock. A render imposing ten seconds on
	// every caller leaves the fake `dot` losing to that deadline on a loaded
	// machine, and this then reports a broken Graphviz diagnostic when the
	// diagnostic is fine.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	err := cmd.ExecuteContext(ctx)

	c.Assert(err, qt.ErrorMatches, `render SVG with Graphviz dot: .*: graphviz exploded`)
	c.Assert(stderr.String(), qt.Contains, "graphviz exploded")
}

// TestSVGRespectsTheCallersDeadline is the property the fix adds: a caller that
// named a budget keeps it.
//
// A deadline already past means the render must not run at all, and the failure
// has to name the deadline rather than Graphviz -- which is what distinguishes
// "the caller's context governs" from "the default happened to be longer".
func TestSVGRespectsTheCallersDeadline(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	skipOnWindows(t)
	c := qt.New(t)
	dir := t.TempDir()
	writeModel(c, dir)
	binDir := t.TempDir()
	dotPath := filepath.Join(binDir, "dot")
	c.Assert(os.WriteFile(dotPath, []byte("#!/bin/sh\nexit 0\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(dotPath, 0o700), qt.IsNil)
	t.Setenv("PATH", binDir)

	cmd := viz.NewCommand()
	var stderr bytes.Buffer
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--root-dir", dir,
		"--format", "svg",
	})

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := cmd.ExecuteContext(ctx)

	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
}

// TestCommandRendersEveryFileSource proves a diagram is reachable from each
// desired-schema file format, and not from Go annotations alone
// (stokaro/ptah#3088).
//
// The rows carry the source text and the foreign key's name. Every format is
// asserted against the same lines on purpose: which format described the schema
// decides nothing about the diagram drawn from it, and a row that needed its
// own assertions would be saying the opposite. The name is the exception. The
// key is unnamed in every row but the HCL one, and a SQL file read for
// PostgreSQL gives an unnamed key the name the server gives it when it runs the
// same file (stokaro/ptah#3643).
func TestCommandRendersEveryFileSource(t *testing.T) {
	tests := []struct {
		name string
		file string
		body string
		// label is the name the foreign key is drawn with. A SQL file read for
		// PostgreSQL names an unnamed key the way the server does; the other
		// formats keep Ptah's own name.
		label string
	}{
		{
			name:  "sql",
			file:  "schema.sql",
			label: "books_author_id_fkey",
			body: `CREATE TABLE authors (
    id INTEGER PRIMARY KEY,
    name VARCHAR(120) NOT NULL
);

CREATE TABLE books (
    id INTEGER PRIMARY KEY,
    author_id INTEGER NOT NULL REFERENCES authors(id)
);
`,
		},
		{
			name:  "yaml",
			file:  "schema.yaml",
			label: "fk_books_author_id",
			body: `tables:
  authors:
    columns:
      id:
        type: INTEGER
        primary: true
        not_null: true
      name:
        type: VARCHAR(120)
        not_null: true
  books:
    columns:
      id:
        type: INTEGER
        primary: true
        not_null: true
      author_id:
        type: INTEGER
        not_null: true
        foreign: authors(id)
`,
		},
		{
			name:  "hcl",
			file:  "schema.hcl",
			label: "fk_books_author_id",
			body: `table "authors" {
  column "id" {
    type = integer
  }

  column "name" {
    type = varchar(120)
    null = false
  }

  primary_key {
    columns = [column.id]
  }
}

table "books" {
  column "id" {
    type = integer
  }

  column "author_id" {
    type = integer
    null = false
  }

  primary_key {
    columns = [column.id]
  }

  foreign_key "fk_books_author_id" {
    columns     = [column.author_id]
    ref_columns = [table.authors.column.id]
  }
}
`,
		},
		{
			name:  "dbml",
			file:  "schema.dbml",
			label: "fk_books_author_id",
			body: `Table authors {
  id integer [pk, not null]
  name varchar(120) [not null]
}

Table books {
  id integer [pk, not null]
  author_id integer [not null]
}

Ref: books.author_id > authors.id
`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			path := filepath.Join(dir, test.file)
			writeSchemaFile(c, path, test.body)

			cmd := viz.NewCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{"--schema-file", path, "--dialect", "postgres"})

			err := cmd.Execute()

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
			c.Assert(stdout.String(), qt.Contains, "erDiagram\n")
			c.Assert(stdout.String(), qt.Contains, "  authors {\n")
			c.Assert(stdout.String(), qt.Contains, "  books {\n")
			c.Assert(stdout.String(), qt.Contains, `  authors ||--o{ books : "`+test.label+`"`)
		})
	}
}

// TestCommandMergesAGoRootWithASchemaFile proves the two source kinds combine
// into one diagram. Without both halves asserted, a run where one source
// silently replaced the other would still draw a valid picture.
func TestCommandMergesAGoRootWithASchemaFile(t *testing.T) {
	c := qt.New(t)
	goDir := t.TempDir()
	writeModel(c, goDir)
	fileDir := t.TempDir()
	schemaPath := filepath.Join(fileDir, "schema.sql")
	writeSchemaFile(c, schemaPath, `CREATE TABLE authors (
    id INTEGER PRIMARY KEY,
    name VARCHAR(120) NOT NULL
);
`)

	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"--root-dir", goDir, "--schema-file", schemaPath})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stdout.String(), qt.Contains, "  users {\n")
	c.Assert(stdout.String(), qt.Contains, "  authors {\n")
}

// TestCommandShowsTheColumnsOfAPartition reads a partition with the columns and
// the key of its parent, also when the diagram leaves the parent out, and draws a
// partition of a table that nothing declares.
func TestCommandShowsTheColumnsOfAPartition(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "mermaid",
			args: []string{"--format", "mermaid"},
			want: []string{"  p1 {\n    int id PK\n    date at PK\n    text note\n  }\n", "  lone {\n  }\n"},
		},
		{
			name: "the parent left out",
			args: []string{"--format", "mermaid", "--exclude-tables", "p"},
			want: []string{"  p1 {\n    int id PK\n    date at PK\n    text note\n  }\n", "  lone {\n  }\n"},
		},
		{
			name: "dot",
			args: []string{"--format", "dot", "--exclude-tables", "p"},
			want: []string{">id : int PK<", ">at : date PK<", ">note : text<", `  "lone" [label=<`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), "schema.sql")
			writeSchemaFile(c, path, `CREATE TABLE p (id int, at date, note text, PRIMARY KEY (id, at)) PARTITION BY RANGE (at);
CREATE TABLE p1 PARTITION OF p FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE lone PARTITION OF elsewhere FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
`)
			cmd := viz.NewCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs(append([]string{"--schema-file", path, "--dialect", "postgres", "--include-columns"}, test.args...))

			err := cmd.Execute()

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
			for _, want := range test.want {
				c.Assert(stdout.String(), qt.Contains, want)
			}
		})
	}
}

func TestCommandRefusesAServerVersionThatNamesNoServer(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "without --security",
			args: []string{"--server-version", "nonsense"},
			want: `invalid --server-version: "nonsense" is not a recognized postgres server version.*`,
		},
		{
			name: "with --security",
			args: []string{"--server-version", "nonsense", "--security"},
			want: `invalid --server-version: "nonsense" is not a recognized postgres server version.*`,
		},
		{
			name: "a version of another product",
			args: []string{"--server-version", "10.11.6-MariaDB"},
			want: `invalid --server-version: .*mariadb.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), "schema.sql")
			writeSchemaFile(c, path, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
			cmd := viz.NewCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs(append([]string{"--schema-file", path}, test.args...))

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(stdout.String(), qt.Equals, "")
		})
	}
}

func TestCommandDrawsForTheServerVersionItNames(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "schema.sql")
	writeSchemaFile(c, path, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
	cmd := viz.NewCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"--schema-file", path, "--server-version", "17"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stdout.String(), qt.Equals, "erDiagram\n  users {\n  }\n")
}

// writeSchemaFile writes one desired-schema source for a test to point at.
func writeSchemaFile(c *qt.C, path, body string) {
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
}

func skipOnWindows(t *testing.T) {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX shell script")
	}
}

func writeModel(c *qt.C, dir string) {
	path := filepath.Join(dir, "model.go")
	content := `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="TEXT"
	Email string
}

//ptah:schema:table name="posts"
type Post struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="author_id" type="INTEGER" foreign="users(id)" foreign_key_name="fk_posts_author"
	AuthorID int64
}
`
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
}

func writeJSONEmbeddedModel(c *qt.C, dir string) {
	path := filepath.Join(dir, "model.go")
	content := `package models

type UserMetadata struct {
	TraceID string
}

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:embedded mode="json" name="metadata" type="JSONB"
	Metadata UserMetadata
}
`
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
}
