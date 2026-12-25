package schemaartifact_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"oras.land/oras-go/v2/content/memory"

	"ptah.run/core/coverage"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/schemaartifact"
)

// TestPushToPullFrom_CarriesDeclaredRows is the property the managed-data layer
// exists for: what the author declared is what the consumer reads, including
// the scalars a YAML resolver would have rewritten on the way.
func TestPushToPullFrom_CarriesDeclaredRows(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	db := usersDatabase()
	db.ManagedData = []schemamodel.ManagedData{{
		Table: "users",
		Keys:  []string{"id"},
		File:  "users.yaml",
		Rows: []schemamodel.ManagedRow{
			{
				"id":         {Tag: "int", Text: "007"},
				"email":      {Tag: "str", Text: "first@example.com"},
				"rate":       {Tag: "float", Text: "1.0"},
				"created_at": {Tag: "timestamp", Text: "2020-01-01"},
				"active":     {Tag: "bool", Text: "true"},
				"retired_at": {Tag: "null", Null: true},
			},
			{
				"id":    {Tag: "str", Text: "007"},
				"email": {Tag: "str", Text: "second@example.com"},
			},
		},
	}}

	_, err := schemaartifact.PushTo(context.Background(), store, db, schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Tags: []string{"stable"}})
	c.Assert(err, qt.IsNil)

	pulled, err := schemaartifact.PullFrom(context.Background(), store, "stable", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Database.ManagedData, qt.HasLen, 1)
	declaration := pulled.Database.ManagedData[0]
	c.Assert(declaration.Table, qt.Equals, "users")
	c.Assert(declaration.Keys, qt.DeepEquals, []string{"id"})
	c.Assert(declaration.Rows, qt.HasLen, 2)
	// The two rows declare the same key text under different tags, which is
	// what separates the integer 7 from the string "007" in the same column.
	c.Assert(declaration.Rows[0]["id"], qt.Equals, schemamodel.ManagedValue{Tag: "int", Text: "007"})
	c.Assert(declaration.Rows[1]["id"], qt.Equals, schemamodel.ManagedValue{Tag: "str", Text: "007"})
	c.Assert(declaration.Rows[0]["rate"], qt.Equals, schemamodel.ManagedValue{Tag: "float", Text: "1.0"})
	c.Assert(declaration.Rows[0]["created_at"], qt.Equals, schemamodel.ManagedValue{Tag: "timestamp", Text: "2020-01-01"})
	c.Assert(declaration.Rows[0]["retired_at"], qt.Equals, schemamodel.ManagedValue{Tag: "null", Null: true})
	_, declared := declaration.Rows[1]["retired_at"]
	c.Assert(declared, qt.IsFalse, qt.Commentf("a column the row never names is absent, not null"))
}

// TestPushToPullFrom_JoinsTheDeclarationsOfOneTable publishes rows split over
// two files as the one row set of their table, and leaves the declarations the
// caller holds as they were.
func TestPushToPullFrom_JoinsTheDeclarationsOfOneTable(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	db := usersDatabase()
	row := func(id string) schemamodel.ManagedRow { return schemamodel.ManagedRow{"id": {Tag: "int", Text: id}} }
	db.ManagedData = []schemamodel.ManagedData{
		{Table: "users", Keys: []string{"id"}, File: "a.yaml", Rows: []schemamodel.ManagedRow{row("1"), row("2")}},
		{Table: "users", Keys: []string{"id"}, File: "b.yaml", Rows: []schemamodel.ManagedRow{row("3")}},
	}

	_, err := schemaartifact.PushTo(t.Context(), store, db, schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Tags: []string{"stable"}})

	c.Assert(err, qt.IsNil)
	pulled, err := schemaartifact.PullFrom(t.Context(), store, "stable", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Database.ManagedData, qt.HasLen, 1)
	c.Assert(pulled.Database.ManagedData[0].Rows, qt.DeepEquals, []schemamodel.ManagedRow{row("1"), row("2"), row("3")})
	c.Assert(db.ManagedData, qt.HasLen, 2)
	c.Assert(db.ManagedData[0].Rows, qt.HasLen, 2)
}

// TestCaptureRefusesTwoDeclarationsItCannotJoin covers two declarations of one
// table that disagree about its rows, or hold rows nobody read.
func TestCaptureRefusesTwoDeclarationsItCannotJoin(t *testing.T) {
	first := schemamodel.ManagedData{Table: "users", Keys: []string{"id"}, File: "a.yaml", Rows: []schemamodel.ManagedRow{{"id": {Tag: "int", Text: "1"}}}}
	tests := []struct {
		name    string
		second  schemamodel.ManagedData
		message string
	}{
		{
			name:    "another key",
			second:  schemamodel.ManagedData{Table: "users", Keys: []string{"email"}, File: "b.yaml", Rows: []schemamodel.ManagedRow{{"email": {Tag: "str", Text: "a@example.com"}}}},
			message: `managed data for table users is declared with key id and with key email; declarations of one table must have one key`,
		},
		{
			name:    "one row in both",
			second:  schemamodel.ManagedData{Table: "users", Keys: []string{"id"}, File: "b.yaml", Rows: first.Rows},
			message: `managed data for table users declares rows 1 and 2 with the same key`,
		},
		{
			name:    "a file nobody read",
			second:  schemamodel.ManagedData{Table: "users", Keys: []string{"id"}, File: "b.yaml"},
			message: `managed data for table users was never read from b\.yaml`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := usersDatabase()
			db.ManagedData = []schemamodel.ManagedData{first, test.second}

			snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())

			c.Assert(err, qt.ErrorMatches, test.message)
			c.Assert(snapshot, qt.IsNil)
		})
	}
}

// TestCaptureRendersTheSameLayerTwice pins the canonical form. A layer whose
// bytes depend on map iteration would give one declaration two digests.
func TestCaptureRendersTheSameLayerTwice(t *testing.T) {
	c := qt.New(t)

	first, err := schemaartifact.Capture(t.Context(), managedUsersDatabase(), nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	second, err := schemaartifact.Capture(t.Context(), managedUsersDatabase(), nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)

	firstLayer, err := fs.ReadFile(first, schemaartifact.ManagedDataFileName)
	c.Assert(err, qt.IsNil)
	secondLayer, err := fs.ReadFile(second, schemaartifact.ManagedDataFileName)
	c.Assert(err, qt.IsNil)
	c.Assert(string(firstLayer), qt.Equals, string(secondLayer))
	c.Assert(string(firstLayer), qt.Equals,
		`{"sets":[{"table":"users","keys":["id"],"columns":["email","id"],`+
			`"rows":[{"email":{"tag":"str","text":"first@example.com"},"id":{"tag":"int","text":"1"}}]}]}`+"\n")
}

// TestCaptureRefusesUnusableRows covers the refusals that belong before a
// database is touched rather than after: a key that does not identify, and two
// rows that claim one identity.
func TestCaptureRefusesUnusableRows(t *testing.T) {
	tests := []struct {
		name    string
		rows    []schemamodel.ManagedRow
		keys    []string
		message string
	}{
		{
			name:    "duplicate key",
			keys:    []string{"id"},
			rows:    []schemamodel.ManagedRow{{"id": {Tag: "int", Text: "1"}}, {"id": {Tag: "int", Text: "1"}}},
			message: `managed data for table users declares rows 1 and 2 with the same key`,
		},
		{
			name:    "missing key column",
			keys:    []string{"id"},
			rows:    []schemamodel.ManagedRow{{"email": {Tag: "str", Text: "first@example.com"}}},
			message: `managed data for table users, row 1 does not declare key column "id"`,
		},
		{
			name:    "null key column",
			keys:    []string{"id"},
			rows:    []schemamodel.ManagedRow{{"id": {Tag: "null", Null: true}}},
			message: `managed data for table users, row 1 declares key column "id" as null`,
		},
		{
			name:    "no key column",
			keys:    nil,
			rows:    []schemamodel.ManagedRow{{"id": {Tag: "int", Text: "1"}}},
			message: `managed data for table users declares no key column`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := usersDatabase()
			db.ManagedData = []schemamodel.ManagedData{{
				Table: "users", Keys: test.keys, File: "users.yaml", Rows: test.rows,
			}}

			snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, builtintest.Runtime().HCL())

			c.Assert(err, qt.ErrorMatches, test.message)
			c.Assert(snapshot, qt.IsNil)
		})
	}
}

// TestPullFromRefusesAReaderThatCannotSeeTheRows is the compatibility boundary.
// A reader that admits only the schema layer must refuse the whole artifact,
// because reading the schema and ignoring the rows deploys a database the
// author did not declare and reports success.
func TestPullFromRefusesAReaderThatCannotSeeTheRows(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	_, err := schemaartifact.PushTo(context.Background(), store, managedUsersDatabase(),
		schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Tags: []string{"stable"}})
	c.Assert(err, qt.IsNil)

	_, err = ociartifact.PullFrom(context.Background(), store, "stable", ociartifact.PullOptions{
		ExpectedArtifactTypes: []string{ociartifact.SchemaArtifactType},
		LayerMediaType:        schemaartifact.LayerMediaType,
	})

	c.Assert(err, qt.ErrorIs, ociartifact.ErrUnexpectedArtifactType)
	c.Assert(err, qt.ErrorMatches, `.*managed-data\.json.*`)
}

func managedUsersDatabase() *schemamodel.Database {
	db := usersDatabase()
	db.ManagedData = []schemamodel.ManagedData{{
		Table: "users",
		Keys:  []string{"id"},
		File:  "users.yaml",
		Rows: []schemamodel.ManagedRow{{
			"id":    {Tag: "int", Text: "1"},
			"email": {Tag: "str", Text: "first@example.com"},
		}},
	}}
	return db
}

// TestMaterialize_WritesTheRowsBesideTheSchema is the defect this pair of files
// exists to prevent: an artifact that declares rows, written to disk as the
// canonical HCL alone, hands a consumer a `data` block whose `file` names a path
// in the working copy that published it. Every consumer that materializes
// before planning -- which is what a process holding database credentials and no
// registry credentials has to do -- then plans a schema with the rows missing
// (stokaro/ptah#3256).
func TestMaterialize_WritesTheRowsBesideTheSchema(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	_, err := schemaartifact.PushTo(
		context.Background(), store, managedUsersDatabase(), schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Latest: true},
	)
	c.Assert(err, qt.IsNil)
	pulled, err := schemaartifact.PullFrom(context.Background(), store, "latest", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)

	directory := t.TempDir()
	written, err := schemaartifact.Materialize(pulled, filepath.Join(directory, "schema.hcl"))

	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.DeepEquals, []string{
		filepath.Join(directory, "schema.hcl"),
		filepath.Join(directory, schemaartifact.ManagedDataFileName),
	})
	rows, err := os.ReadFile(written[1])
	c.Assert(err, qt.IsNil)
	c.Assert(string(rows), qt.Contains, `"first@example.com"`)
	// The materialized layer is the artifact's own bytes, so what a consumer
	// reads back is what the digest covered.
	layer, err := fs.ReadFile(pulled.FileSystem, schemaartifact.ManagedDataFileName)
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.DeepEquals, layer)
}

// TestMaterialize_WritesOneFileWhenNothingDeclaresRows is the control: the
// second file is written because the artifact carries rows, not because
// materializing always writes two.
func TestMaterialize_WritesOneFileWhenNothingDeclaresRows(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	_, err := schemaartifact.PushTo(
		context.Background(), store, usersDatabase(), schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Latest: true},
	)
	c.Assert(err, qt.IsNil)
	pulled, err := schemaartifact.PullFrom(context.Background(), store, "latest", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)

	directory := t.TempDir()
	written, err := schemaartifact.Materialize(pulled, filepath.Join(directory, "schema.hcl"))

	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.DeepEquals, []string{filepath.Join(directory, "schema.hcl")})
	_, err = os.Stat(filepath.Join(directory, schemaartifact.ManagedDataFileName))
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}

// TestMaterialize_LeavesNoSchemaWithoutItsRows keeps the two writes one
// outcome. A canonical HCL beside a row layer that failed to land is the one
// result a reader cannot tell from an artifact that declares no rows.
func TestMaterialize_LeavesNoSchemaWithoutItsRows(t *testing.T) {
	c := qt.New(t)
	store := memory.New()
	_, err := schemaartifact.PushTo(
		context.Background(), store, managedUsersDatabase(), schemaartifact.PushOptions{HCL: builtintest.Runtime().HCL(), Latest: true},
	)
	c.Assert(err, qt.IsNil)
	pulled, err := schemaartifact.PullFrom(context.Background(), store, "latest", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	directory := t.TempDir()
	blocker := filepath.Join(directory, schemaartifact.ManagedDataFileName)
	c.Assert(os.WriteFile(blocker, []byte("taken"), 0o600), qt.IsNil)

	_, err = schemaartifact.Materialize(pulled, filepath.Join(directory, "schema.hcl"))

	c.Assert(err, qt.IsNotNil)
	_, err = os.Stat(filepath.Join(directory, "schema.hcl"))
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}
