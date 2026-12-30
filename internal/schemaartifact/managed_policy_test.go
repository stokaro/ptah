package schemaartifact_test

import (
	"io/fs"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/manageddata"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/managedrows"
	"ptah.run/internal/schemaartifact"
)

// A stable second rendering cannot detect a policy omitted from the first.
// Check the changes a consumer would make to a live table after pulling.
func TestCapturePreservesManagedRowPolicy(t *testing.T) {
	for _, test := range []struct {
		name, file, mode string
		updates, deletes int
	}{
		{"file insert", "users.yaml", "INSERT", 0, 0},
		{"inline insert", "", "INSERT", 0, 0},
		{"inline upsert", "", "UPSERT", 1, 0},
		{"file sync", "users.yaml", "SYNC", 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := managedUsersDatabase()
			original := &db.ManagedData[0]
			original.File, original.Mode, original.MaxRows = test.file, test.mode, 5
			owners := builtintest.Runtime().HCL()
			snapshot, err := schemaartifact.Capture(t.Context(), db, nil, coverage.Vocabulary{}, owners)
			c.Assert(err, qt.IsNil)
			c.Assert(original.File, qt.Equals, test.file)
			schema, err := fs.ReadFile(snapshot, schemaartifact.FileName)
			c.Assert(err, qt.IsNil)
			c.Assert(string(schema), qt.Not(qt.Contains), "first@example.com")
			pulled, err := atlashcl.ParseWithOptions(t.Context(), schema, schemaartifact.FileName, atlashcl.Options{HCL: owners})
			c.Assert(err, qt.IsNil)
			c.Assert(pulled.ManagedData, qt.HasLen, 1)
			c.Assert(pulled.ManagedData[0].Rows, qt.IsNil)
			layer, err := fs.ReadFile(snapshot, schemaartifact.ManagedDataFileName)
			c.Assert(err, qt.IsNil)
			c.Assert(schemaartifact.AttachManagedRows(pulled, layer), qt.IsNil)
			declaration := pulled.ManagedData[0]
			c.Assert(declaration.Rows, qt.DeepEquals, original.Rows)
			conn, err := dbschema.ConnectToDatabase(t.Context(), "sqlite:///:memory:")
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			_, err = conn.Exec("CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT); INSERT INTO users VALUES (1,'changed'),(2,'keep');")
			c.Assert(err, qt.IsNil)
			rows, err := manageddata.ResolveRows(declaration)
			c.Assert(err, qt.IsNil)
			request := managedrows.Request{Desired: pulled, Set: managedrows.NewSet(declaration, rows), Intent: managedrows.Plan}
			diff, err := managedrows.Compare(t.Context(), conn, request)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.Inserts, qt.HasLen, 0)
			c.Assert(diff.Deletes, qt.HasLen, test.deletes)
			c.Assert(diff.Updates, qt.HasLen, test.updates)
			c.Assert(declaration.Mode, qt.Equals, test.mode)
			c.Assert(declaration.MaxRows, qt.Equals, 5)
			_, err = conn.Exec("INSERT INTO users (id) VALUES (3),(4),(5),(6)")
			c.Assert(err, qt.IsNil)
			_, err = managedrows.Compare(t.Context(), conn, request)
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "max_rows = 5")
		})
	}
}

func TestStandaloneHCLPreservesManagedRows(t *testing.T) {
	c := qt.New(t)
	db := managedUsersDatabase()
	declared := &db.ManagedData[0]
	declared.File, declared.Mode, declared.MaxRows = "", "UPSERT", 5
	declared.Rows[0]["email"] = schemamodel.ManagedValue{Tag: "str", Text: "$" + `{not_an_expression} "quoted"`}
	declared.Rows[0]["active"] = schemamodel.ManagedValue{Tag: "bool", Text: "true"}
	declared.Rows[0]["discount"] = schemamodel.ManagedValue{Tag: "float", Text: "-1.25"}
	declared.Rows[0]["end date"] = schemamodel.ManagedValue{Tag: "null", Null: true}
	opts := atlashclrender.Options{HCL: builtintest.Runtime().HCL()}
	rendered, err := atlashclrender.Render(db, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Diagnostics, qt.HasLen, 0)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: opts.HCL})
	c.Assert(err, qt.IsNil, qt.Commentf("%s", rendered.Data))
	c.Assert(parsed.ManagedData, qt.HasLen, 1)
	c.Assert(parsed.ManagedData[0].Mode, qt.Equals, declared.Mode)
	c.Assert(parsed.ManagedData[0].MaxRows, qt.Equals, declared.MaxRows)
	c.Assert(parsed.ManagedData[0].Rows, qt.DeepEquals, declared.Rows)
	again, err := atlashclrender.Render(parsed, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(string(again.Data), qt.Equals, string(rendered.Data))
}

func TestStandaloneHCLHandlesEmptyRows(t *testing.T) {
	c := qt.New(t)
	db := managedUsersDatabase()
	data := &db.ManagedData[0]
	data.File, data.Mode, data.MaxRows, data.Rows = "", "SYNC", 5, make([]schemamodel.ManagedRow, 0)
	opts := atlashclrender.Options{HCL: builtintest.Runtime().HCL()}
	rendered, err := atlashclrender.Render(db, opts)
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: opts.HCL})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.ManagedData[0].Rows, qt.DeepEquals, data.Rows)
	c.Assert(parsed.ManagedData[0].Mode, qt.Equals, "SYNC")
	c.Assert(parsed.ManagedData[0].MaxRows, qt.Equals, 5)
}

func TestStandaloneHCLRefusesInvalidManagedLiteral(t *testing.T) {
	c := qt.New(t)
	db := managedUsersDatabase()
	data := &db.ManagedData[0]
	data.File, data.Mode = "", "INSERT"
	data.Rows[0]["id"] = schemamodel.ManagedValue{Tag: "int", Text: "1 + 1"}
	_, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "no HCL scalar representation")
}
