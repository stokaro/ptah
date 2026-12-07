package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// readPathWithOwners reads a PostgreSQL document with the built-in owners, which
// read the statements the shared grammar leaves to them.
func readPathWithOwners(c *qt.C, document string) (schemamodel.Database, error) {
	c.Helper()
	runtime := builtintest.Runtime()
	database, _, err := sqlschema.ReadWith(c.Context(), []byte(document), "postgres", nil,
		sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
	return database, err
}

// TestReadWithOwners_SearchPath_HappyPath reads a document whose owner
// statements name objects by one part after the search path as the document
// that writes each name with its schema. Measured on PostgreSQL 19 with
// psql, with public.t declared too: after `SET search_path TO app`, ALTER
// TABLE t ENABLE ROW LEVEL SECURITY, CREATE POLICY p ON t and CREATE
// PUBLICATION pub FOR TABLE t act on app.t, and CREATE DOMAIN d, CREATE TYPE
// c AS (...) and CREATE TYPE r AS RANGE create app.d, app.c and app.r. Read
// without the path, the policy and the switch named public.t, and the
// publication and the types went to public.
func TestReadWithOwners_SearchPath_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name: "row security and a policy",
			document: "CREATE TABLE public.t (id int);\nSET search_path TO app;\nCREATE TABLE t (id int);\n" +
				"ALTER TABLE t ENABLE ROW LEVEL SECURITY;\nCREATE POLICY p ON t USING (true);\n" +
				"COMMENT ON POLICY p ON t IS 'x';\n",
			qualified: "CREATE TABLE public.t (id int);\nCREATE TABLE app.t (id int);\n" +
				"ALTER TABLE app.t ENABLE ROW LEVEL SECURITY;\nCREATE POLICY p ON app.t USING (true);\n" +
				"COMMENT ON POLICY p ON app.t IS 'x';\n",
		},
		{
			name: "a quoted schema",
			document: "SET search_path TO \"App\";\nCREATE TABLE t (id int);\n" +
				"ALTER TABLE ONLY t ENABLE ROW LEVEL SECURITY;\nALTER TABLE t FORCE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY p ON t USING (true);\n",
			qualified: "CREATE TABLE \"App\".t (id int);\n" +
				"ALTER TABLE ONLY \"App\".t ENABLE ROW LEVEL SECURITY;\nALTER TABLE \"App\".t FORCE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY p ON \"App\".t USING (true);\n",
		},
		{
			name:      "a schema written in capitals",
			document:  "SET search_path TO App;\nCREATE TABLE t (id int);\nCREATE POLICY p ON t USING (true);\n",
			qualified: "CREATE TABLE App.t (id int);\nCREATE POLICY p ON App.t USING (true);\n",
		},
		{
			name:      "a publication",
			document:  "SET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY);\nCREATE PUBLICATION pub FOR TABLE t;\n",
			qualified: "CREATE TABLE app.t (id int PRIMARY KEY);\nCREATE PUBLICATION pub FOR TABLE app.t;\n",
		},
		{
			name:      "a domain",
			document:  "SET search_path TO app;\nCREATE DOMAIN d AS int;\nCOMMENT ON DOMAIN d IS 'x';\n",
			qualified: "CREATE DOMAIN app.d AS int;\nCOMMENT ON DOMAIN app.d IS 'x';\n",
		},
		{
			name:      "a composite type and a range type",
			document:  "SET search_path TO app;\nCREATE TYPE c AS (x int);\nCREATE TYPE r AS RANGE (subtype = int8);\n",
			qualified: "CREATE TYPE app.c AS (x int);\nCREATE TYPE app.r AS RANGE (subtype = int8);\n",
		},
		{
			name:      "a name written with its schema",
			document:  "CREATE TABLE public.t (id int);\nSET search_path TO app;\nCREATE POLICY p ON public.t USING (true);\n",
			qualified: "CREATE TABLE public.t (id int);\nCREATE POLICY p ON public.t USING (true);\n",
		},
		{
			name:      "the default path",
			document:  "SET search_path TO app;\nRESET search_path;\nCREATE TABLE t (id int);\nCREATE POLICY p ON t USING (true);\n",
			qualified: "CREATE TABLE t (id int);\nCREATE POLICY p ON t USING (true);\n",
		},
		{
			name: "types created after a path of several schemas",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE DOMAIN d AS int;\n" +
				"CREATE TYPE c AS (x int);\nCREATE TYPE r AS RANGE (subtype = int8);\n",
			qualified: "CREATE SCHEMA app;\nCREATE DOMAIN app.d AS int;\n" +
				"CREATE TYPE app.c AS (x int);\nCREATE TYPE app.r AS RANGE (subtype = int8);\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, err := readPathWithOwners(c, row.qualified)
			c.Assert(err, qt.IsNil)

			got, err := readPathWithOwners(c, row.document)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// TestReadWithOwners_SearchPath_FailurePath refuses an owner statement's name
// of one part after a search path the reader cannot follow, as it refuses the
// names it reads itself, and names the statement that set the path.
func TestReadWithOwners_SearchPath_FailurePath(t *testing.T) {
	rows := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "a policy",
			document: "CREATE TABLE a.t (id int);\nSET search_path TO a, b;\nCREATE POLICY p ON t USING (true);\n",
			wantErr:  `(?s).*SET search_path TO a, b names more than one schema.*`,
		},
		{
			name:     "a row security switch",
			document: "CREATE TABLE a.t (id int);\nSET search_path TO a, b;\nALTER TABLE t ENABLE ROW LEVEL SECURITY;\n",
			wantErr:  `(?s).*SET search_path TO a, b names more than one schema.*`,
		},
		{
			name:     "a publication",
			document: "CREATE TABLE a.t (id int PRIMARY KEY);\nSET search_path TO a, b;\nCREATE PUBLICATION pub FOR TABLE t;\n",
			wantErr:  `(?s).*SET search_path TO a, b names more than one schema.*`,
		},
		{
			name:     "a domain after an empty path",
			document: "SET search_path = '';\nCREATE DOMAIN d AS int;\n",
			wantErr:  `(?s).*SET search_path = '' selects no schema.*`,
		},
		{
			name:     "a domain after a path whose first schema the file does not create",
			document: "SET search_path TO app, public;\nCREATE DOMAIN d AS int;\n",
			wantErr:  `(?s).*SET search_path TO app, public names more than one schema.*`,
		},
		{
			name:     "a domain comment after a path of several schemas",
			document: "CREATE SCHEMA app;\nCREATE DOMAIN app.d AS int;\nSET search_path TO app, public;\nCOMMENT ON DOMAIN d IS 'x';\n",
			wantErr:  `(?s).*SET search_path TO app, public names more than one schema.*`,
		},
		{
			name:     "an extension after a path of several schemas",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE EXTENSION citext;\n",
			wantErr: `line 3, column 1: unsupported feature: CREATE EXTENSION citext names no schema after a search path ` +
				`that selects app; .*add WITH SCHEMA app`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := readPathWithOwners(c, row.document)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(got.Tables, qt.HasLen, 0)
		})
	}
}
