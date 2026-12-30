package agentapi_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentapi"
	"ptah.run/internal/agenttarget"
)

// schemaSession builds a session permitted to read the source given.
//
// The operations are reached through a session rather than called directly:
// that is the contract now, and a test that called the deterministic layer
// would be testing something no adapter can reach.
func schemaSession(c *qt.C, source agentapi.SchemaSource) *agentapi.Session {
	c.Helper()
	roots := make([]string, 0, len(source.RootDirs)+len(source.SchemaFiles))
	roots = append(roots, source.RootDirs...)
	for _, file := range source.SchemaFiles {
		roots = append(roots, filepath.Dir(file))
	}
	return openSession(c, roots...)
}

// writeSchema puts one annotated Go file in a temporary directory and returns
// the source that names it.
func writeSchema(c *qt.C, source string) agentapi.SchemaSource {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), []byte(source), 0o600), qt.IsNil)
	return agentapi.SchemaSource{RootDirs: []string{dir}}
}

const bookshop = `package models

//ptah:schema:table name="authors"
type Author struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true"
	ID int64
	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string
}

//ptah:schema:view name="author_names" body="SELECT name FROM authors"
type AuthorNames struct{}
`

// dialectRow is one dialect value and whether the contract accepts it.
type dialectRow struct {
	name    string
	dialect string
	wantErr bool
}

// TestOperations_RefuseAnUnnamedOrUnknownDialect pins that a caller who cannot
// read flag documentation is told, rather than answered about a database it did
// not ask about.
//
// On the command line a missing dialect is a usage error a person reads. Here
// the caller is a model, and a guess silently resolved to PostgreSQL would
// produce a confident answer about the wrong target.
func TestOperations_RefuseAnUnnamedOrUnknownDialect(t *testing.T) {
	rows := []dialectRow{
		{name: "empty is refused", dialect: "", wantErr: true},
		{name: "unknown is refused by name", dialect: "orackle", wantErr: true},
		{name: "a known dialect is accepted", dialect: "postgres", wantErr: false},
		{name: "an alias resolves", dialect: "postgresql", wantErr: false},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			source := writeSchema(c, bookshop)

			_, err := schemaSession(c, source).RenderSchema(context.Background(),
				agentapi.RenderSchemaRequest{Source: source, Dialect: row.dialect})

			c.Assert(err != nil, qt.Equals, row.wantErr, qt.Commentf("dialect %q", row.dialect))
		})
	}
}

// TestValidateSchema_ReportsSoundnessRatherThanSilence pins that a valid schema
// says so explicitly.
//
// The response carries Valid beside the problem list because a caller that
// mishandles an empty list must not read silence as success.
func TestValidateSchema_ReportsSoundnessRatherThanSilence(t *testing.T) {
	c := qt.New(t)
	source := writeSchema(c, bookshop)

	response, err := schemaSession(c, source).ValidateSchema(context.Background(),
		agentapi.ValidateSchemaRequest{Source: source, Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(response.Valid, qt.IsTrue)
	c.Assert(response.Problems, qt.HasLen, 0)
	encoded, err := json.Marshal(response)
	c.Assert(err, qt.IsNil)
	c.Assert(string(encoded), qt.Contains, `"problems":[]`)
	c.Assert(response.Dialect, qt.Equals, "postgres")
}

// TestValidateSchema_TurnsAnUnreadableSourceIntoAnAnswer pins that a source
// which will not load is a validation result rather than a transport failure.
//
// The caller asked whether the schema is sound. "It does not parse for this
// target" answers that, and answering it as a protocol error would make the
// server look broken instead.
func TestValidateSchema_TurnsAnUnreadableSourceIntoAnAnswer(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()

	response, err := openSession(c, root).ValidateSchema(context.Background(),
		agentapi.ValidateSchemaRequest{
			Source:  agentapi.SchemaSource{RootDirs: []string{filepath.Join(root, "absent")}},
			Dialect: "postgres",
		})

	c.Assert(err, qt.IsNil)
	c.Assert(response.Valid, qt.IsFalse)
	c.Assert(response.Problems, qt.HasLen, 1)
	c.Assert(response.Problems[0].Kind, qt.Equals, "source")
}

// TestOperations_RefuseAnEmptySource pins that naming no source is a caller
// error rather than an empty schema, which would otherwise validate cleanly and
// render nothing.
func TestOperations_RefuseAnEmptySource(t *testing.T) {
	c := qt.New(t)

	_, err := openSession(c).RenderSchema(context.Background(),
		agentapi.RenderSchemaRequest{Dialect: "postgres"})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "no schema source")
}

// TestRenderSchema_ReturnsTheStatementsInOrder pins that the DDL comes back as
// statements rather than as one blob, and that the table precedes the view that
// reads it.
func TestRenderSchema_ReturnsTheStatementsInOrder(t *testing.T) {
	c := qt.New(t)
	source := writeSchema(c, bookshop)

	response, err := schemaSession(c, source).RenderSchema(context.Background(),
		agentapi.RenderSchemaRequest{Source: source, Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(len(response.Statements) >= 2, qt.IsTrue)
	c.Assert(indexOfContaining(response.Statements, "CREATE TABLE") <
		indexOfContaining(response.Statements, "CREATE VIEW"), qt.IsTrue,
		qt.Commentf("a view must not be created before the table it reads"))
}

// TestSchemaLineage_CarriesBothHalves pins that the response always has both
// lists, so a caller reading only edges cannot mistake "nothing resolved" for
// "nothing depends on anything".
func TestSchemaLineage_CarriesBothHalves(t *testing.T) {
	c := qt.New(t)
	source := writeSchema(c, bookshop)

	response, err := schemaSession(c, source).SchemaLineage(context.Background(),
		agentapi.SchemaLineageRequest{Source: source, Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(response.Edges, qt.HasLen, 1)
	c.Assert(response.Edges[0].FromTable, qt.Equals, "authors")
	c.Assert(response.Edges[0].ToView, qt.Equals, "author_names")
	c.Assert(response.Undecided, qt.IsNotNil)
}

// TestReadDatabase_RefusesWithoutAConfiguredTarget pins what a process with no
// database answers.
//
// It cannot be defaulted and it cannot be supplied by the caller: the whole
// point of the target is that the operator chose it.
func TestReadDatabase_RefusesWithoutAConfiguredTarget(t *testing.T) {
	c := qt.New(t)

	_, err := openSession(c).ReadDatabase(context.Background(), agentapi.ReadDatabaseRequest{})

	c.Assert(err, qt.ErrorIs, agenttarget.ErrNoneConfigured)
}

func indexOfContaining(statements []string, needle string) int {
	for i, statement := range statements {
		if containsFold(statement, needle) {
			return i
		}
	}
	return -1
}

func containsFold(haystack, needle string) bool {
	return len(haystack) >= len(needle) && indexOf(haystack, needle) >= 0
}

func indexOf(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}

func TestValidateSchemaCancellationIsNotASchemaProblem(t *testing.T) {
	c := qt.New(t)
	source := writeSchema(c, bookshop)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	response, err := schemaSession(c, source).ValidateSchema(ctx, agentapi.ValidateSchemaRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(response, qt.IsNil)
}

func TestSchemaLineageReportsViewReads(t *testing.T) {
	c := qt.New(t)
	source := writeSchema(c, `package models

//ptah:schema:table name="authors"
type Author struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true"
	ID int64
	//ptah:schema:field name="active" type="BOOLEAN"
	Active bool
}

//ptah:schema:view name="active_authors" body="SELECT id FROM authors WHERE active"
type ActiveAuthors struct{}
`)

	response, err := schemaSession(c, source).SchemaLineage(t.Context(),
		agentapi.SchemaLineageRequest{Source: source, Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(response.Reads, qt.DeepEquals, []agentapi.LineageViewRead{
		{Table: "authors", Column: "active", ByView: "active_authors"},
	})
}
