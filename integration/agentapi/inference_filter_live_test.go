//go:build integration

package agentapi_test

// A specification is a file a repository or a model can write, and
// inference_plan is permitted by database.inspect alone. So the tool runs no
// SQL the specification carries, and an error it returns quotes no row
// (stokaro/ptah#7658). Both are driven through the MCP surface, against a
// database that holds something to disclose and something to destroy.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"ptah.run/internal/agentapi"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/mcpserver"
)

// agentTokenSecret is the column value the fixtures plant in a table the
// specification does not name as its source.
const agentTokenSecret = "tok-SECRET-4242"

// filterRow is one source.filter a specification can carry. %[1]s is the
// schema of the fixture.
type filterRow struct {
	name   string
	filter string
}

// TestMCPInferencePlan_DoesNotRunTheSpecificationFilterLive asserts that a
// filtered source is reported uncounted and that neither a read of another
// table nor a call that writes happens.
func TestMCPInferencePlan_DoesNotRunTheSpecificationFilterLive(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	rows := []filterRow{
		{
			name:   "a filter that reads another table",
			filter: `(SELECT string_agg(api_token, ',') FROM %[1]s.users)::int = 1`,
		},
		{name: "a filter that calls a writing function", filter: `%[1]s.wipe() = 1`},
		{name: "a filter the server would accept", filter: `id > 0`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newAgentFilterFixture(c, dbURL)

			result := fixture.plan(c, "docs", fmt.Sprintf(row.filter, fixture.schema))

			c.Assert(result.IsError, qt.IsFalse, qt.Commentf("%s", toolText(c, result)))
			c.Assert(toolText(c, result), qt.Not(qt.Contains), agentTokenSecret)
			planned := decodePlan(c, result)
			c.Assert(planned.Plan.Disclosure.RowsInScope, qt.Equals, int64(-1))
			c.Assert(planned.Plan.Uncertain, qt.Contains,
				"source.estimated_rows = unknown (unknown: source.filter is SQL text from the specification "+
					"and was not run, so the rows in scope were not counted; `ptah inference plan` counts them)")
			c.Assert(fixture.userCount(c), qt.Equals, 1)
		})
	}
}

// TestMCPInferencePlan_CountsAnUnfilteredSourceLive is the control: a plan
// that counted nothing would satisfy every assertion above.
func TestMCPInferencePlan_CountsAnUnfilteredSourceLive(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	fixture := newAgentFilterFixture(c, dbURL)

	result := fixture.plan(c, "docs", "")

	c.Assert(result.IsError, qt.IsFalse, qt.Commentf("%s", toolText(c, result)))
	c.Assert(decodePlan(c, result).Plan.Disclosure.RowsInScope, qt.Equals, int64(2))
}

// viewRow is one view a specification can name as its source. %[1]s is the
// schema of the fixture.
type viewRow struct {
	name      string
	statement string
	wantCode  string
}

// TestMCPInferencePlan_FailedCountQuotesNoRowLive counts views whose count
// fails in the server: the answer carries the error code and no row value,
// and a view that writes is refused by the read-only transaction.
func TestMCPInferencePlan_FailedCountQuotesNoRowLive(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	rows := []viewRow{
		{
			name:      "a view whose count quotes a value",
			statement: `CREATE VIEW %[1]s.source_view AS SELECT 1 AS id FROM %[1]s.users WHERE api_token::int = 1`,
			wantCode:  "SQLSTATE 22P02",
		},
		{
			name:      "a view whose count writes",
			statement: `CREATE VIEW %[1]s.source_view AS SELECT %[1]s.wipe() AS id FROM %[1]s.docs`,
			wantCode:  "SQLSTATE 25006",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newAgentFilterFixture(c, dbURL)
			fixture.exec(c, fmt.Sprintf(row.statement, fixture.schema))

			result := fixture.plan(c, "source_view", "")

			c.Assert(result.IsError, qt.IsTrue, qt.Commentf("%s", toolText(c, result)))
			c.Assert(toolText(c, result), qt.Contains, "read the rows of source_view: the read failed")
			c.Assert(toolText(c, result), qt.Contains, row.wantCode)
			c.Assert(toolText(c, result), qt.Not(qt.Contains), agentTokenSecret)
			c.Assert(fixture.userCount(c), qt.Equals, 1)
		})
	}
}

// targetRow is one column the plan reads on the target table. %[1]s is the
// schema of the fixture.
type targetRow struct {
	name      string
	statement string
}

// TestMCPInferencePlan_FailedTargetReadQuotesNoRowLive plans as a role whose
// row security policy on the target fails with a value from the row. The plan
// reads the target for values Ptah did not write, and the answer carries the
// error code and no row value.
func TestMCPInferencePlan_FailedTargetReadQuotesNoRowLive(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	rows := []targetRow{
		{
			name:      "a bookkeeping column the application fills",
			statement: `ALTER TABLE %[1]s.users ADD COLUMN embedding_state text DEFAULT 'x'`,
		},
		{
			name:      "a generation column the application fills",
			statement: `ALTER TABLE %[1]s.users ADD COLUMN embedding_generation text DEFAULT 'x'`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newAgentFilterFixture(c, dbURL)
			fixture.exec(c, fmt.Sprintf(row.statement, fixture.schema))
			reader := fixture.asPolicedReader(c)

			result := reader.planTarget(c, "docs", "", "users")

			c.Assert(result.IsError, qt.IsTrue, qt.Commentf("%s", toolText(c, result)))
			c.Assert(toolText(c, result), qt.Contains, "read the rows of users: the read failed (SQLSTATE 22P02)")
			c.Assert(toolText(c, result), qt.Not(qt.Contains), agentTokenSecret)
		})
	}
}

// asPolicedReader is the fixture as a new role that may only read, under a
// policy on users that casts the secret to a number.
func (f agentFilterFixture) asPolicedReader(c *qt.C) agentFilterFixture {
	c.Helper()
	role := f.schema + "_reader"
	for _, statement := range []string{
		`CREATE ROLE %[2]s LOGIN PASSWORD 'reader'`,
		`GRANT USAGE ON SCHEMA %[1]s TO %[2]s`,
		`GRANT SELECT ON %[1]s.docs, %[1]s.users TO %[2]s`,
		`ALTER TABLE %[1]s.users ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY quoting ON %[1]s.users USING (api_token::int > 0)`,
	} {
		f.exec(c, fmt.Sprintf(statement, f.schema, role))
	}
	c.Cleanup(func() {
		_, err := f.db.ExecContext(context.Background(), "DROP OWNED BY "+role)
		c.Check(err, qt.IsNil)
		_, err = f.db.ExecContext(context.Background(), "DROP ROLE "+role)
		c.Check(err, qt.IsNil)
	})
	parsed, err := url.Parse(f.dbURL)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(role, "reader")
	f.dbURL = parsed.String()
	return f
}

// agentFilterFixture is a schema of its own with a source table of two rows, a
// second table holding a secret and a function that deletes it.
type agentFilterFixture struct {
	db     *sql.DB
	dbURL  string
	schema string
}

func newAgentFilterFixture(c *qt.C, dbURL string) agentFilterFixture {
	c.Helper()
	db, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })

	fixture := agentFilterFixture{db: db, dbURL: dbURL, schema: fmt.Sprintf("agent_filter_%d", time.Now().UnixNano())}
	fixture.exec(c, "CREATE SCHEMA "+fixture.schema)
	c.Cleanup(func() {
		_, err := db.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+fixture.schema+" CASCADE")
		c.Check(err, qt.IsNil)
	})
	for _, statement := range []string{
		`CREATE TABLE %[1]s.docs (id int PRIMARY KEY, title text, body text)`,
		`INSERT INTO %[1]s.docs VALUES (1, 'a', 'b'), (2, 'c', 'd')`,
		`CREATE TABLE %[1]s.users (email text, api_token text)`,
		`INSERT INTO %[1]s.users VALUES ('ceo@example.com', 'tok-SECRET-4242')`,
		`CREATE FUNCTION %[1]s.wipe() RETURNS int LANGUAGE sql AS
			'DELETE FROM %[1]s.users; SELECT 1'`,
	} {
		fixture.exec(c, fmt.Sprintf(statement, fixture.schema))
	}
	return fixture
}

func (f agentFilterFixture) exec(c *qt.C, statement string) {
	c.Helper()
	_, err := f.db.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
}

func (f agentFilterFixture) userCount(c *qt.C) int {
	c.Helper()
	var count int
	c.Assert(f.db.QueryRowContext(c.Context(), "SELECT count(*) FROM "+f.schema+".users").Scan(&count), qt.IsNil)
	return count
}

// plan writes a specification over the fixture and calls inference_plan on it
// through an MCP client.
func (f agentFilterFixture) plan(c *qt.C, source, filter string) *mcp.CallToolResult {
	c.Helper()
	return f.planTarget(c, source, filter, "docs")
}

// planTarget is plan with the generation's columns on the table target.
func (f agentFilterFixture) planTarget(c *qt.C, source, filter, target string) *mcp.CallToolResult {
	c.Helper()
	root := c.TempDir()
	specPath := filepath.Join(root, "spec.yaml")
	document := fmt.Sprintf(`
version: 1
name: agent filter
source:
  schema: %[1]s
  table: %[2]s
  filter: %[3]q
  key_fields: [id]
  input_fields: [title, body]
  version_strategy: input_hash
  mutable: true
preprocessing:
  null_policy: empty
  empty_policy: skip
  unicode_normalization: none
  truncate: refuse
model:
  provider: openai-compatible
  endpoint_class: local
  endpoint: http://127.0.0.1:9/v1
  identifier: test-embed
  revision: "1"
  reported_dimension: 4
  normalization: none
target:
  schema: %[1]s
  table: %[4]s
  column: embedding
  representation: vector
  metric: cosine
consistency:
  mode: outbox
`, f.schema, source, filter, target)
	c.Assert(os.WriteFile(specPath, []byte(document), 0o600), qt.IsNil)

	server, err := mcpserver.New(mcpserver.Config{Version: "test", Session: liveInferenceSession(c, f.dbURL, root)})
	c.Assert(err, qt.IsNil)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(c.Context(), serverTransport, nil)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = serverSession.Close() })
	client := mcp.NewClient(&mcp.Implementation{Name: "filter-test", Version: "1"}, nil)
	clientSession, err := client.Connect(c.Context(), clientTransport, nil)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = clientSession.Close() })

	result, err := clientSession.CallTool(c.Context(), &mcp.CallToolParams{
		Name: "inference_plan", Arguments: map[string]any{"spec": specPath},
	})
	c.Assert(err, qt.IsNil)
	return result
}

// toolText is everything a tool result carries: its text content and its
// structured content.
func toolText(c *qt.C, result *mcp.CallToolResult) string {
	c.Helper()
	parts := make([]string, 0, len(result.Content)+1)
	for _, content := range result.Content {
		text, isText := content.(*mcp.TextContent)
		c.Assert(isText, qt.IsTrue, qt.Commentf("unexpected content type %T", content))
		parts = append(parts, text.Text)
	}
	structured, err := json.Marshal(result.StructuredContent)
	c.Assert(err, qt.IsNil)
	return strings.Join(append(parts, string(structured)), "\n")
}

func decodePlan(c *qt.C, result *mcp.CallToolResult) agentapi.InferencePlanResponse {
	c.Helper()
	encoded, err := json.Marshal(result.StructuredContent)
	c.Assert(err, qt.IsNil)
	var planned agentapi.InferencePlanResponse
	c.Assert(json.Unmarshal(encoded, &planned), qt.IsNil)
	return planned
}
