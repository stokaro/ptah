package schema_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/schemalineage"
)

func TestSchemaLineageReportsViewReadsInEachFormat(t *testing.T) {
	c := qt.New(t)
	path := writeSchemaSQLFile(c, c.TempDir(), "schema.sql", `
CREATE TABLE accounts (id int PRIMARY KEY, hidden bool, kind text, weight int, deleted_at timestamp);
CREATE VIEW active_accounts AS SELECT count(*) AS n FROM accounts a
WHERE a.deleted_at IS NULL GROUP BY a.kind, a.hidden HAVING sum(a.weight) > 0 ORDER BY a.kind;
CREATE VIEW with_subquery AS SELECT id FROM accounts WHERE id IN (SELECT id FROM accounts);
CREATE FUNCTION live_ids() RETURNS SETOF int LANGUAGE sql AS $$
SELECT id FROM accounts WHERE deleted_at IS NULL
$$;`)
	text, err := runSchema("", "lineage", "--schema-file", path)
	c.Assert(err, qt.IsNil)
	c.Assert(text, qt.Contains, "accounts.deleted_at")
	c.Assert(text, qt.Contains, "with_subquery: the body contains a subquery")
	dot, err := runSchema("", "lineage", "--schema-file", path, "--format", "dot")
	c.Assert(err, qt.IsNil)
	c.Assert(dot, qt.Contains, `"accounts" -> "active_accounts" [label="kind", style=dotted]`)
	document, err := runSchema("", "lineage", "--schema-file", path, "--format", "json")
	c.Assert(err, qt.IsNil)
	var got struct {
		schemalineage.Result
		Routines schemalineage.RoutineResult `json:"routines"`
	}
	c.Assert(json.Unmarshal([]byte(jsonPortion(document)), &got), qt.IsNil)
	c.Assert(got.Reads, qt.DeepEquals, []schemalineage.ViewRead{
		{Table: "accounts", Column: "deleted_at", ByView: "active_accounts"},
		{Table: "accounts", Column: "hidden", ByView: "active_accounts"},
		{Table: "accounts", Column: "kind", ByView: "active_accounts"},
		{Table: "accounts", Column: "weight", ByView: "active_accounts"},
	})
	c.Assert(got.Undecided, qt.HasLen, 1)
	c.Assert(got.Routines.Reads, qt.DeepEquals, []schemalineage.RoutineRead{
		{Table: "accounts", Column: "deleted_at", ByRoutine: "live_ids", Kind: "function", Statement: "select"},
	})
}
