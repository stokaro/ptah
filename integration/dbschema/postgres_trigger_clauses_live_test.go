//go:build integration

package dbschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/schemadiff"
)

// triggerClausesDocument declares a trigger of each form PostgreSQL 18 accepts
// and the SQL reader refused (stokaro/ptah#3674), in a schema of its own.
var triggerClausesDocument = map[string]string{"schema.sql": `CREATE TABLE "%[1]s".x (id int PRIMARY KEY, a int, b int, "Total" int);
CREATE FUNCTION "%[1]s".f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER t_events BEFORE UPDATE OF "Total", B OR INSERT ON "%[1]s".x FOR EACH ROW EXECUTE FUNCTION "%[1]s".f();
CREATE TRIGGER t_truncate AFTER TRUNCATE ON "%[1]s".x FOR STATEMENT EXECUTE FUNCTION "%[1]s".f();
CREATE TRIGGER t_when BEFORE UPDATE ON "%[1]s".x FOR EACH ROW WHEN (NEW.a IN (1, 2)) EXECUTE FUNCTION "%[1]s".f();
CREATE TRIGGER t_tables AFTER UPDATE ON "%[1]s".x REFERENCING OLD TABLE AS "Old Rows" NEW TABLE NewRows
  FOR EACH STATEMENT EXECUTE FUNCTION "%[1]s".f();`}

// readTrigger is what the reader reports for one trigger, reduced to the
// clauses this test is about.
type readTrigger struct {
	Name, Event, ForEach, When, OldTable, NewTable string
}

// TestPostgresLiveTriggerClausesConverge creates each trigger form from the
// statements Ptah renders for it, reads the server back, and compares.
//
// Only a server answers each step: whether it accepts the rendered event list,
// condition and transition tables; how it reports them, which is the
// definition pg_get_triggerdef prints rather than what was written; and
// whether the declaration and that report compare as one trigger. The WHEN
// row is the one folding cannot settle: the server prints `NEW.a IN (1, 2)` as
// `(new.a = ANY (ARRAY[1, 2]))`, so the comparison has to ask it.
func TestPostgresLiveTriggerClausesConverge(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	live := settleDocument(c, conn, schemaName, triggerClausesDocument)

	got := make([]readTrigger, len(live.Triggers))
	for i, trigger := range live.Triggers {
		got[i] = readTrigger{
			Name: trigger.Name, Event: trigger.Event, ForEach: trigger.ForEach,
			When: trigger.When, OldTable: trigger.OldTable, NewTable: trigger.NewTable,
		}
	}
	c.Assert(got, qt.ContentEquals, []readTrigger{
		{Name: "t_events", Event: `INSERT OR UPDATE OF "Total", b`, ForEach: "ROW"},
		{Name: "t_truncate", Event: "TRUNCATE", ForEach: "STATEMENT"},
		{Name: "t_when", Event: "UPDATE", ForEach: "ROW", When: "(new.a = ANY (ARRAY[1, 2]))"},
		{Name: "t_tables", Event: "UPDATE", ForEach: "STATEMENT", OldTable: "Old Rows", NewTable: "newrows"},
	})

	// The control: without the server's answer, the condition is compared as
	// folded text, and `NEW.a IN (1, 2)` is not `(new.a = ANY (ARRAY[1, 2]))`.
	// So the document settled because the comparison asked the server.
	declared := loadDocument(c, conn, schemaName, triggerClausesDocument)
	folded := must.Must(schemadiff.CompareWithDialect(c.Context(), declared, live, platform.Postgres, must.Must(builtin.New())))
	c.Assert(folded.TriggersModified, qt.HasLen, 1)
	c.Assert(folded.TriggersModified[0].TriggerName, qt.Equals, "t_when")
}
