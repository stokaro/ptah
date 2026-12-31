//go:build integration

package dbtest_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// TestDataset_CountsTheRowsTheServerStored loads 2,500 rows, which take three
// statements, into a table that does not keep each of them. The step passes, and
// its message and its record tell the rows stored from the ones sent and not
// stored. The server's own count after the load is the control.
func TestDataset_CountsTheRowsTheServerStored(t *testing.T) {
	const (
		manifest = "tables:\n  - {table: items, generate: {rows: 2500, columns: [{column: id, sequence: {}}]}}\n"
		items    = "CREATE TABLE items (id bigint PRIMARY KEY); CREATE TABLE elsewhere (id bigint);\n"
		keepsOut = "; the server did not store [0-9]+ more row\\(s\\), as when a BEFORE trigger returns NULL"
	)
	tests := []struct {
		name, schema          string
		loaded, notStored     int
		wantItems, wantOthers string
		wantDetail            string
	}{
		{
			name:   "every row is stored",
			schema: items,
			loaded: 2500, wantItems: "2500", wantOthers: "0",
			wantDetail: "loaded 2500 row\\(s\\) into 1 table\\(s\\) from .* sha256:[0-9a-f]{16}",
		},
		{
			name: "a trigger discards every fifth row",
			schema: items + `CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS
				'BEGIN IF NEW.id % 5 = 0 THEN RETURN NULL; END IF; RETURN NEW; END';
				CREATE TRIGGER keep BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION keep()`,
			loaded: 2000, notStored: 500, wantItems: "2000", wantOthers: "0",
			wantDetail: "loaded 2000 row\\(s\\) into .*" + keepsOut,
		},
		{
			name: "a trigger stores every row in another table",
			schema: items + `CREATE FUNCTION route() RETURNS trigger LANGUAGE plpgsql AS
				'BEGIN INSERT INTO elsewhere VALUES (NEW.id); RETURN NULL; END';
				CREATE TRIGGER route BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION route()`,
			notStored: 2500, wantItems: "0", wantOthers: "2500",
			wantDetail: "loaded 0 row\\(s\\) into .*" + keepsOut,
		},
		{
			name:      "a rule discards every row",
			schema:    items + "CREATE RULE nothing AS ON INSERT TO items DO INSTEAD NOTHING",
			notStored: 2500, wantItems: "0", wantOthers: "0",
			wantDetail: "loaded 0 row\\(s\\) into .*" + keepsOut,
		},
		{
			name: "a rule stores two rows for each in another table",
			schema: items + `CREATE RULE twice AS ON INSERT TO items DO INSTEAD
				INSERT INTO elsewhere SELECT NEW.id FROM generate_series(1, 2)`,
			loaded: 2500, wantItems: "0", wantOthers: "5000",
			wantDetail: "loaded 2500 row\\(s\\) into 1 table\\(s\\) from .* sha256:[0-9a-f]{16}",
		},
	}
	for _, server := range profiledServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				testCase := datasetCase(c, "stored", test.schema, map[string]string{"dataset.yaml": manifest},
					scalar("items", "SELECT count(*) FROM items", test.wantItems),
					scalar("others", "SELECT count(*) FROM elsewhere", test.wantOthers),
					dbtest.Step{Name: "profiled", Exec: "SELECT 1", Profile: true},
				)

				report := runDataset(c, dbtarget.URL(c, server.engine), &dbtest.ProfileOptions{}, testCase)

				c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				c.Assert(report.Cases[0].Steps[1].Detail, qt.Matches, test.wantDetail)
				loaded := report.Cases[0].Profile.Preparation.Steps[1].Dataset.Tables[0]
				c.Assert(loaded.RowsRead, qt.Equals, 2500)
				c.Assert(loaded.RowsLoaded, qt.Equals, test.loaded)
				c.Assert(loaded.RowsNotStored, qt.Equals, test.notStored)
			})
		}
	}
}

// TestDataset_GeneratesTheLargestInteger loads a sequence up to the largest
// bigint, and refuses a normal value past it with no row written.
func TestDataset_GeneratesTheLargestInteger(t *testing.T) {
	const schema = "CREATE TABLE items (id bigint PRIMARY KEY, score bigint)"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			largest := datasetCase(c, "largest", schema, map[string]string{"dataset.yaml": `tables:
  - {table: items, generate: {rows: 3, columns: [{column: id, sequence: {start: 9223372036854775805}}]}}
`}, scalar("the last row", "SELECT count(*) || ':' || max(id) FROM items", "3:9223372036854775807"))
			past := datasetCase(c, "past", schema, map[string]string{"dataset.yaml": `tables:
  - {table: items, generate: {rows: 3, columns: [{column: id, sequence: {}}, {column: score, normal: {mean: 1.0e+30, stddev: 1}}]}}
`})

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, largest, past)

			c.Assert(report.Cases, qt.HasLen, 2)
			c.Assert(report.Cases[0].Passed, qt.IsTrue, qt.Commentf("report: %s", report.Text()))
			c.Assert(report.Cases[1].Passed, qt.IsFalse)
			c.Assert(report.Cases[1].Steps[1].Detail, qt.Equals, "dataset refused, no row loaded: table public.items: column score: "+
				"generated row 1: normal drew a value outside the range of a 64-bit integer")
		})
	}
}
