//go:build integration

package dbtest_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// datasetSalt keys the HASH masks of the dataset tests.
const datasetSalt = "dataset-live-test-salt-0123456789"

// shopSchema creates a customer table, an order table that references it, and
// an event table that references orders.
var shopSchema = dbtest.Step{Name: "schema", Exec: `
	CREATE TABLE customers (id integer PRIMARY KEY, email varchar(100) NOT NULL UNIQUE, name text, phone text);
	CREATE TABLE orders (id integer PRIMARY KEY, customer_id integer NOT NULL REFERENCES customers (id),
		amount integer NOT NULL);
	CREATE TABLE events (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		order_id integer REFERENCES orders (id), kind text NOT NULL, at timestamptz)`}

// writeShop writes 20 customers, 200 orders and the manifest that loads them
// with 100 generated events, and returns the manifest path and its bytes.
func writeShop(c *qt.C, seed int) (path string, manifest []byte) {
	dir := c.TempDir()
	var customers, orders strings.Builder
	customers.WriteString("id,email,name,phone\n")
	for i := 1; i <= 20; i++ {
		fmt.Fprintf(&customers, "%d,user%d@example.com,Name %d,+3160000%04d\n", i, i, i, i)
	}
	orders.WriteString("id,customer_id,amount\n")
	for i := 1; i <= 200; i++ {
		fmt.Fprintf(&orders, "%d,%d,%d\n", i, i%20+1, i*3)
	}
	manifest = fmt.Appendf(nil, `seed: %d
tables:
  - table: orders
    csv: orders.csv
    sample: {fraction: 0.5}
  - table: customers
    csv: customers.csv
    masks:
      - {columns: [email], method: HASH, salt_env: PTAH_DATASET_LIVE_SALT}
      - {columns: [name], method: REDACT}
      - {columns: [phone], method: PARTIAL, keep_right: 2}
  - table: events
    generate:
      rows: 100
      columns:
        - {column: order_id, reference: {distribution: zipf, s: 1.2}, null_rate: 0.1}
        - {column: kind, choice: {values: [view, buy], weights: [4, 1]}}
        - {column: at, uniform: {min: "2024-01-01", max: "2024-12-31"}}
`, seed)
	files := map[string][]byte{"customers.csv": []byte(customers.String()), "orders.csv": []byte(orders.String()), "shop.yaml": manifest}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), body, 0o600), qt.IsNil)
	}
	return filepath.Join(dir, "shop.yaml"), manifest
}

func scalar(name, query, want string) dbtest.Step {
	return dbtest.Step{Name: name, Assert: &dbtest.Assertion{Query: query, Scalar: &want}}
}

func hmacHex(value string) string {
	mac := hmac.New(sha256.New, []byte(datasetSalt))
	mac.Write([]byte(value))
	return hex.EncodeToString(mac.Sum(nil))
}

// shopCase loads the dataset, profiles a change, and checks the rows the
// change ran against.
func shopCase(path string) dbtest.Case {
	return dbtest.Case{Name: "shop", Steps: []dbtest.Step{
		shopSchema,
		{Name: "load", Dataset: &dbtest.DatasetStep{Manifest: path}},
		{Name: "change", Exec: "ALTER TABLE orders ADD COLUMN note text", Profile: true},
		scalar("every order has its customer",
			"SELECT count(*) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL", "0"),
		scalar("every email is a digest", `SELECT count(*) FROM customers WHERE email !~ '^[0-9a-f]{64}$'`, "0"),
		scalar("the digest is the keyed one", "SELECT count(*) FROM customers WHERE email = '"+hmacHex("user7@example.com")+"'", "1"),
		scalar("no address survives", "SELECT count(*) FROM customers WHERE email LIKE '%example.com%'", "0"),
		scalar("every name is redacted", "SELECT string_agg(DISTINCT name, ',') FROM customers", "***"),
		scalar("a phone keeps two digits", "SELECT phone FROM customers WHERE id = 7", "***07"),
		scalar("every event names an order or nothing",
			"SELECT count(*) FROM events e LEFT JOIN orders o ON o.id = e.order_id WHERE e.order_id IS NOT NULL AND o.id IS NULL", "0"),
	}}
}

func runDataset(c *qt.C, serverURL string, profile *dbtest.ProfileOptions, cases ...dbtest.Case) *dbtest.Report {
	c.Setenv("PTAH_DATASET_LIVE_SALT", datasetSalt)
	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		DBURL:   serverURL,
		Cases:   cases,
		Profile: profile,
	})
	c.Assert(err, qt.IsNil)
	return report
}

// TestDataset_LoadsSampledMaskedRowsThatKeepTheirKeys loads a sampled and
// masked dataset with a generated table and profiles a change over it. The
// server checks the keys: the foreign keys are enforced, and the assertions
// read the masked values back. The profile names the manifest by digest and
// counts the rows per table, and no report format carries an address.
func TestDataset_LoadsSampledMaskedRowsThatKeepTheirKeys(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			path, manifest := writeShop(c, 11)

			report := runDataset(c, dbtarget.URL(c, server.engine), &dbtest.ProfileOptions{}, shopCase(path))

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			preparation := report.Cases[0].Profile.Preparation
			loaded := preparation.Steps[1].Dataset
			c.Assert(loaded, qt.IsNotNil)
			sum := sha256.Sum256(manifest)
			c.Assert(loaded.SHA256, qt.Equals, hex.EncodeToString(sum[:]))
			c.Assert(loaded.Seed, qt.Equals, int64(11))
			rows := make(map[string]int64)
			for _, table := range preparation.Tables {
				rows[table.Table] = table.Rows
			}
			c.Assert(loaded.Tables[0].Table, qt.Equals, "public.customers")
			c.Assert(loaded.Tables[0].RowsLoaded, qt.Equals, 20)
			c.Assert(loaded.Tables[1].Table, qt.Equals, "public.orders")
			c.Assert(int64(loaded.Tables[1].RowsLoaded), qt.Equals, rows["public.orders"])
			c.Assert(loaded.Tables[1].RowsLoaded > 50 && loaded.Tables[1].RowsLoaded < 150, qt.IsTrue,
				qt.Commentf("%d of 200 orders at a fraction of 0.5", loaded.Tables[1].RowsLoaded))
			c.Assert(loaded.Tables[2].RowsLoaded, qt.Equals, 100)
			c.Assert(rows["public.events"], qt.Equals, int64(100))
			for _, format := range []string{"text", "json", "html"} {
				rendered, err := report.Render(format)
				c.Assert(err, qt.IsNil)
				c.Assert(rendered, qt.Not(qt.Contains), "example.com", qt.Commentf("format %s", format))
				c.Assert(rendered, qt.Not(qt.Contains), datasetSalt, qt.Commentf("format %s", format))
			}
		})
	}
}

// TestDataset_RepeatsItsSelection loads the same manifest twice and with
// another seed. The fingerprints of the prepared rows agree for the same seed
// and differ for the other one, which is the control: a loader that ignored
// the seed would pass the first comparison and fail the second.
func TestDataset_RepeatsItsSelection(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			serverURL := dbtarget.URL(c, server.engine)
			fingerprints := func(seed int) map[string]string {
				path, _ := writeShop(c, seed)
				report := runDataset(c, serverURL, &dbtest.ProfileOptions{}, shopCase(path))
				c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				prints := make(map[string]string)
				for _, table := range report.Cases[0].Profile.Preparation.Tables {
					prints[table.Table] = table.Fingerprint
				}
				return prints
			}

			first, second, other := fingerprints(5), fingerprints(5), fingerprints(6)

			c.Assert(second, qt.DeepEquals, first)
			c.Assert(other["public.orders"], qt.Not(qt.Equals), first["public.orders"])
		})
	}
}

// TestDataset_LeavesNoRowWhenItStops runs a dataset step that stops, once on
// a shape refused before the load and once per kind of value the server
// refuses: while it compares keys or checks a column before the load,
// halfway through the load after the customers were inserted, and at the
// end, where a deferred constraint trigger refuses a row. A failure no value
// causes, a missing privilege, names the statement rather than a row. A cleanup step
// counts the customers; it reads zero every time, because the refusal comes
// before the first insert and the failure rolls the transaction back. The
// server's message quotes the value it refused, so the step reports the
// SQLSTATE and the line instead, and no report format carries the value.
func TestDataset_LeavesNoRowWhenItStops(t *testing.T) {
	const secret = "SECRET-VALUE-4711"
	customers := "id,email\n1,a@example.com\n2,b@example.com\n"
	both := "tables:\n  - {table: customers, csv: customers.csv}\n  - {table: facts, csv: facts.csv}\n"
	refusedBy := func(code string) string {
		return `dataset failed, no row loaded: load table public.facts: facts.csv line 3: ` +
			`the server refused it with SQLSTATE ` + code + `.*`
	}
	tests := []struct {
		name       string
		manifest   string
		facts      string
		wantDetail string
	}{
		{
			name:       "refused before loading",
			manifest:   both + "  - {table: products, generate: {rows: 3, columns: [{column: sku, uniform: {min: 1, max: 9}}]}}\n",
			facts:      "id,customer_id\n1,1\n",
			wantDetail: `dataset refused, no row loaded: table public.products: key products_pkey needs a column generated by sequence or uuid, .*`,
		},
		{name: "an integer", manifest: both, facts: "id,customer_id,amount\n1,1,5\n2,2," + secret + "\n", wantDetail: refusedBy("22P02")},
		{name: "an enum label", manifest: both, facts: "id,customer_id,mood\n1,1,calm\n2,2," + secret + "\n", wantDetail: refusedBy("22P02")},
		{
			name: "a date", manifest: both, facts: "id,customer_id,day\n1,1,2024-01-02\n2,2," + secret + "\n",
			wantDetail: `dataset failed, no row loaded: table public.facts: facts.csv line 3: column day: the server refused it with SQLSTATE 22007`,
		},
		{
			name: "an interval in a form the type cannot read", manifest: both, facts: "id,customer_id,span\n1,1,1 day\n2,2,2.5e1 seconds\n",
			wantDetail: `dataset failed, no row loaded: table public.facts: facts.csv line 3: column span: the server refused it with SQLSTATE 22007`,
		},
		{name: "a JSON document", manifest: both, facts: "id,customer_id,doc\n1,1,{}\n2,2," + secret + "\n", wantDetail: refusedBy("22P02")},
		{name: "an array", manifest: both, facts: "id,customer_id,tags\n1,1,{1}\n2,2,{" + secret + "}\n", wantDetail: refusedBy("22P02")},
		{name: "text that is not UTF-8", manifest: both, facts: "id,customer_id,note\n1,1,ok\n2,2,\xff\xfe" + secret + "\n", wantDetail: refusedBy("22021")},
		{
			name: "a value a domain check refuses", manifest: both, facts: "id,customer_id,score\n1,1,5\n2,2,-5\n",
			wantDetail: refusedBy("23514"),
		},
		{
			name: "a key the server cannot read", manifest: both, facts: "id,customer_id\n1,1\n" + secret + ",2\n",
			wantDetail: `dataset failed, no row loaded: table public.facts: facts.csv line 3: key facts_pkey: ` +
				`the server refused it with SQLSTATE 22P02`,
		},
		{
			name: "a number the server cannot read", manifest: both, facts: "id,customer_id,price\n1,1,1.50\n2,2," + secret + "\n",
			wantDetail: `dataset failed, no row loaded: table public.facts: facts.csv line 3: column price: ` +
				`the server refused it with SQLSTATE 22P02`,
		},
		{
			name: "an infinite number in a column with a scale", manifest: both, facts: "id,customer_id,price\n1,1,1.50\n2,2,Infinity\n",
			wantDetail: `dataset failed, no row loaded: table public.facts: facts.csv line 3: column price: ` +
				`the server refused it with SQLSTATE 22(P02|003)`,
		},
		{
			name: "a statement a trigger refuses for want of a privilege", manifest: both, facts: "id,customer_id,note\n1,1,ok\n2,2,deny\n",
			wantDetail: `dataset failed, no row loaded: load table public.facts: facts.csv: the statement carrying lines 2 to 3: ` +
				`the server refused it with SQLSTATE 42501`,
		},
		{
			name: "a row a deferred constraint trigger refuses at the end", manifest: both + "  - {table: vetted, csv: vetted.csv}\n",
			facts:      "id,customer_id\n1,1\n",
			wantDetail: `dataset failed, no row loaded: check the deferred constraints: the server refused it with SQLSTATE P0001`,
		},
	}
	schema := shopSchema.Exec + "; CREATE TABLE products (sku integer PRIMARY KEY); CREATE TYPE mood AS ENUM ('calm'); " +
		"CREATE DOMAIN positive AS integer CHECK (VALUE > 0); " +
		"CREATE TABLE facts (id integer PRIMARY KEY, customer_id integer REFERENCES customers (id), amount integer, mood mood, " +
		"day date, doc jsonb, tags integer[], note text, score positive, price numeric(10,2), span interval); " +
		"CREATE FUNCTION deny_fact() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.note = 'deny' THEN RAISE EXCEPTION 'denied' USING ERRCODE = '42501'; END IF; RETURN NEW; END $$; " +
		"CREATE TRIGGER deny_fact BEFORE INSERT ON facts FOR EACH ROW EXECUTE FUNCTION deny_fact(); " +
		"CREATE TABLE vetted (id integer PRIMARY KEY, v text); " +
		"CREATE FUNCTION refuse_vetted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'deferred bad %', NEW.v; END $$; " +
		"CREATE CONSTRAINT TRIGGER vetted_check AFTER INSERT ON vetted DEFERRABLE INITIALLY DEFERRED " +
		"FOR EACH ROW EXECUTE FUNCTION refuse_vetted()"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					dir := c.TempDir()
					for name, body := range map[string]string{
						"customers.csv": customers, "facts.csv": test.facts, "vetted.csv": "id,v\n1," + secret + "\n", "shop.yaml": test.manifest,
					} {
						c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
					}
					testCase := dbtest.Case{
						Name:     test.name,
						Parallel: true,
						Steps: []dbtest.Step{
							{Name: "schema", Exec: schema},
							{Name: "load", Dataset: &dbtest.DatasetStep{Manifest: filepath.Join(dir, "shop.yaml")}},
						},
						Cleanup: []dbtest.Step{scalar("no customer was written", "SELECT count(*) FROM customers", "0")},
					}

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 3)
					c.Assert(steps[1].Passed, qt.IsFalse)
					c.Assert(steps[1].Detail, qt.Matches, test.wantDetail)
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
					for _, format := range []string{"text", "json", "html"} {
						rendered, err := report.Render(format)
						c.Assert(err, qt.IsNil)
						c.Assert(rendered, qt.Not(qt.Contains), secret, qt.Commentf("format %s", format))
						c.Assert(rendered, qt.Not(qt.Contains), "0xff", qt.Commentf("format %s", format))
					}
				})
			}
		})
	}
}

// TestDataset_LocatesAFailureThatDependsOnAnEarlierBatch loads 3,000 rows,
// three statements of 1,000, into a table whose trigger refuses line 2503
// only while line 11 is in the table. The load writes the table under one
// savepoint and finds the row by rolling back to it and writing the earlier
// statements again before it halves the third: halving the third statement
// alone would never fail, and the report would name the statement's lines.
func TestDataset_LocatesAFailureThatDependsOnAnEarlierBatch(t *testing.T) {
	var rows strings.Builder
	rows.WriteString("id,note\n")
	for i := 1; i <= 3000; i++ {
		fmt.Fprintf(&rows, "%d,note %d\n", i, i)
	}
	schema := "CREATE TABLE notes (id integer PRIMARY KEY, note text); " +
		"CREATE FUNCTION refuse_note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.id = 2502 AND EXISTS (SELECT 1 FROM notes WHERE id = 10) THEN RAISE EXCEPTION 'refused %', NEW.note; END IF; " +
		"RETURN NEW; END $$; " +
		"CREATE TRIGGER refuse_note BEFORE INSERT ON notes FOR EACH ROW EXECUTE FUNCTION refuse_note()"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "notes", schema, map[string]string{
				"notes.csv": rows.String(), "dataset.yaml": "tables:\n  - {table: notes, csv: notes.csv}\n",
			})
			testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM notes", "0")}

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			steps := report.Cases[0].Steps
			c.Assert(steps, qt.HasLen, 3)
			c.Assert(steps[1].Detail, qt.Equals,
				`dataset failed, no row loaded: load table public.notes: notes.csv line 2503: the server refused it with SQLSTATE P0001`)
			c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
		})
	}
}

// TestDataset_DrawsTheSameReferencesAfterALocatedFailure loads a generated
// table that draws its references, keeps what it drew, and loads it again
// with a trigger that refuses generated row 2500, in the third statement,
// and any row whose drawn reference differs from the first load's. Finding
// row 2500 writes rows 1 to 2000 again and halves the third statement, so a
// second pass that drew from where the first left off would be refused at
// row 1 and the report would name the statement instead.
func TestDataset_DrawsTheSameReferencesAfterALocatedFailure(t *testing.T) {
	var parents strings.Builder
	parents.WriteString("id\n")
	for i := 1; i <= 50; i++ {
		fmt.Fprintf(&parents, "%d\n", i)
	}
	manifest := "seed: 7\ntables:\n  - {table: parents, csv: parents.csv}\n" +
		"  - table: children\n    generate:\n      rows: 3000\n      columns:\n" +
		"        - {column: id, sequence: {}}\n" +
		"        - {column: parent_id, reference: {distribution: zipf, s: 1.1}, null_rate: 0.2}\n"
	schema := "CREATE TABLE parents (id integer PRIMARY KEY); " +
		"CREATE TABLE children (id integer PRIMARY KEY, parent_id integer REFERENCES parents (id))"
	keep := dbtest.Step{Name: "keep the drawn references", Exec: "CREATE TABLE drawn AS SELECT id, parent_id FROM children; " +
		"DELETE FROM children; DELETE FROM parents; " +
		"CREATE FUNCTION refuse_child() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.parent_id IS DISTINCT FROM (SELECT d.parent_id FROM drawn d WHERE d.id = NEW.id) THEN " +
		"RAISE EXCEPTION 'drawn otherwise' USING ERRCODE = '22000'; END IF; " +
		"IF NEW.id = 2500 THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$; " +
		"CREATE TRIGGER refuse_child BEFORE INSERT ON children FOR EACH ROW EXECUTE FUNCTION refuse_child()"}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "children", schema, map[string]string{"parents.csv": parents.String(), "dataset.yaml": manifest},
				scalar("some references are drawn", "SELECT count(DISTINCT parent_id) > 10 FROM children", "true"),
				keep,
				dbtest.Step{Name: "load again", Dataset: &dbtest.DatasetStep{Manifest: ""}},
			)
			testCase.Steps[4].Dataset.Manifest = testCase.Steps[1].Dataset.Manifest

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			steps := report.Cases[0].Steps
			c.Assert(steps, qt.HasLen, 5)
			c.Assert(steps[3].Passed, qt.IsTrue, qt.Commentf("keep: %s", steps[3].Detail))
			c.Assert(steps[4].Detail, qt.Equals,
				`dataset failed, no row loaded: load table public.children: generated row 2500: the server refused it with SQLSTATE P0001`)
		})
	}
}

// TestDataset_NamesTheStatementOfAFailureThatDoesNotRepeat loads 3,000 rows
// into a table whose trigger refuses line 2503 the first time only: it counts
// with a sequence, which the rollback does not undo. Written again, the third
// statement passes, so no row is to blame, and the report names the lines the
// statement carried rather than the last of them.
func TestDataset_NamesTheStatementOfAFailureThatDoesNotRepeat(t *testing.T) {
	var rows strings.Builder
	rows.WriteString("id,note\n")
	for i := 1; i <= 3000; i++ {
		fmt.Fprintf(&rows, "%d,note %d\n", i, i)
	}
	schema := "CREATE TABLE notes (id integer PRIMARY KEY, note text); CREATE SEQUENCE once; " +
		"CREATE FUNCTION refuse_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.id = 2502 THEN IF nextval('once') = 1 THEN RAISE EXCEPTION 'refused %', NEW.note; END IF; END IF; " +
		"RETURN NEW; END $$; " +
		"CREATE TRIGGER refuse_once BEFORE INSERT ON notes FOR EACH ROW EXECUTE FUNCTION refuse_once()"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "notes", schema, map[string]string{
				"notes.csv": rows.String(), "dataset.yaml": "tables:\n  - {table: notes, csv: notes.csv}\n",
			})

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			steps := report.Cases[0].Steps
			c.Assert(steps, qt.HasLen, 2)
			c.Assert(steps[1].Detail, qt.Equals, `dataset failed, no row loaded: load table public.notes: notes.csv: `+
				`a row between lines 2002 and 3001: the server refused it with SQLSTATE P0001`)
		})
	}
}

// TestDataset_NamesTheRowOfTheFailureTheStatementReported loads 1,000 rows
// in one statement, one of which a CHECK constraint refuses and another of
// which the column's type cannot read. The server reads every value before
// it tests a constraint, so the statement fails on the unreadable value
// wherever the two stand; a prefix that stops before it fails on the CHECK
// instead, and halving has to tell the two apart to reach the right line.
func TestDataset_NamesTheRowOfTheFailureTheStatementReported(t *testing.T) {
	tests := []struct {
		name     string
		checked  int
		unread   int
		wantLine int
	}{
		{name: "a CHECK before a value the type cannot read", checked: 300, unread: 700, wantLine: 701},
		{name: "a value the type cannot read before a CHECK", checked: 700, unread: 300, wantLine: 301},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					lines := []string{"id,v"}
					for i := 1; i <= 1000; i++ {
						lines = append(lines, strconv.Itoa(i)+","+strconv.Itoa(i))
					}
					lines[test.checked] = strconv.Itoa(test.checked) + ",-1"
					lines[test.unread] = strconv.Itoa(test.unread) + ",abc"
					testCase := datasetCase(c, test.name, "CREATE TABLE t (id integer PRIMARY KEY, v integer CHECK (v >= 0))",
						map[string]string{"t.csv": strings.Join(lines, "\n") + "\n", "dataset.yaml": "tables:\n  - {table: t, csv: t.csv}\n"})

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 2)
					c.Assert(steps[1].Detail, qt.Equals, fmt.Sprintf(`dataset failed, no row loaded: load table public.t: `+
						`t.csv line %d: the server refused it with SQLSTATE 22P02`, test.wantLine))
				})
			}
		})
	}
}

// TestDataset_ReportsTheFailureTheConfirmingRunFound loads 1,000 rows into a
// table whose trigger refuses line 701 with SQLSTATE P0001 the first time and
// with 22000 every later time: it counts with a sequence, which the rollback
// does not undo. No prefix fails with P0001 again, so the run that confirms
// the whole statement meets 22000, and the step locates that failure and
// reports it with its own SQLSTATE rather than the first one.
func TestDataset_ReportsTheFailureTheConfirmingRunFound(t *testing.T) {
	var rows strings.Builder
	rows.WriteString("id,note\n")
	for i := 1; i <= 1000; i++ {
		fmt.Fprintf(&rows, "%d,note %d\n", i, i)
	}
	schema := "CREATE TABLE notes (id integer PRIMARY KEY, note text); CREATE SEQUENCE calls; " +
		"CREATE FUNCTION refuse_differently() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.id = 700 THEN IF nextval('calls') = 1 THEN RAISE EXCEPTION 'first %', NEW.note; " +
		"ELSE RAISE EXCEPTION 'later %', NEW.note USING ERRCODE = '22000'; END IF; END IF; " +
		"RETURN NEW; END $$; " +
		"CREATE TRIGGER refuse_differently BEFORE INSERT ON notes FOR EACH ROW EXECUTE FUNCTION refuse_differently()"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "notes", schema, map[string]string{
				"notes.csv": rows.String(), "dataset.yaml": "tables:\n  - {table: notes, csv: notes.csv}\n",
			})

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			steps := report.Cases[0].Steps
			c.Assert(steps, qt.HasLen, 2)
			c.Assert(steps[1].Detail, qt.Equals, `dataset failed, no row loaded: load table public.notes: `+
				`notes.csv line 701: the server refused it with SQLSTATE 22000`)
		})
	}
}

// TestDataset_RefusesAnEmptyValueInAColumnWithADefault loads a file whose
// second row leaves empty a NOT NULL column with a default. The insert would
// write NULL rather than the default, so the step refuses the line before the
// first row with the column and the remedy, where the server would report
// only SQLSTATE 23502. A column the server numbers says so.
func TestDataset_RefusesAnEmptyValueInAColumnWithADefault(t *testing.T) {
	const numbered = `dataset refused, no row loaded: table public.kinds: kinds.csv line 3: ` +
		`column id is numbered by the server and the value is empty; ` +
		`leave the column out of the file so the server numbers the rows, or fill it`
	defaulted := func(column string) string {
		return `dataset refused, no row loaded: table public.kinds: kinds.csv line 3: column ` + column +
			` is NOT NULL with a default and the value is empty; ` +
			`leave the column out of the file so the server writes its default, or fill it`
	}
	tests := []struct {
		name       string
		schema     string
		csv        string
		wantDetail string
	}{
		{
			name:   "an identity column",
			schema: "CREATE TABLE kinds (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, code text)",
			csv:    "id,code\n1,a\n,b\n", wantDetail: numbered,
		},
		{
			name:   "an identity column generated always",
			schema: "CREATE TABLE kinds (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, code text)",
			csv:    "id,code\n1,a\n,b\n", wantDetail: numbered,
		},
		{name: "a serial column", schema: "CREATE TABLE kinds (id serial PRIMARY KEY, code text)", csv: "id,code\n1,a\n,b\n", wantDetail: numbered},
		{
			name:   "a column of a NOT NULL domain with a default",
			schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; CREATE TABLE kinds (id integer PRIMARY KEY, v seven)",
			csv:    "id,v\n1,3\n2,\n", wantDetail: defaulted("v"),
		},
		{
			name:   "a NOT NULL column of a domain with a default",
			schema: "CREATE DOMAIN seven AS integer DEFAULT 7; CREATE TABLE kinds (id integer PRIMARY KEY, v seven NOT NULL)",
			csv:    "id,v\n1,3\n2,\n", wantDetail: defaulted("v"),
		},
		{
			name: "a column of a domain over a NOT NULL domain with a default",
			schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; CREATE DOMAIN lucky AS seven; " +
				"CREATE TABLE kinds (id integer PRIMARY KEY, v lucky)",
			csv: "id,v\n1,3\n2,\n", wantDetail: defaulted("v"),
		},
		{
			name:   "a NOT NULL column whose default reads the clock",
			schema: "CREATE TABLE kinds (id integer PRIMARY KEY, at timestamptz NOT NULL DEFAULT now())",
			csv:    "id,at\n1,2024-01-02 03:04:05+00\n2,\n", wantDetail: defaulted("at"),
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					testCase := datasetCase(c, test.name, test.schema, map[string]string{
						"kinds.csv":    test.csv,
						"dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n",
					})

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 2)
					c.Assert(steps[1].Detail, qt.Equals, test.wantDetail)
				})
			}
		})
	}
}

// TestDataset_LeavesAnEmptyValueWithoutADefaultToTheServer loads an empty
// value into NOT NULL columns that have no default to write: one whose
// default is NULL, one of a NOT NULL domain without a default, one whose own
// DEFAULT NULL replaces its domain's, and one of a nested domain whose default
// was dropped. Leaving the column out would fail too, so the step refuses
// nothing early and names the line the server refused with 23502.
func TestDataset_LeavesAnEmptyValueWithoutADefaultToTheServer(t *testing.T) {
	tests := []struct {
		name   string
		schema string
	}{
		{name: "a NOT NULL column whose default is NULL", schema: "CREATE TABLE kinds (id integer PRIMARY KEY, v integer NOT NULL DEFAULT NULL)"},
		{name: "a column of a NOT NULL domain without a default", schema: "CREATE DOMAIN filled AS integer NOT NULL; " +
			"CREATE TABLE kinds (id integer PRIMARY KEY, v filled)"},
		{name: "a DEFAULT NULL over a domain with a default", schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; " +
			"CREATE TABLE kinds (id integer PRIMARY KEY, v seven DEFAULT NULL)"},
		{name: "a nested domain whose default was dropped", schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; " +
			"CREATE DOMAIN lucky AS seven; ALTER DOMAIN lucky DROP DEFAULT; CREATE TABLE kinds (id integer PRIMARY KEY, v lucky)"},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					testCase := datasetCase(c, test.name, test.schema, map[string]string{
						"kinds.csv": "id,v\n1,3\n2,\n", "dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n",
					})

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 2)
					c.Assert(steps[1].Detail, qt.Matches, `dataset failed, no row loaded: load table public.kinds: kinds.csv line 3: `+
						`the server refused it with SQLSTATE 23502.*`)
				})
			}
		})
	}
}

// TestDataset_LeavesADomainDefaultToTheServer follows the refusal's remedy:
// a file that leaves out a NOT NULL column whose nested domain has a default
// loads, and the server writes the default.
func TestDataset_LeavesADomainDefaultToTheServer(t *testing.T) {
	schema := "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; CREATE DOMAIN lucky AS seven; " +
		"CREATE TABLE kinds (id integer PRIMARY KEY, v lucky, w seven NOT NULL)"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "domain default", schema,
				map[string]string{"kinds.csv": "id\n1\n2\n", "dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n"},
				scalar("the server wrote the default", "SELECT count(*) FROM kinds WHERE v = 7 AND w = 7", "2"))

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// nullRateManifest generates 20 rows of kinds with a null rate on v.
const nullRateManifest = "tables:\n  - {table: kinds, generate: {rows: 20, columns: " +
	"[{column: id, sequence: {}}, {column: v, uniform: {min: 1, max: 9}, null_rate: 0.5}]}}\n"

// TestDataset_RefusesANullRateOnANotNullDomain generates rows with a null
// rate into a column whose domain is NOT NULL, with and without a default,
// and through a domain over such a domain. The generator writes NULL into
// the column itself, so a default does not apply, and the step refuses the
// manifest before the first row is written.
func TestDataset_RefusesANullRateOnANotNullDomain(t *testing.T) {
	tests := []struct {
		name   string
		schema string
	}{
		{name: "a NOT NULL domain", schema: "CREATE DOMAIN filled AS integer NOT NULL; " +
			"CREATE TABLE kinds (id integer PRIMARY KEY, v filled)"},
		{name: "a NOT NULL domain with a default", schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; " +
			"CREATE TABLE kinds (id integer PRIMARY KEY, v seven)"},
		{name: "a domain over a NOT NULL domain", schema: "CREATE DOMAIN seven AS integer NOT NULL DEFAULT 7; " +
			"CREATE DOMAIN lucky AS seven; CREATE TABLE kinds (id integer PRIMARY KEY, v lucky)"},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					testCase := datasetCase(c, test.name, test.schema, map[string]string{"dataset.yaml": nullRateManifest})
					testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM kinds", "0")}

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 3)
					c.Assert(steps[1].Detail, qt.Equals, "dataset refused, no row loaded: table public.kinds: column v: "+
						"null_rate makes NULLs, and the column is NOT NULL")
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
				})
			}
		})
	}
}

// TestDataset_LoadsANullRateOnANullableDomain is the control: a domain that
// allows NULL, here with a default, takes the generated NULLs.
func TestDataset_LoadsANullRateOnANullableDomain(t *testing.T) {
	schema := "CREATE DOMAIN maybe AS integer DEFAULT 7; CREATE TABLE kinds (id integer PRIMARY KEY, v maybe)"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "nullable domain", schema, map[string]string{"dataset.yaml": nullRateManifest},
				scalar("every row loaded", "SELECT count(*) FROM kinds", "20"),
				scalar("some values are NULL", "SELECT count(*) > 0 FROM kinds WHERE v IS NULL", "true"))

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_LeavesOutAnArrayOfANotNullDomain generates rows that leave out
// a column whose type is an array of a NOT NULL domain. The domain holds each
// element, not the column, so the column takes NULL and the load goes ahead.
func TestDataset_LeavesOutAnArrayOfANotNullDomain(t *testing.T) {
	schema := "CREATE DOMAIN dn AS integer NOT NULL; CREATE TABLE kinds (id integer PRIMARY KEY, v dn[])"
	manifest := "tables:\n  - {table: kinds, generate: {rows: 3, columns: [{column: id, sequence: {}}]}}\n"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "array of a NOT NULL domain", schema, map[string]string{"dataset.yaml": manifest},
				scalar("every row holds NULL", "SELECT count(*) FROM kinds WHERE v IS NULL", "3"))

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_LoadsAnEmptyValueInANullableColumnWithADefault is the control
// for the refusal above: a column that takes NULL stores the empty value as
// NULL, and its default is not consulted.
func TestDataset_LoadsAnEmptyValueInANullableColumnWithADefault(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "nullable", "CREATE TABLE kinds (id integer PRIMARY KEY, code text DEFAULT 'none')",
				map[string]string{"kinds.csv": "id,code\n1,a\n2,\n", "dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n"},
				scalar("the empty value is NULL", "SELECT count(*) FROM kinds WHERE id = 2 AND code IS NULL", "1"))

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// replacedFileCase writes a dataset, and a case whose external step runs
// program in the dataset's directory after the run validated the dataset and
// before the step reads it again. The cleanup counts the rows of the table it
// loads.
func replacedFileCase(c *qt.C, program []string, wantRows string) dbtest.Case {
	c.Assert(runtime.GOOS, qt.Not(qt.Equals), "windows", qt.Commentf("the case names a POSIX program"))
	dir := c.TempDir()
	manifest := "tables:\n  - {table: facts, csv: facts.csv}\n"
	for name, body := range map[string]string{
		"facts.csv": "id,note\n1,a\n2,b\n", "dataset.yaml": manifest,
		"same.csv": "id,note\n1,a\n2,b\n", "other.csv": "id,note\n1,a\n2,c\n", "other.yaml": "seed: 2\n" + manifest,
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return dbtest.Case{
		Name:     "replaced",
		Parallel: true,
		Steps: []dbtest.Step{
			{Name: "schema", Exec: "CREATE TABLE facts (id integer PRIMARY KEY, note text)"},
			{Name: "replace", External: &dbtest.ExternalStep{Program: program, WorkingDir: dir}},
			{Name: "load", Dataset: &dbtest.DatasetStep{Manifest: filepath.Join(dir, "dataset.yaml")}},
		},
		Cleanup: []dbtest.Step{scalar("rows written", "SELECT count(*) FROM facts", wantRows)},
	}
}

// runReplaced runs one case with external steps allowed.
func runReplaced(c *qt.C, serverURL string, testCase dbtest.Case) *dbtest.Report {
	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()), DBURL: serverURL, Cases: []dbtest.Case{testCase}, AllowExternalCommands: true,
	})
	c.Assert(err, qt.IsNil)
	return report
}

// TestDataset_RefusesAFileChangedAfterTheRunValidatedIt validates a dataset
// before the first case, then lets an external step replace a file or the
// manifest with other bytes, or move one away. The run keeps only the digests
// it validated, so the step reads the files again, refuses the changed or
// missing one before it writes a row, and the cleanup counts none.
func TestDataset_RefusesAFileChangedAfterTheRunValidatedIt(t *testing.T) {
	tests := []struct {
		name       string
		program    []string
		wantDetail string
	}{
		{
			name: "a file", program: []string{"cp", "other.csv", "facts.csv"},
			wantDetail: `dataset refused, no row loaded: .*dataset.yaml: table facts: facts.csv changed after the run validated it: ` +
				`it has sha256 [0-9a-f]{64}, and the run validated [0-9a-f]{64}`,
		},
		{
			name: "the manifest", program: []string{"cp", "other.yaml", "dataset.yaml"},
			wantDetail: `dataset refused, no row loaded: .*dataset.yaml: the manifest changed after the run validated it: ` +
				`it has sha256 [0-9a-f]{64}, and the run validated [0-9a-f]{64}`,
		},
		{
			name: "a file moved away", program: []string{"mv", "facts.csv", "gone.csv"},
			wantDetail: `dataset refused, no row loaded: .*dataset.yaml: table facts: open csv facts.csv: .*`,
		},
		{
			name: "the manifest moved away", program: []string{"mv", "dataset.yaml", "gone.yaml"},
			wantDetail: `dataset refused, no row loaded: read the manifest: open .*dataset.yaml: .*`,
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)

					report := runReplaced(c, dbtarget.URL(c, server.engine), replacedFileCase(c, test.program, "0"))

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 4)
					c.Assert(steps[1].Passed, qt.IsTrue, qt.Commentf("replace: %s", steps[1].Detail))
					c.Assert(steps[2].Passed, qt.IsFalse)
					c.Assert(steps[2].Detail, qt.Matches, test.wantDetail)
					c.Assert(steps[3].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[3].Detail))
				})
			}
		})
	}
}

// TestDataset_LoadsAFileWrittenAgainWithTheSameBytes is the control for the
// refusal above: the external step writes the file again with the bytes the
// run validated, and the step loads it.
func TestDataset_LoadsAFileWrittenAgainWithTheSameBytes(t *testing.T) {
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)

			report := runReplaced(c, dbtarget.URL(c, server.engine), replacedFileCase(c, []string{"cp", "same.csv", "facts.csv"}, "2"))

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}
