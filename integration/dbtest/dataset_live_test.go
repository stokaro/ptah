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
// end, where a deferred constraint trigger refuses a row. A cleanup step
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
			name: "a row a deferred constraint trigger refuses at the end", manifest: both + "  - {table: vetted, csv: vetted.csv}\n",
			facts:      "id,customer_id\n1,1\n",
			wantDetail: `dataset failed, no row loaded: check the deferred constraints: the server refused it with SQLSTATE P0001`,
		},
	}
	schema := shopSchema.Exec + "; CREATE TABLE products (sku integer PRIMARY KEY); CREATE TYPE mood AS ENUM ('calm'); " +
		"CREATE DOMAIN positive AS integer CHECK (VALUE > 0); " +
		"CREATE TABLE facts (id integer PRIMARY KEY, customer_id integer REFERENCES customers (id), amount integer, mood mood, " +
		"day date, doc jsonb, tags integer[], note text, score positive, price numeric(10,2)); " +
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
