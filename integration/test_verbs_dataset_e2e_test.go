//go:build integration

package integration_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/errorkind"
)

// datasetProject writes a migration directory, a dataset of customers and
// orders with its manifest, and a test file that loads the dataset at
// version 1 and profiles the migration to version 2.
func datasetProject(c *qt.C) (migrations, tests string, manifest []byte) {
	migrations, tests, data := c.TempDir(), c.TempDir(), c.TempDir()
	var customers, orders strings.Builder
	customers.WriteString("id,email\n")
	orders.WriteString("id,customer_id,amount\n")
	for i := 1; i <= 30; i++ {
		fmt.Fprintf(&customers, "%d,person%d@example.com\n", i, i)
		fmt.Fprintf(&orders, "%d,%d,%d\n", i, i%30+1, i)
	}
	manifest = []byte(`seed: 3
tables:
  - table: customers
    csv: customers.csv
    sample: {rows: 10}
    masks: [{columns: [email], method: HASH, salt_env: PTAH_E2E_DATASET_SALT}]
  - table: orders
    csv: orders.csv
`)
	files := map[string]string{
		filepath.Join(migrations, "0000000001_shop.up.sql"): "CREATE TABLE customers (id integer PRIMARY KEY, email text NOT NULL UNIQUE);\n" +
			"CREATE TABLE orders (id integer PRIMARY KEY, customer_id integer NOT NULL REFERENCES customers (id), amount integer NOT NULL);\n",
		filepath.Join(migrations, "0000000001_shop.down.sql"):   "DROP TABLE orders; DROP TABLE customers;\n",
		filepath.Join(migrations, "0000000002_change.up.sql"):   "ALTER TABLE orders ALTER COLUMN amount TYPE bigint;\n",
		filepath.Join(migrations, "0000000002_change.down.sql"): "SELECT 1;\n",
		filepath.Join(data, "customers.csv"):                    customers.String(),
		filepath.Join(data, "orders.csv"):                       orders.String(),
		filepath.Join(data, "shop.yaml"):                        string(manifest),
		filepath.Join(tests, "dataset.yaml"): `cases:
  - name: widen amount over a masked sample
    steps:
      - name: baseline
        migrate_to: 1
      - name: shop
        dataset:
          manifest: ` + strconvQuote(filepath.Join(data, "shop.yaml")) + `
      - name: change
        migrate_to: 2
        profile: true
`,
	}
	for path, body := range files {
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}
	return migrations, tests, manifest
}

// strconvQuote quotes a path for a YAML scalar on every platform.
func strconvQuote(path string) string {
	encoded, _ := json.Marshal(filepath.ToSlash(path))
	return string(encoded)
}

// datasetServers are the PostgreSQL lines the dataset step is tested on.
var datasetServers = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "postgresql-16", engine: dbtarget.PostgreSQL16},
	{name: "postgresql-13", engine: dbtarget.PostgreSQL13},
}

func runDatasetMigrationsTest(c *qt.C, engine dbtarget.Engine, format string) (stdout, stderr string, manifest []byte, err error) {
	migrations, tests, manifest := datasetProject(c)
	cmd := root.NewRootCommand()
	var out, diag bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&diag)
	cmd.SetArgs([]string{"migrations", "test", "--dir", tests, "--migrations-dir", migrations,
		"--db-url", dbtarget.URL(c, engine), "--format", format, "--profile"})
	err = cmd.Execute()
	return out.String(), diag.String(), manifest, err
}

// TestMigrationsTestDataset_ProfilesOverAMaskedSample drives the shipped
// command with a dataset step and --profile. The JSON report identifies the
// dataset by the manifest's digest, the seed and the rows per table, and
// neither report format carries a customer's address.
func TestMigrationsTestDataset_ProfilesOverAMaskedSample(t *testing.T) {
	for _, server := range datasetServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("PTAH_E2E_DATASET_SALT", "e2e-dataset-salt-0123456789")

			stdout, stderr, manifest, err := runDatasetMigrationsTest(c, server.engine, "json")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout: %s\nstderr: %s", stdout, stderr))
			var report struct {
				Cases []struct {
					Profile struct {
						Preparation struct {
							Steps []struct {
								Kind    string `json:"kind"`
								Dataset *struct {
									SHA256 string `json:"sha256"`
									Seed   int64  `json:"seed"`
									Tables []struct {
										Table      string `json:"table"`
										RowsRead   int    `json:"rows_read"`
										RowsLoaded int    `json:"rows_loaded"`
										Masks      []struct {
											Columns []string `json:"columns"`
											Method  string   `json:"method"`
										} `json:"masks"`
									} `json:"tables"`
								} `json:"dataset"`
							} `json:"steps"`
							Tables []struct {
								Table string `json:"table"`
								Rows  int    `json:"rows"`
							} `json:"tables"`
						} `json:"preparation"`
					} `json:"profile"`
				} `json:"cases"`
			}
			c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
			preparation := report.Cases[0].Profile.Preparation
			loaded := preparation.Steps[1].Dataset
			c.Assert(preparation.Steps[1].Kind, qt.Equals, "dataset")
			sum := sha256.Sum256(manifest)
			c.Assert(loaded.SHA256, qt.Equals, hex.EncodeToString(sum[:]))
			c.Assert(loaded.Seed, qt.Equals, int64(3))
			c.Assert(loaded.Tables[0].Table, qt.Equals, "public.customers")
			c.Assert(loaded.Tables[0].RowsRead, qt.Equals, 30)
			c.Assert(loaded.Tables[0].RowsLoaded, qt.Equals, 10)
			c.Assert(loaded.Tables[0].Masks[0].Method, qt.Equals, "HASH")
			c.Assert(loaded.Tables[1].RowsLoaded, qt.Equals, preparation.Tables[1].Rows)
			c.Assert(loaded.Tables[1].RowsLoaded <= 10, qt.IsTrue)
			c.Assert(stdout, qt.Not(qt.Contains), "example.com")
			c.Assert(stdout, qt.Not(qt.Contains), "e2e-dataset-salt")

			text, _, _, err := runDatasetMigrationsTest(c, server.engine, "text")

			c.Assert(err, qt.IsNil)
			c.Assert(text, qt.Contains, "public.customers from csv customers.csv sha256:")
			c.Assert(text, qt.Not(qt.Contains), "example.com")
		})
	}
}

// TestMigrationsTestDataset_RefusesAMissingSaltBeforeRunning is the refusal:
// without the salt variable the command fails before any case runs, and
// names the variable without a value.
func TestMigrationsTestDataset_RefusesAMissingSaltBeforeRunning(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_E2E_DATASET_SALT", "")
	c.Assert(os.Unsetenv("PTAH_E2E_DATASET_SALT"), qt.IsNil)

	stdout, _, _, err := runDatasetMigrationsTest(c, dbtarget.PostgreSQL, "json")

	c.Assert(err, qt.ErrorMatches,
		`cannot load the dataset: test case "widen amount over a masked sample", step 2: .*shop.yaml: table customers: salt_env PTAH_E2E_DATASET_SALT is not set`)
	var failure errorkind.Failure
	c.Assert(json.Unmarshal([]byte(stdout), &failure), qt.IsNil)
	c.Assert(failure.Command, qt.Equals, "migrations test")
	c.Assert(failure.Error.Message, qt.Equals, err.Error())
}

// A dataset of an Atlas test file fills the tables between two versions, so the
// second version meets rows. The same change passes on the rows of one dataset
// and fails on the rows of the other.
func TestCompatTestHCLDatasets(t *testing.T) {
	tests := []struct {
		name, use string
		failed    bool
		detail    string
	}{
		{"generated rows that hold a note", "dataset.synthetic.orders", false, "loaded 2000 row(s) into 1 table(s) from dataset.synthetic.orders"},
		{"a file with a NULL note", "dataset.csv.orders", true, "loaded 2 row(s) into 1 table(s) from dataset.csv.orders"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrations, cases := c.TempDir(), c.TempDir()
			c.Assert(os.Mkdir(filepath.Join(cases, "rows"), 0o700), qt.IsNil)
			for path, body := range map[string]string{
				filepath.Join(migrations, "1_orders.sql"):  "CREATE TABLE orders (id integer PRIMARY KEY, note text);\n",
				filepath.Join(migrations, "2_note.sql"):    "ALTER TABLE orders ALTER COLUMN note SET NOT NULL;\n",
				filepath.Join(cases, "rows", "orders.csv"): "id,note\n1,a\n2,\\N\n",
				filepath.Join(cases, "orders.test.hcl"): `
dataset "synthetic" "orders" {
  table "orders" {
    rows = 2000
    column "note" {
      value = "order ${row.id}"
    }
  }
}
dataset "csv" "orders" {
  src = "rows"
}
test "migrate" "a note becomes required" {
  migrate {
    to = "1"
  }
  dataset {
    use = ` + test.use + `
  }
  migrate {
    to = "2"
  }
}
`,
			} {
				c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
			}
			runCompatMigrateStatus(c, []string{"migrate", "hash", "--dir", "file://" + filepath.ToSlash(migrations)})
			cmd := atlas.NewCompatCommand("atlas")
			var out, diag bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&diag)
			cmd.SetArgs([]string{"migrate", "test", "--dir", "file://" + filepath.ToSlash(migrations),
				"--dev-url", dbtarget.URL(c, dbtarget.PostgreSQL), cases})

			err := cmd.Execute()

			c.Assert(err != nil, qt.Equals, test.failed, qt.Commentf("%s%s", out.String(), diag.String()))
			c.Assert(out.String(), qt.Contains, test.detail)
		})
	}
}
